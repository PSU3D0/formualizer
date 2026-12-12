//! Load-time formula families from source text: proven copies of a parsed
//! formula are staged as family members without being parsed. Every test
//! compares the engine against the same load with families off.
use formualizer_eval::engine::graph::editor::undo_engine::UndoEngine;
use formualizer_eval::engine::ingest::EngineLoadStream;
use formualizer_eval::engine::{
    ChangeLog, Engine, EvalConfig, SourceFamilyCounters, SourceFamilyMode,
};
use formualizer_eval::test_workbook::TestWorkbook;
use formualizer_workbook::{CalamineAdapter, LiteralValue, SpreadsheetReader};
use std::io::{Cursor, Read, Write};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

/// One worksheet cell of a fixture: a number, text, or a raw `<f>` element.
enum Cell {
    Num(f64),
    Text(&'static str),
    F(String),
}

/// Build an XLSX whose sheets hold exactly `sheets`' cells; formula cells
/// carry the given raw `<f>` element (shared anchors and descendants).
fn xlsx(sheets: &[(&str, Vec<(&str, Cell)>)]) -> Vec<u8> {
    let mut book = umya_spreadsheet::new_file();
    let mut placeholders = Vec::new();
    for (index, (name, cells)) in sheets.iter().enumerate() {
        if index > 0 {
            book.new_sheet(*name).unwrap();
        }
        let sheet = book.get_sheet_by_name_mut(name).unwrap();
        for (address, cell) in cells {
            let target = sheet.get_cell_mut(*address);
            match cell {
                Cell::Num(n) => {
                    target.set_value_number(*n);
                }
                Cell::Text(t) => {
                    target.set_value_string(*t);
                }
                Cell::F(raw) => {
                    let placeholder = format!("PHX{}+0", placeholders.len() + 1);
                    target.set_formula(placeholder.clone());
                    placeholders.push((format!("<f>{placeholder}</f>"), raw.clone()));
                }
            }
        }
    }
    let mut original = Vec::new();
    umya_spreadsheet::writer::xlsx::write_writer(&book, &mut original).unwrap();
    let mut input = ZipArchive::new(Cursor::new(original)).unwrap();
    let mut output = ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    for index in 0..input.len() {
        let mut entry = input.by_index(index).unwrap();
        let name = entry.name().expect("fixture ZIP entry name").into_owned();
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes).unwrap();
        if name.starts_with("xl/worksheets/sheet") {
            let mut xml = String::from_utf8(bytes).unwrap();
            for (placeholder, raw) in &placeholders {
                xml = xml.replace(placeholder, raw);
            }
            bytes = xml.into_bytes();
        }
        output.start_file(name, options).unwrap();
        output.write_all(&bytes).unwrap();
    }
    output.finish().unwrap().into_inner()
}

fn anchor(si: u32, range: &str, text: &str) -> Cell {
    Cell::F(format!(
        "<f t=\"shared\" si=\"{si}\" ref=\"{range}\">{}</f>",
        text.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    ))
}

fn copy(si: u32) -> Cell {
    Cell::F(format!("<f t=\"shared\" si=\"{si}\"/>"))
}

fn ordinary(text: &str) -> Cell {
    Cell::F(format!(
        "<f>{}</f>",
        text.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    ))
}

fn col_name(col: u32) -> String {
    let mut col = col;
    let mut out = Vec::new();
    while col > 0 {
        out.push(b'A' + ((col - 1) % 26) as u8);
        col = (col - 1) / 26;
    }
    out.reverse();
    String::from_utf8(out).unwrap()
}

fn addr(col: u32, row: u32) -> &'static str {
    Box::leak(format!("{}{row}", col_name(col)).into_boxed_str())
}

const ROWS: u32 = 30;

/// Shared families: vertical with mixed `$`, horizontal, a string family,
/// one interrupted by an ordinary formula, a family whose anchor is not a
/// template (lowercase reference), a sheet-qualified family, and one whose
/// copy would leave the grid.
fn families_xlsx() -> Vec<u8> {
    let mut main = Vec::new();
    for row in 1..=ROWS {
        main.push((addr(1, row), Cell::Num(f64::from(row))));
        main.push((addr(2, row), Cell::Num(f64::from(row * 3 % 7))));
        main.push((
            addr(3, row),
            Cell::Text(if row % 2 == 0 { "xa" } else { "yb" }),
        ));
    }
    let range = |col: u32| format!("{}1:{}{ROWS}", col_name(col), col_name(col));
    // D: A1+$B$1*B1, interrupted at D10 by an ordinary formula.
    main.push(("D1", anchor(0, &range(4), "A1+$B$1*B1")));
    // E: a string family.
    main.push((
        "E1",
        anchor(1, &range(5), "IF(LEFT(C1,1)=\"x\",\"B2\"&A1,\"\")"),
    ));
    // F: running sums with a range whose start is absolute.
    main.push(("F1", anchor(2, &range(6), "SUM($A$1:A1)/COUNT(B$1:B1)")));
    // G: lowercase anchor reference (Calamine upper-cases its copies).
    main.push(("G1", anchor(3, &range(7), "a1+1")));
    // H: sheet-qualified (certified with an invariant sheet prefix).
    main.push(("H1", anchor(4, &range(8), "Other!A1*2")));
    for row in 2..=ROWS {
        if row == 10 {
            main.push(("D10", ordinary("A10*100")));
        } else {
            main.push((addr(4, row), copy(0)));
        }
        for (col, si) in [(5, 1), (6, 2), (7, 3), (8, 4)] {
            main.push((addr(col, row), copy(si)));
        }
    }
    // Row 32: a horizontal family I32:L32.
    main.push(("I32", anchor(5, "I32:L32", "I31-$A32+I$1")));
    for col in 10..=12 {
        main.push((addr(col, 32), copy(5)));
    }
    let mut other = Vec::new();
    for row in 1..=ROWS {
        other.push((addr(1, row), Cell::Num(f64::from(row * 10))));
    }
    // A family whose copy at the last column would leave the grid: Calamine
    // keeps the copy's text unshifted, which is not the template relocated.
    other.push(("XFC1", anchor(6, "XFC1:XFD1", "XFD2+A1")));
    other.push(("XFD1", copy(6)));
    other.push(("XFD2", Cell::Num(5.0)));
    xlsx(&[("Sheet1", main), ("Other", other)])
}

fn load(bytes: &[u8], deferred: bool, mode: SourceFamilyMode) -> Engine<TestWorkbook> {
    let config = EvalConfig {
        defer_graph_building: deferred,
        ..EvalConfig::default()
    };
    let mut engine = Engine::new(TestWorkbook::new(), config);
    engine.set_source_family_mode(mode);
    let mut adapter = CalamineAdapter::open_bytes(bytes.to_vec()).unwrap();
    adapter.stream_into_engine(&mut engine).unwrap();
    engine
}

fn formula_text(engine: &Engine<TestWorkbook>, sheet: &str, row: u32, col: u32) -> Option<String> {
    engine.get_staged_formula_text(sheet, row, col).or_else(|| {
        engine
            .get_cell(sheet, row, col)
            .and_then(|(ast, _)| ast.map(|a| formualizer_parse::pretty::canonical_formula(&a)))
    })
}

fn snapshot(engine: &Engine<TestWorkbook>) -> Vec<(String, u32, u32, Option<String>, String)> {
    let mut out = Vec::new();
    for (sheet, cols) in [("Sheet1", 1..=14), ("Other", 16_380..=16_384)] {
        for row in 1..=ROWS + 4 {
            for col in cols.clone() {
                let value = match engine.get_cell_value(sheet, row, col) {
                    Some(LiteralValue::Number(n)) => format!("{:x}", n.to_bits()),
                    other => format!("{other:?}"),
                };
                out.push((
                    sheet.to_string(),
                    row,
                    col,
                    formula_text(engine, sheet, row, col),
                    value,
                ));
            }
        }
    }
    out
}

fn counters(engine: &Engine<TestWorkbook>) -> SourceFamilyCounters {
    engine.source_family_counters()
}

#[test]
fn proven_shared_copies_skip_parsing_and_match_the_parsed_load() {
    let bytes = families_xlsx();
    for deferred in [false, true] {
        let mut old = load(&bytes, deferred, SourceFamilyMode::Off);
        let mut new = load(&bytes, deferred, SourceFamilyMode::On);
        // Inspection before evaluation (deferred: before the graph exists).
        assert_eq!(snapshot(&new), snapshot(&old), "deferred={deferred}");
        old.evaluate_all().unwrap();
        new.evaluate_all().unwrap();
        assert_eq!(snapshot(&new), snapshot(&old), "deferred={deferred}");
        let (o, n) = (counters(&old), counters(&new));
        assert_eq!(o.formulas, n.formulas);
        assert_eq!(o.shared_members, 0);
        assert_eq!(o.parse_calls, o.formulas - o.parse_cache_hits);
        // D (28 copies), E, F (29 each), the horizontal family (3), and
        // G from its first (upper-cased, so certified) copy on (28),
        // and H's newly certified sheet-qualified followers (29).
        // Most copies are also adjacent to a member of their family.
        assert_eq!(
            n.shared_members + n.adjacent_members + n.recent_members,
            28 + 29 + 29 + 3 + 28 + 29,
            "{n:?}"
        );
        assert_eq!(
            n.parse_calls
                + n.shared_members
                + n.adjacent_members
                + n.recent_members
                + n.parse_cache_hits,
            n.formulas
        );
        // G's lowercase anchor still falls back; H's qualifier is fixed bytes.
        assert_eq!(n.templates_uncertified, 1, "{n:?}");
        assert_eq!(n.parse_calls, 10, "{n:?}");
        assert_eq!(n.parsed_members, 0, "{n:?}");
        assert_eq!(n.fallback_off_grid, 1, "{n:?}");
        // A second evaluation is stable.
        new.evaluate_all().unwrap();
        old.evaluate_all().unwrap();
        assert_eq!(snapshot(&new), snapshot(&old));
    }
}

#[test]
fn eager_staging_does_not_encode_or_replay_a_formula_spool() {
    let bytes = families_xlsx();
    let eager = load(&bytes, false, SourceFamilyMode::On);
    let report = eager.formula_ingest_report_total();
    assert!(report.formula_cells_seen > 0);
    assert_eq!(report.source_formula_records_spooled, 0);
    assert_eq!(report.source_spool_encoded_bytes, 0);
    assert_eq!(report.source_spool_replays, 0);

    let mut deferred = load(&bytes, true, SourceFamilyMode::On);
    deferred.evaluate_all().unwrap();
    let report = deferred.formula_ingest_report_total();
    assert!(report.source_formula_records_spooled > 0);
    assert!(report.source_spool_encoded_bytes > 0);
    assert!(report.source_spool_replays > 0);
}

#[test]
fn off_grid_copy_keeps_calamine_text() {
    let bytes = families_xlsx();
    let engine = load(&bytes, false, SourceFamilyMode::On);
    // The copy at XFD1 keeps XFD2 (Calamine does not relocate off the grid).
    assert_eq!(
        formula_text(&engine, "Other", 1, 16_384).as_deref(),
        Some("=XFD2 + B1")
    );
}

#[test]
fn edits_after_load_and_structural_undo_redo_match_the_parsed_load() {
    let bytes = families_xlsx();
    for deferred in [false, true] {
        let mut engines = [
            load(&bytes, deferred, SourceFamilyMode::Off),
            load(&bytes, deferred, SourceFamilyMode::On),
        ];
        let mut logs = [ChangeLog::new(), ChangeLog::new()];
        let mut undos = [UndoEngine::new(), UndoEngine::new()];
        let mut snapshots: [Vec<_>; 2] = [Vec::new(), Vec::new()];
        for i in 0..2 {
            let (engine, log, undo) = (&mut engines[i], &mut logs[i], &mut undos[i]);
            let snaps = &mut snapshots[i];
            engine.evaluate_all().unwrap();
            engine
                .set_cell_value("Sheet1", 5, 1, LiteralValue::Number(100.0))
                .unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
            engine
                .action_with_logger(log, "insert", |a| a.insert_rows("Sheet1", 8, 2).map(|_| ()))
                .unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
            engine
                .action_with_logger(log, "insert", |a| a.insert_rows("Sheet1", 3, 1).map(|_| ()))
                .unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
            engine.undo_logged(undo, log).unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
            engine.undo_logged(undo, log).unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
            engine.redo_logged(undo, log).unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
            engine
                .action_with_logger(log, "cols", |a| {
                    a.insert_columns("Sheet1", 2, 1).map(|_| ())
                })
                .unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
            engine.undo_logged(undo, log).unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
            engine.delete_rows("Sheet1", 4, 3).unwrap();
            engine.delete_columns("Sheet1", 2, 1).unwrap();
            engine.evaluate_all().unwrap();
            snaps.push(snapshot(engine));
        }
        for (step, (old, new)) in snapshots[0].iter().zip(&snapshots[1]).enumerate() {
            assert_eq!(new, old, "deferred={deferred} step={step}");
        }
    }
}

#[test]
fn compression_off_parses_every_formula() {
    let bytes = families_xlsx();
    let config = EvalConfig {
        formula_compression: false,
        ..EvalConfig::default()
    };
    let mut engine = Engine::new(TestWorkbook::new(), config);
    engine.set_source_family_mode(SourceFamilyMode::On);
    let mut adapter = CalamineAdapter::open_bytes(bytes.clone()).unwrap();
    adapter.stream_into_engine(&mut engine).unwrap();
    let c = engine.source_family_counters();
    assert_eq!(c.shared_members + c.adjacent_members + c.recent_members, 0);
    engine.evaluate_all().unwrap();
    let mut old = load(&bytes, false, SourceFamilyMode::Off);
    old.evaluate_all().unwrap();
    assert_eq!(snapshot(&engine), snapshot(&old));
}

/// Ordinary formula text as openpyxl writes it (no shared metadata):
/// vertical runs, a run broken by a different formula then resumed, a
/// horizontal run, string literals with reference-like text, and
/// newly certified formulas with whitespace and sheet qualifiers.
fn ordinary_xlsx() -> Vec<u8> {
    let mut main = Vec::new();
    for row in 1..=ROWS {
        main.push((addr(1, row), Cell::Num(f64::from(row))));
        main.push((addr(2, row), Cell::Num(f64::from(row * 3 % 7))));
        main.push((
            addr(3, row),
            Cell::Text(if row % 2 == 0 { "xa" } else { "yb" }),
        ));
        main.push((addr(4, row), ordinary(&format!("A{row}+$B$1*B{row}"))));
        main.push((
            addr(5, row),
            ordinary(&format!("IF(LEFT(C{row},1)=\"x\",\"B2\"&A{row},\"A1\")")),
        ));
        let f = if row == 12 {
            "A12*100".to_string()
        } else {
            format!("SUM($A$1:A{row})")
        };
        main.push((addr(6, row), ordinary(&f)));
        main.push((addr(7, row), ordinary(&format!("A{row} + 1"))));
        main.push((addr(8, row), ordinary(&format!("Other!A{row}*2"))));
        // Correct for rows 1..20, then a copy that is not the relocation.
        let i = if row > 20 { row - 1 } else { row };
        main.push((addr(9, row), ordinary(&format!("D{i}-A{row}"))));
    }
    for col in 10..=14 {
        let prev = col_name(col - 1);
        main.push((
            addr(col, ROWS + 2),
            ordinary(&format!("{prev}{}+{prev}$1", ROWS + 1)),
        ));
    }
    let mut other = Vec::new();
    for row in 1..=ROWS {
        other.push((addr(1, row), Cell::Num(f64::from(row * 10))));
    }
    xlsx(&[("Sheet1", main), ("Other", other)])
}

#[test]
fn proven_ordinary_copies_skip_parsing_and_match_the_parsed_load() {
    let bytes = ordinary_xlsx();
    for deferred in [false, true] {
        let mut old = load(&bytes, deferred, SourceFamilyMode::Off);
        let mut new = load(&bytes, deferred, SourceFamilyMode::On);
        assert_eq!(snapshot(&new), snapshot(&old), "deferred={deferred}");
        old.evaluate_all().unwrap();
        new.evaluate_all().unwrap();
        assert_eq!(snapshot(&new), snapshot(&old), "deferred={deferred}");
        let n = counters(&new);
        assert_eq!(n.shared_members, 0);
        // D, E: 29 each; F: 10 + 17 adjacent + 1 recent (row 13 resumes row 1's
        // template after the row 12 override); I: 19, then 9 copies of row 21's
        // (new) root; the horizontal row: 4; G and H (whitespace / qualifier): 29 each.
        assert_eq!(
            n.adjacent_members,
            29 + 29 + 10 + 17 + 19 + 9 + 4 + 29 + 29,
            "{n:?}"
        );
        assert_eq!(n.recent_members, 1, "{n:?}");
        assert_eq!(n.parse_calls, 9, "{n:?}");
        assert_eq!(n.parsed_members, 0, "{n:?}");
        assert_eq!(
            n.parse_calls + n.adjacent_members + n.recent_members + n.parse_cache_hits,
            n.formulas
        );
        assert!(n.fallback_mismatch >= 1, "{n:?}");
    }
}

#[test]
fn ordinary_families_survive_edits_and_structural_undo() {
    let bytes = ordinary_xlsx();
    let mut engines = [
        load(&bytes, true, SourceFamilyMode::Off),
        load(&bytes, true, SourceFamilyMode::On),
    ];
    let mut snaps: [Vec<_>; 2] = [Vec::new(), Vec::new()];
    for i in 0..2 {
        let engine = &mut engines[i];
        let mut log = ChangeLog::new();
        let mut undo = UndoEngine::new();
        engine
            .set_cell_formula("Sheet1", 5, 4, formualizer_parse::parse("=A5*7").unwrap())
            .unwrap();
        engine.evaluate_all().unwrap();
        snaps[i].push(snapshot(engine));
        engine
            .action_with_logger(&mut log, "insert", |a| {
                a.insert_rows("Sheet1", 6, 3).map(|_| ())
            })
            .unwrap();
        engine.evaluate_all().unwrap();
        snaps[i].push(snapshot(engine));
        engine.undo_logged(&mut undo, &mut log).unwrap();
        engine.evaluate_all().unwrap();
        snaps[i].push(snapshot(engine));
        engine.redo_logged(&mut undo, &mut log).unwrap();
        engine.evaluate_all().unwrap();
        snaps[i].push(snapshot(engine));
    }
    for (step, (old, new)) in snaps[0].iter().zip(&snaps[1]).enumerate() {
        assert_eq!(new, old, "step={step}");
    }
}

#[test]
fn oracle_mode_checks_every_proven_member() {
    for bytes in [families_xlsx(), ordinary_xlsx()] {
        for deferred in [false, true] {
            let mut engine = load(&bytes, deferred, SourceFamilyMode::Oracle);
            engine.evaluate_all().unwrap();
            let c = counters(&engine);
            assert!(c.oracle_checked > 0);
            assert_eq!(
                c.oracle_checked,
                c.shared_members + c.adjacent_members + c.recent_members
            );
            assert_eq!(c.oracle_mismatches, 0);
        }
    }
}

#[test]
fn copies_whose_range_ends_cross_are_not_family_members() {
    // B22..B24 = SUM(A{r+2}:A$24): from B23 on the relative start passes the
    // fixed end. Such a copy has no rectangle; grouping it into B22's family
    // panicked while building the dependency index. Shared copies of B7
    // crossing the same way, too.
    let mut ordinary_cells: Vec<(&str, Cell)> = (1..=30)
        .map(|r| (addr(1, r), Cell::Num(f64::from(r))))
        .collect();
    ordinary_cells
        .extend((22..=24).map(|r| (addr(2, r), ordinary(&format!("SUM(A{}:A$24)", r + 2)))));
    let mut shared_cells: Vec<(&str, Cell)> = (1..=30)
        .map(|r| (addr(1, r), Cell::Num(f64::from(r))))
        .collect();
    shared_cells.push(("B7", anchor(1, "B7:B26", "SUM(A9:A$24)")));
    shared_cells.extend((22..=24).map(|r| (addr(2, r), copy(1))));
    for cells in [ordinary_cells, shared_cells] {
        let bytes = xlsx(&[("Sheet1", cells)]);
        for mode in [SourceFamilyMode::Off, SourceFamilyMode::On] {
            for deferred in [false, true] {
                let result = std::panic::catch_unwind(|| {
                    let config = EvalConfig {
                        defer_graph_building: deferred,
                        ..EvalConfig::default()
                    };
                    let mut engine = Engine::new(TestWorkbook::new(), config);
                    engine.set_source_family_mode(mode);
                    let mut adapter = CalamineAdapter::open_bytes(bytes.clone()).unwrap();
                    adapter
                        .stream_into_engine(&mut engine)
                        .map_err(|e| e.to_string())
                        .and_then(|()| engine.evaluate_all().map(|_| ()).map_err(|e| e.to_string()))
                });
                // The crossed copies are invalid references; whether the
                // load reports that or a cell holds #REF!, it must not panic.
                assert!(
                    result.is_ok(),
                    "panicked: mode {mode:?}, deferred {deferred}"
                );
            }
        }
    }
}

/// Nonadjacent recurring ordinary templates: period 2, period 17, dates & text
/// literals, literal spelling / whitespace / reference-mode distinctions,
/// overrides, multi-sheet isolation, oracle agreement, and structural edits.
#[test]
fn nonadjacent_recurring_ordinary_templates_skip_parsing_and_match_oracle() {
    let mut sheet1 = Vec::new();
    let mut sheet2 = Vec::new();
    let rows = 80u32;
    sheet1.push(("D1", Cell::Num(3.0)));
    sheet2.push(("D1", Cell::Num(5.0)));
    for row in 1..=rows {
        sheet1.push((addr(1, row), Cell::Num(f64::from(row))));
        sheet2.push((addr(1, row), Cell::Num(f64::from(row * 2))));
        // Col B: period-17 cycling integer literals
        sheet1.push((addr(2, row), ordinary(&format!("A{row}*$D$1+{}", row % 17))));
        // Col C: period-2 alternating dates and text
        let c_f = if row % 2 == 0 {
            format!("DATE(2024,1,15)+A{row}")
        } else {
            format!("IF(A{row}>0,\"row_\"&A{row},\"zero\")")
        };
        sheet1.push((addr(3, row), ordinary(&c_f)));
        // Col E: exact spelling distinctions (1 vs 1.0 vs whitespace vs $A vs A$),
        // interleaved with AST-distinct rows so none of the AST-equivalent spellings
        // are adjacent (each must be certified and matched strictly by exact spelling).
        let e_f = match row % 6 {
            0 => format!("A{row}+1"),
            1 => format!("$A{row}+1"),
            2 => format!("A{row}+1.0"),
            3 => format!("A${row}+1"),
            4 => format!("A{row} + 1"),
            _ => format!("A{row}+2"),
        };
        sheet1.push((addr(5, row), ordinary(&e_f)));
        // Sheet2: same formulas on a second sheet (must not reuse Sheet1 template IDs across sheets)
        sheet2.push((addr(2, row), ordinary(&format!("A{row}*$D$1+{}", row % 17))));
    }
    let bytes = xlsx(&[("Sheet1", sheet1), ("Sheet2", sheet2)]);

    for deferred in [false, true] {
        let mut off = load(&bytes, deferred, SourceFamilyMode::Off);
        let mut on = load(&bytes, deferred, SourceFamilyMode::On);
        let mut oracle = load(&bytes, deferred, SourceFamilyMode::Oracle);
        off.evaluate_all().unwrap();
        on.evaluate_all().unwrap();
        oracle.evaluate_all().unwrap();

        for (sheet, cols) in [
            ("Sheet1", [2u32, 3, 5].as_slice()),
            ("Sheet2", [2u32].as_slice()),
        ] {
            for row in 1..=rows {
                for &col in cols {
                    assert_eq!(
                        on.get_cell_value(sheet, row, col),
                        off.get_cell_value(sheet, row, col),
                        "deferred={deferred} {sheet} R{row}C{col}"
                    );
                    assert_eq!(
                        oracle.get_cell_value(sheet, row, col),
                        off.get_cell_value(sheet, row, col),
                        "oracle deferred={deferred} {sheet} R{row}C{col}"
                    );
                    assert_eq!(
                        formula_text(&on, sheet, row, col),
                        formula_text(&off, sheet, row, col),
                        "text deferred={deferred} {sheet} R{row}C{col}"
                    );
                }
            }
        }

        let c_on = counters(&on);
        // Sheet1: 17 (col B) + 2 (col C) + 5 repeating + 13 unique `A$r+1` (rows 3,9,...,75)
        // = 37 templates on Sheet1; Sheet2: 17 templates -> 54 total parses.
        assert_eq!(c_on.parse_calls, 54, "{c_on:?}");
        assert_eq!(c_on.recent_members, u64::from(rows) * 4 - 54, "{c_on:?}");
        assert_eq!(c_on.parsed_members, 0, "{c_on:?}");
        assert_eq!(
            c_on.parse_calls
                + c_on.shared_members
                + c_on.adjacent_members
                + c_on.recent_members
                + c_on.parse_cache_hits,
            c_on.formulas
        );

        let c_oracle = counters(&oracle);
        assert_eq!(c_oracle.oracle_mismatches, 0, "{c_oracle:?}");
        assert_eq!(
            c_oracle.oracle_checked,
            c_oracle.shared_members + c_oracle.adjacent_members + c_oracle.recent_members
        );

        // Structural edit + undo/redo parity on nonadjacent recent-template families.
        let mut log_off = ChangeLog::new();
        let mut undo_off = UndoEngine::new();
        let mut log_on = ChangeLog::new();
        let mut undo_on = UndoEngine::new();
        for (eng, log, undo) in [
            (&mut off, &mut log_off, &mut undo_off),
            (&mut on, &mut log_on, &mut undo_on),
        ] {
            eng.set_cell_value("Sheet1", 1, 4, LiteralValue::Number(7.0))
                .unwrap();
            eng.action_with_logger(log, "insert", |a| {
                a.insert_rows("Sheet1", 10, 3).map(|_| ())
            })
            .unwrap();
            eng.evaluate_all().unwrap();
            eng.undo_logged(undo, log).unwrap();
            eng.evaluate_all().unwrap();
        }
        for row in 1..=rows {
            for col in [2u32, 3, 5] {
                assert_eq!(
                    on.get_cell_value("Sheet1", row, col),
                    off.get_cell_value("Sheet1", row, col),
                    "after undo deferred={deferred} R{row}C{col}"
                );
            }
        }
    }
}

#[test]
fn shared_followers_overrides_invalid_refs_and_long_formulas_stay_exact() {
    let mut main = Vec::new();
    let rows = 40u32;
    main.push(("D1", Cell::Num(2.0)));
    for row in 1..=rows {
        main.push((addr(1, row), Cell::Num(f64::from(row))));
    }
    // Two separate shared groups with the same template (si=0 on B1:B15, si=1 on B20:B40),
    // interrupted by ordinary overrides and invalid/uncertified syntax in B16:B19 and B25.
    main.push(("B1", anchor(0, "B1:B15", "A1*$D$1+7")));
    for row in 2..=15 {
        main.push((addr(2, row), copy(0)));
    }
    main.push(("B16", ordinary("a16*$D$1+7"))); // lowercase non-canonical -> uncertified
    main.push(("B17", ordinary("A017*$D$1+7"))); // leading zero -> uncertified
    main.push(("B18", ordinary("#REF!+A18"))); // error literal -> uncertified
    main.push(("B19", ordinary("Missing!A19+1"))); // missing sheet -> uncertified
    main.push(("B20", anchor(1, "B20:B40", "A20*$D$1+7")));
    for row in 21..=40 {
        if row == 25 {
            main.push((addr(2, row), ordinary("A25*99"))); // override inside shared range
        } else {
            main.push((addr(2, row), copy(1)));
        }
    }
    // Long repeating formula (> 512 bytes) in col C: excluded from recent cache, still exact.
    let long_terms = (0..30)
        .map(|i| format!("IF($D$1>{i},A{{r}}*{},0)", i + 1))
        .collect::<Vec<_>>()
        .join("+");
    for row in 1..=6u32 {
        let f = if row % 2 == 1 {
            long_terms.replace("{r}", &row.to_string())
        } else {
            format!("A{row}+1")
        };
        main.push((addr(3, row), ordinary(&f)));
    }

    let bytes = xlsx(&[("Sheet1", main)]);
    for deferred in [false, true] {
        let mut off = load(&bytes, deferred, SourceFamilyMode::Off);
        let mut on = load(&bytes, deferred, SourceFamilyMode::On);
        let mut oracle = load(&bytes, deferred, SourceFamilyMode::Oracle);
        off.evaluate_all().unwrap();
        on.evaluate_all().unwrap();
        oracle.evaluate_all().unwrap();

        for row in 1..=rows {
            for col in [2u32, 3] {
                assert_eq!(
                    on.get_cell_value("Sheet1", row, col),
                    off.get_cell_value("Sheet1", row, col),
                    "deferred={deferred} R{row}C{col}"
                );
                assert_eq!(
                    oracle.get_cell_value("Sheet1", row, col),
                    off.get_cell_value("Sheet1", row, col),
                    "oracle deferred={deferred} R{row}C{col}"
                );
                assert_eq!(
                    formula_text(&on, "Sheet1", row, col),
                    formula_text(&off, "Sheet1", row, col),
                    "text deferred={deferred} R{row}C{col}"
                );
            }
        }
        let c = counters(&on);
        // B16..B19 stay uncertified; B20 matches B1 via recent and seeds shared_roots[1],
        // so B26 (after the B25 override) matches shared_roots[1] without parsing.
        assert_eq!(c.templates_uncertified, 4, "{c:?}");
        assert!(c.recent_members >= 1, "{c:?}");
        assert!(c.shared_members >= 1, "{c:?}");
        let co = counters(&oracle);
        assert_eq!(co.oracle_mismatches, 0, "{co:?}");
        assert_eq!(
            co.oracle_checked,
            co.shared_members + co.adjacent_members + co.recent_members
        );
    }
}
