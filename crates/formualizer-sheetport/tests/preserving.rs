//! SheetPort over a workbook opened with `Workbook::open_preserving`: typed
//! port writes, evaluation with per-call overrides and batch runs keep the
//! source package attached, so the workbook behind the session can be saved
//! back with everything it did not touch intact.
#[path = "../../formualizer-workbook/tests/support/source_xlsx.rs"]
mod source_xlsx;

use chrono::TimeZone;
use formualizer_common::LiteralValue;
use formualizer_eval::engine::DeterministicMode;
use formualizer_eval::timezone::TimeZoneSpec;
use formualizer_eval::traits::VolatileLevel;
use formualizer_sheetport::{
    BatchInput, BatchOptions, EvalOptions, InputUpdate, PortValue, SheetPort, SheetPortError,
    SheetPortSession, TableRow, TableValue,
};
use formualizer_workbook::{
    IoError, PreservationState, Workbook, XlsxRecalculateOptions, recalculate_xlsx_bytes,
};
use sheetport_spec::Manifest;
use source_xlsx::*;
use std::collections::BTreeMap;

const FULL_PASS: &str = "preserving save needs a completed full pass: call evaluate_all()";
const TABLE: &str = "xl/tables/table1.xml";

/// One styled sheet: two inputs (B1, B2), a dynamic array that follows B1
/// (C2, read by C9), a formula no port names (B7), a balance that reads a
/// cell the source does not have (B10 reads B8) and the `Sales` table
/// (E1:F4), read by structured reference (H1) and by address (H2).
const MODEL_ROWS: &str = concat!(
    "<row r=\"1\" spans=\"1:8\"><c r=\"A1\" t=\"s\"><v>0</v></c><c r=\"B1\" s=\"1\"><v>3</v></c>",
    "<c r=\"E1\" t=\"inlineStr\"><is><t>Item</t></is></c><c r=\"F1\" t=\"inlineStr\"><is><t>Amount</t></is></c>",
    "<c r=\"H1\"><f>SUM(Sales[Amount])</f><v>0</v></c></row>",
    "<row r=\"2\" spans=\"1:8\"><c r=\"B2\" s=\"1\"><v>10</v></c>",
    "<c r=\"C2\" s=\"1\" cm=\"1\"><f t=\"array\" ref=\"C2:C4\">_xlfn.SEQUENCE($B$1)</f><v>1</v></c>",
    "<c r=\"E2\" t=\"inlineStr\"><is><t>a</t></is></c><c r=\"F2\" s=\"1\"><v>2</v></c>",
    "<c r=\"H2\"><f>SUM(F2:F10)</f><v>0</v></c></row>",
    "<row r=\"3\" spans=\"1:8\"><c r=\"C3\" s=\"1\"><v>2</v></c>",
    "<c r=\"E3\" t=\"inlineStr\"><is><t>b</t></is></c><c r=\"F3\" s=\"1\"><v>3</v></c></row>",
    "<row r=\"4\" spans=\"1:8\"><c r=\"C4\" s=\"1\"><v>3</v></c>",
    "<c r=\"E4\" t=\"inlineStr\"><is><t>c</t></is></c><c r=\"F4\" s=\"1\"><v>4</v></c></row>",
    "<row r=\"6\" spans=\"1:8\"><c r=\"B6\"><f>B1*B2</f><v>0</v></c></row>",
    "<row r=\"7\" spans=\"1:8\"><c r=\"B7\"><f>B6+1</f><v>0</v></c></row>",
    "<row r=\"9\" spans=\"1:8\"><c r=\"C9\"><f>SUM(C2#)</f><v>0</v></c></row>",
    "<row r=\"10\" spans=\"1:8\"><c r=\"B10\"><f>B6+B8</f><v>0</v></c></row>",
    "<row r=\"11\" spans=\"1:8\"><c r=\"A11\" t=\"s\"><v>1</v></c></row>",
);

/// The producer-shaped package of the workbook tests (styles, shared
/// strings, comments, a VML drawing, an opaque member, dynamic-array
/// metadata) with [`MODEL_ROWS`] and the `Sales` table part.
fn model() -> Vec<u8> {
    let mut parts = package("A1:H11", MODEL_ROWS, "");
    parts.insert(
        TABLE.into(),
        table_xml(1, "Sales", "E1:F4", &["Item", "Amount"], false),
    );
    let parts = edit(
        parts,
        TYPES,
        METADATA_OVERRIDE,
        &format!(
            "{METADATA_OVERRIDE}<Override PartName=\"/{TABLE}\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.table+xml\"/>"
        ),
    );
    let parts = edit(
        parts,
        "xl/worksheets/_rels/sheet1.xml.rels",
        "</Relationships>",
        &format!(
            "<Relationship Id=\"rId3\" Type=\"{OFFICE}/table\" Target=\"../tables/table1.xml\"/></Relationships>"
        ),
    );
    pack(&edit(
        parts,
        SHEET,
        "<legacyDrawing r:id=\"rId1\"/>",
        "<legacyDrawing r:id=\"rId1\"/><tableParts count=\"1\"><tablePart r:id=\"rId3\"/></tableParts>",
    ))
}

const MODEL_MANIFEST: &str = r#"
spec: fio
spec_version: "0.3.0"
capabilities: { profile: full-v0 }
manifest: { id: model, name: Model }
ports:
  - id: count
    dir: in
    shape: scalar
    location: { a1: Sheet1!B1 }
    schema: { type: number }
  - id: rate
    dir: in
    shape: scalar
    location: { a1: Sheet1!B2 }
    schema: { type: number }
  - id: sales
    dir: in
    shape: table
    location: { table: { name: Sales, area: body } }
    schema:
      kind: table
      columns:
        - { name: Item, type: string }
        - { name: Amount, type: number }
  - id: product
    dir: out
    shape: scalar
    location: { a1: Sheet1!B6 }
    schema: { type: number }
  - id: spill_sum
    dir: out
    shape: scalar
    location: { a1: Sheet1!C9 }
    schema: { type: number }
  - id: balance
    dir: out
    shape: scalar
    location: { a1: Sheet1!B10 }
    schema: { type: number }
  - id: sales_total
    dir: out
    shape: scalar
    location: { a1: Sheet1!H1 }
    schema: { type: number }
  - id: sales_by_address
    dir: out
    shape: scalar
    location: { a1: Sheet1!H2 }
    schema: { type: number }
"#;

fn open(bytes: &[u8]) -> Workbook {
    Workbook::open_preserving(bytes.to_vec(), XlsxRecalculateOptions::workbook())
        .expect("opened preserving")
}
fn session(bytes: &[u8], manifest: &str) -> SheetPortSession {
    SheetPortSession::new(
        open(bytes),
        Manifest::from_yaml_str(manifest).expect("manifest"),
    )
    .expect("session binds")
}
fn n(v: f64) -> LiteralValue {
    LiteralValue::Number(v)
}
fn scalars(values: &[(&str, f64)]) -> InputUpdate {
    values.iter().map(|(id, v)| (*id, n(*v))).collect()
}
fn sales(rows: &[(&str, f64)]) -> InputUpdate {
    let rows = rows
        .iter()
        .map(|(item, amount)| {
            TableRow::new(BTreeMap::from([
                ("Item".into(), LiteralValue::Text((*item).into())),
                ("Amount".into(), n(*amount)),
            ]))
        })
        .collect();
    let mut update = InputUpdate::new();
    update.insert("sales", PortValue::Table(TableValue::new(rows)));
    update
}
#[track_caller]
fn number(outputs: &formualizer_sheetport::OutputSnapshot, id: &str) -> f64 {
    match outputs.get(id).and_then(PortValue::as_scalar) {
        Some(LiteralValue::Number(v)) => *v,
        other => panic!("output {id}: expected a number, got {other:?}"),
    }
}
fn fixed_clock() -> DeterministicMode {
    DeterministicMode::Enabled {
        timestamp_utc: chrono::Utc
            .with_ymd_and_hms(2026, 11, 30, 12, 0, 0)
            .single()
            .expect("timestamp"),
        timezone: TimeZoneSpec::Utc,
    }
}
/// Seed and clock overrides, as a caller asking for a repeatable run sets them.
fn overrides() -> EvalOptions {
    EvalOptions {
        rng_seed: Some(20_261_130),
        deterministic_mode: Some(fixed_clock()),
        ..EvalOptions::default()
    }
}
#[track_caller]
fn blocked<T>(result: Result<T, IoError>, needle: &str) {
    match result {
        Ok(_) => panic!("saved; expected a refusal containing {needle:?}"),
        Err(IoError::Backend { backend, message }) => {
            assert_eq!(backend, "xlsx-preserving");
            assert!(
                message.contains(needle),
                "expected {needle:?}, got {message:?}"
            );
        }
        Err(other) => panic!("expected a state error ({needle:?}), got {other:?}"),
    }
}
/// Save, twice: the same state gives the same bytes.
#[track_caller]
fn save(wb: &Workbook) -> Vec<u8> {
    let first = wb.to_preserved_xlsx_bytes().expect("saved");
    let again = wb.to_preserved_xlsx_bytes().expect("saved again");
    assert!(first.bytes == again.bytes, "materializing twice differs");
    first.bytes
}
/// Every part except `touched` is byte-identical to the source.
#[track_caller]
fn assert_other_parts_unchanged(source: &[u8], out: &[u8], touched: &[&str]) {
    let mut a = unpack(source);
    let mut b = unpack(out);
    for name in touched {
        a.remove(*name);
        b.remove(*name);
    }
    assert_eq!(a, b);
}

#[test]
fn write_inputs_evaluate_once_evaluate_all_save_keeps_the_package() {
    let source = model();
    let mut session = session(&source, MODEL_MANIFEST);
    assert!(session.workbook().has_preserving_sink());

    session
        .write_inputs(scalars(&[("count", 5.0), ("rate", 4.0)]))
        .unwrap();
    let outputs = session.evaluate_once(overrides()).unwrap();
    assert_eq!(number(&outputs, "product"), 20.0);
    assert_eq!(number(&outputs, "spill_sum"), 15.0);
    assert_eq!(number(&outputs, "sales_total"), 9.0);

    // The overrides left the source attached, but `evaluate_once` computes
    // the output ports' precedents only: a save is refused, with the reason,
    // until a full pass.
    let wb = session.workbook();
    assert!(wb.has_preserving_sink());
    let status = wb.preservation_status();
    assert_eq!(
        (status.state, status.edits),
        (PreservationState::Ingested, 2)
    );
    assert_eq!(status.save_blocked_by.as_deref(), Some(FULL_PASS));
    blocked(wb.to_preserved_xlsx_bytes(), FULL_PASS);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.xlsx");
    blocked(wb.save_preserving(&path), FULL_PASS);
    assert!(!path.exists(), "a refused save writes nothing");

    // The full pass computes what `evaluate_once` left: B7, which no port names.
    let pass = session.workbook_mut().evaluate_all().unwrap();
    assert_eq!(pass.computed_vertices, 1);
    // Reading the ports evaluates nothing: the workbook stays saveable.
    assert_eq!(session.read_outputs().unwrap().inner(), outputs.inner());
    let wb = session.workbook();
    assert_eq!(wb.preservation_status().state, PreservationState::Clean);
    let out = save(wb);
    let saved = wb.save_preserving(&path).unwrap();
    assert!(saved.bytes == out && std::fs::read(&path).unwrap() == out);

    let xml = sheet_xml(&out);
    // The edited inputs keep their format.
    assert!(xml.contains("<c r=\"B1\" s=\"1\"><v>5</v></c>"), "{xml}");
    assert!(xml.contains("<c r=\"B2\" s=\"1\"><v>4</v></c>"), "{xml}");
    // The dynamic array keeps its formula, format and metadata index and
    // covers its five members; every cache is current, B7's included.
    assert!(
        xml.contains("<c r=\"C2\" s=\"1\" cm=\"1\"><f t=\"array\" ref=\"C2:C6\">_xlfn.SEQUENCE($B$1)</f><v>1</v></c>"),
        "{xml}"
    );
    let sheet = parse_sheet(&xml);
    for (cell, value) in [
        ("C6", "5"),
        ("B6", "20"),
        ("B7", "21"),
        ("C9", "15"),
        ("H1", "9"),
    ] {
        assert_eq!(sheet.cell(cell).v.as_deref(), Some(value), "{cell}");
    }
    // Styles, shared strings, the table, the metadata, the comments, the
    // drawing and the opaque member are the source's bytes.
    assert_other_parts_unchanged(&source, &out, &[SHEET]);
    let parts = unpack(&out);
    for part in [
        TABLE,
        METADATA,
        "xl/styles.xml",
        "xl/sharedStrings.xml",
        "custom/opaque.bin",
    ] {
        assert!(parts.contains_key(part), "{part}");
    }

    // The saved package reads back to the session's values.
    let mut reopened = open(&out);
    reopened.evaluate_all().unwrap();
    for (row, col) in [
        (1, 2),
        (2, 2),
        (6, 2),
        (7, 2),
        (6, 3),
        (9, 3),
        (10, 2),
        (1, 8),
    ] {
        assert_eq!(
            reopened.get_value("Sheet1", row, col),
            wb.get_value("Sheet1", row, col),
            "R{row}C{col}"
        );
    }
}

#[test]
fn typed_ports_and_a_discovered_plug_save_together() {
    let source = model();
    let mut session = session(&source, MODEL_MANIFEST);
    session
        .write_inputs(scalars(&[("count", 4.0), ("rate", 2.5)]))
        .unwrap();
    let outputs = session.evaluate_once(EvalOptions::default()).unwrap();
    let difference = number(&outputs, "balance");
    assert_eq!(difference, 10.0);

    // A plug whose address comes from the results is not a port: it goes
    // through the workbook. A cell the source cannot take is refused and
    // changes nothing; the session carries on.
    let refused = session
        .workbook_mut()
        .set_value("Sheet1", 3, 3, n(-difference));
    assert!(
        matches!(refused, Err(IoError::Unsupported { .. })),
        "{refused:?}"
    );
    assert!(session.workbook().has_preserving_sink());
    assert_eq!(session.workbook().preservation_status().edits, 2);
    session
        .workbook_mut()
        .set_value("Sheet1", 8, 2, n(-difference))
        .unwrap();
    let outputs = session.evaluate_once(EvalOptions::default()).unwrap();
    assert_eq!(number(&outputs, "balance"), 0.0);

    session.workbook_mut().evaluate_all().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("plugged.xlsx");
    let saved = session.workbook().save_preserving(&path).unwrap();
    let out = std::fs::read(&path).unwrap();
    assert!(out == saved.bytes && out == save(session.workbook()));

    let xml = sheet_xml(&out);
    assert!(xml.contains("<c r=\"B1\" s=\"1\"><v>4</v></c>"), "{xml}");
    assert!(xml.contains("<c r=\"B2\" s=\"1\"><v>2.5</v></c>"), "{xml}");
    // The plug is a new row between the source's rows 7 and 9.
    assert!(
        xml.contains("</row><row r=\"8\"><c r=\"B8\"><v>-10</v></c></row><row r=\"9\""),
        "{xml}"
    );
    assert_eq!(parse_sheet(&xml).cell("B10").v.as_deref(), Some("0"));
    assert_other_parts_unchanged(&source, &out, &[SHEET]);
    // Two port cells and the plug, in sheet order.
    let edits: Vec<_> = session
        .workbook()
        .preserving_edits()
        .iter()
        .map(|edit| (edit.row, edit.col))
        .collect();
    assert_eq!(edits, [(1, 2), (2, 2), (8, 2)]);
}

#[test]
fn every_eval_option_override_keeps_the_source_attached() {
    // B1 = RAND(), B2 = NOW(), B3 = A1*2; all three are outputs.
    let source = pack(&without_metadata(package(
        "A1:B3",
        concat!(
            "<row r=\"1\"><c r=\"A1\" s=\"1\"><v>2</v></c><c r=\"B1\"><f>RAND()</f><v>0</v></c></row>",
            "<row r=\"2\"><c r=\"B2\"><f>NOW()</f><v>0</v></c></row>",
            "<row r=\"3\"><c r=\"B3\"><f>A1*2</f><v>0</v></c></row>",
        ),
        "",
    )));
    let manifest = r#"
spec: fio
spec_version: "0.3.0"
manifest: { id: volatile, name: Volatile }
ports:
  - id: input
    dir: in
    shape: scalar
    location: { a1: Sheet1!A1 }
    schema: { type: number }
  - id: random
    dir: out
    shape: scalar
    location: { a1: Sheet1!B1 }
    schema: { type: number }
  - id: now
    dir: out
    shape: scalar
    location: { a1: Sheet1!B2 }
    schema: { type: number }
  - id: doubled
    dir: out
    shape: scalar
    location: { a1: Sheet1!B3 }
    schema: { type: number }
"#;
    let mut session = session(&source, manifest);
    session.workbook_mut().evaluate_all().unwrap();
    let opened_now = session.workbook().get_value("Sheet1", 2, 2);
    let config = session.workbook().eval_config().clone();
    let budgets = session
        .workbook()
        .engine()
        .evaluation_resource_budgets()
        .clone();
    let mut tight = budgets.clone();
    tight.optimization.max_threads = Some(1);
    assert_ne!(tight, budgets);
    // 2026-11-30T12:00:00Z as an Excel serial.
    let fixed_serial = 46356.5;

    let each = [
        EvalOptions {
            rng_seed: Some(7),
            ..EvalOptions::default()
        },
        EvalOptions {
            deterministic_mode: Some(fixed_clock()),
            ..EvalOptions::default()
        },
        EvalOptions {
            freeze_volatile: true,
            ..EvalOptions::default()
        },
        EvalOptions {
            budgets: Some(tight.clone()),
            ..EvalOptions::default()
        },
        EvalOptions {
            rng_seed: Some(7),
            deterministic_mode: Some(fixed_clock()),
            freeze_volatile: true,
            budgets: Some(tight),
            ..EvalOptions::default()
        },
    ];
    let mut seeded = Vec::new();
    for (case, options) in each.into_iter().enumerate() {
        let fixed = options.deterministic_mode.is_some();
        let seed = options.rng_seed;
        session
            .write_inputs(scalars(&[("input", 3.0 + case as f64)]))
            .unwrap();
        let outputs = session.evaluate_once(options).unwrap();
        assert_eq!(number(&outputs, "doubled"), 2.0 * (3.0 + case as f64));
        if fixed {
            assert_eq!(number(&outputs, "now"), fixed_serial, "case {case}");
        }
        if seed.is_some() {
            seeded.push(number(&outputs, "random"));
        }

        // The source is still attached and the settings are the workbook's again.
        let wb = session.workbook();
        assert!(wb.has_preserving_sink(), "case {case}");
        assert_eq!(wb.preservation_status().state, PreservationState::Dirty);
        let now = wb.eval_config();
        assert_eq!(now.workbook_seed, config.workbook_seed, "case {case}");
        assert_eq!(now.volatile_level, config.volatile_level, "case {case}");
        assert_eq!(
            now.deterministic_mode, config.deterministic_mode,
            "case {case}"
        );
        assert_eq!(
            wb.engine().evaluation_resource_budgets(),
            &budgets,
            "case {case}"
        );
    }
    // The same seed gives the same draw.
    assert_eq!(seeded.len(), 2);
    assert_eq!(seeded[0], seeded[1]);

    // An override is for its call: the pass behind the save runs under the
    // workbook's own settings, at the instant the workbook was opened.
    session.workbook_mut().evaluate_all().unwrap();
    let wb = session.workbook();
    assert_eq!(wb.get_value("Sheet1", 2, 2), opened_now);
    assert_ne!(opened_now, Some(n(fixed_serial)));
    assert_eq!(wb.eval_config().volatile_level, VolatileLevel::Always);
    let out = save(wb);
    assert!(
        sheet_xml(&out).contains("<c r=\"A1\" s=\"1\"><v>7</v></c>"),
        "{}",
        sheet_xml(&out)
    );

    // A setting that should hold for the saved file is set on the workbook.
    let wb = session.workbook_mut();
    wb.set_workbook_seed(7);
    wb.set_deterministic_mode(fixed_clock()).unwrap();
    assert!(wb.has_preserving_sink());
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 1, 2), Some(n(seeded[0])));
    assert_eq!(wb.get_value("Sheet1", 2, 2), Some(n(fixed_serial)));
    let out = save(wb);
    assert_eq!(
        parse_sheet(&sheet_xml(&out)).cell("B2").v.as_deref(),
        Some("46356.5")
    );
}

#[test]
fn a_table_port_write_of_the_same_row_count_keeps_the_source() {
    let source = model();
    let mut session = session(&source, MODEL_MANIFEST);
    // SheetPort resizes a native table on every write, here to the size it has.
    session
        .write_inputs(sales(&[("a", 20.0), ("b", 30.5), ("renamed", 4.0)]))
        .unwrap();
    let wb = session.workbook();
    assert!(wb.has_preserving_sink());
    // F2, F3 and E4 changed; the cells written with the source's values are
    // not edits.
    assert_eq!(wb.preservation_status().edits, 3);
    assert_eq!(wb.table_metadata("Sales").unwrap().end_row, 4);

    let outputs = session.evaluate_once(overrides()).unwrap();
    assert_eq!(number(&outputs, "sales_total"), 54.5);
    assert!(session.workbook().has_preserving_sink());
    session.workbook_mut().evaluate_all().unwrap();
    let out = save(session.workbook());
    let xml = sheet_xml(&out);
    assert!(xml.contains("<c r=\"F2\" s=\"1\"><v>20</v></c>"), "{xml}");
    assert!(xml.contains("<c r=\"F3\" s=\"1\"><v>30.5</v></c>"), "{xml}");
    assert!(
        xml.contains("<c r=\"E4\" t=\"inlineStr\"><is><t>renamed</t></is></c>"),
        "{xml}"
    );
    assert_eq!(parse_sheet(&xml).cell("H1").v.as_deref(), Some("54.5"));
    // The table part is the source's.
    assert_other_parts_unchanged(&source, &out, &[SHEET]);
}

#[test]
fn a_table_port_write_that_changes_the_row_count_releases_the_source() {
    for (rows, total, by_structured_reference, reason) in [
        (
            vec![("a", 1.0), ("b", 2.0), ("c", 3.0), ("d", 4.0), ("e", 5.0)],
            15.0,
            6.0,
            "table \"Sales\" resized: 3 to 5 body rows (action sheetport.write_inputs)",
        ),
        (
            vec![("a", 1.0), ("b", 2.0)],
            3.0,
            3.0,
            "table \"Sales\" resized: 3 to 2 body rows (action sheetport.write_inputs)",
        ),
    ] {
        let mut session = session(&model(), MODEL_MANIFEST);
        session.write_inputs(sales(&rows)).unwrap();
        // The write went through and the outputs compute.
        let wb = session.workbook();
        assert_eq!(
            wb.table_metadata("Sales").unwrap().end_row,
            1 + rows.len() as u32
        );
        let outputs = session.evaluate_once(overrides()).unwrap();
        assert_eq!(number(&outputs, "sales_by_address"), total);
        // Known limit: a source-preserving workbook reads a structured
        // reference as the range the table had in the file, so `Sales[Amount]`
        // does not see rows 5 and 6 of the grown table.
        assert_eq!(number(&outputs, "sales_total"), by_structured_reference);

        // The source is released, and the status names the table.
        let wb = session.workbook();
        assert!(!wb.has_preserving_sink());
        let status = wb.preservation_status();
        assert_eq!(status.state, PreservationState::Invalidated);
        assert_eq!(status.save_blocked_by.as_deref(), Some(reason));
        // A full pass does not bring the source back; the save says why.
        session.workbook_mut().evaluate_all().unwrap();
        let wb = session.workbook();
        blocked(wb.to_preserved_xlsx_bytes(), reason);
        // The workbook is an ordinary one now: the synthesized export works.
        assert!(!wb.to_xlsx_bytes().unwrap().is_empty());
    }
}

#[test]
fn a_refused_port_write_changes_nothing() {
    // `spill` is bound onto a cell of the dynamic array, which the source
    // cannot take as a literal.
    let manifest = MODEL_MANIFEST.replace(
        "  - id: product\n",
        "  - id: spill\n    dir: in\n    shape: scalar\n    location: { a1: Sheet1!C3 }\n    schema: { type: number }\n  - id: product\n",
    );
    let source = model();
    let mut session = session(&source, &manifest);
    session.workbook_mut().evaluate_all().unwrap();
    let before = save(session.workbook());

    // One update: accepted scalar and table cells, then the refused cell.
    let mut update = sales(&[("a", 10.0), ("b", 20.0), ("c", 30.0)]);
    update.insert("count", PortValue::Scalar(n(6.0)));
    update.insert("spill", PortValue::Scalar(n(1.0)));
    let error = session.write_inputs(update).unwrap_err();
    assert!(
        matches!(
            &error,
            SheetPortError::Workbook {
                source: IoError::Unsupported { .. }
            }
        ),
        "{error:?}"
    );

    // All or nothing: no cell, no edit, and the save is the same.
    let wb = session.workbook();
    assert!(wb.has_preserving_sink());
    assert_eq!(wb.get_value("Sheet1", 1, 2), Some(n(3.0)));
    assert_eq!(wb.get_value("Sheet1", 2, 6), Some(n(2.0)));
    // The cells before the refused one reached the engine and were rolled
    // back, so the next save wants a pass; it writes what the last one did.
    let status = wb.preservation_status();
    assert_eq!((status.state, status.edits), (PreservationState::Dirty, 0));
    session.workbook_mut().evaluate_all().unwrap();
    assert!(save(session.workbook()) == before);
}

#[test]
fn a_batch_run_ends_with_no_edits() {
    let source = model();
    let untouched = recalculate_xlsx_bytes(&source, XlsxRecalculateOptions::workbook()).unwrap();
    let mut wb = open(&source);
    {
        let mut port =
            SheetPort::new(&mut wb, Manifest::from_yaml_str(MODEL_MANIFEST).unwrap()).unwrap();
        let mut executor = port
            .batch(BatchOptions {
                eval: overrides(),
                ..BatchOptions::default()
            })
            .unwrap();
        let mut table_and_scalar = sales(&[("x", 5.0), ("y", 6.0), ("z", 7.0)]);
        table_and_scalar.insert("rate", PortValue::Scalar(n(0.5)));
        let results = executor
            .run([
                BatchInput::new("more", scalars(&[("count", 6.0), ("rate", 2.0)])),
                BatchInput::new("fewer", scalars(&[("count", 2.0)])),
                BatchInput::new("table", table_and_scalar),
            ])
            .unwrap();
        let read = |index: usize, id: &str| number(&results[index].outputs, id);
        assert_eq!((read(0, "product"), read(0, "spill_sum")), (12.0, 21.0));
        assert_eq!((read(1, "product"), read(1, "spill_sum")), (20.0, 3.0));
        assert_eq!((read(2, "product"), read(2, "sales_total")), (1.5, 18.0));
    }

    // Each scenario wrote cells; restoring the baseline wrote the source's
    // values back, which are not edits.
    assert!(wb.has_preserving_sink());
    assert_eq!(wb.preserving_edits(), Vec::new());
    let status = wb.preservation_status();
    assert_eq!(
        (status.state, status.edits),
        (PreservationState::Ingested, 0)
    );
    assert_eq!(status.save_blocked_by.as_deref(), Some(FULL_PASS));
    wb.evaluate_all().unwrap();
    // The save is what the package gives without the batch.
    assert!(save(&wb) == untouched.bytes);
}
