//! `Workbook.openPreserving`: edit and recalculate an XLSX package for as many
//! rounds as needed, then take it back with everything untouched kept.
#![cfg(all(target_arch = "wasm32", feature = "xlsx-recalc"))]
use formualizer_wasm::{Workbook, recalculate_xlsx_bytes};
use js_sys::{Array, Object, Reflect, Uint8Array};
use std::collections::BTreeMap;
use std::io::{Cursor, Read, Write};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_test::*;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

const SHEET: &str = "xl/worksheets/sheet1.xml";

/// One styled input, formulas that read it, a second input with its own
/// reader, and a merged region whose second cell cannot be written.
fn source() -> Vec<u8> {
    package(
        r#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><dimension ref="A1:C4"/><sheetData><row r="1"><c r="A1" s="1"><v>2</v></c><c r="B1"><f>A1*10</f><v>0</v></c><c r="C1"><f>B1+1</f><v>0</v></c></row><row r="2"><c r="A2"><v>7</v></c><c r="B2"><f>A2+1</f><v>0</v></c></row><row r="4"><c r="A4" t="inlineStr"><is><t>merged</t></is></c></row></sheetData><mergeCells count="1"><mergeCell ref="A4:B4"/></mergeCells></worksheet>"#,
    )
}

fn package(sheet: &str) -> Vec<u8> {
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    for (path, contents) in [
        (
            "[Content_Types].xml",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/></Types>"#,
        ),
        (
            "_rels/.rels",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
        ),
        (
            "xl/workbook.xml",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets><definedNames><definedName name="Input">Sheet1!$A$1</definedName></definedNames></workbook>"#,
        ),
        (
            "xl/_rels/workbook.xml.rels",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/></Relationships>"#,
        ),
        (
            "xl/styles.xml",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><numFmts count="1"><numFmt numFmtId="164" formatCode="0.00"/></numFmts><fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts><fills count="1"><fill><patternFill patternType="none"/></fill></fills><borders count="1"><border/></borders><cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/><xf numFmtId="164" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/></cellXfs></styleSheet>"#,
        ),
        (SHEET, sheet),
    ] {
        zip.start_file(path, options).unwrap();
        zip.write_all(contents.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

fn members(bytes: &[u8]) -> BTreeMap<String, Vec<u8>> {
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
    (0..archive.len())
        .map(|i| {
            let mut file = archive.by_index(i).unwrap();
            let name = file.name().expect("entry name").into_owned();
            let mut contents = Vec::new();
            file.read_to_end(&mut contents).unwrap();
            (name, contents)
        })
        .collect()
}

fn sheet_xml(bytes: &[u8]) -> String {
    String::from_utf8(members(bytes).remove(SHEET).unwrap()).unwrap()
}

fn open(bytes: &[u8]) -> Workbook {
    Workbook::open_preserving(Uint8Array::from(bytes), JsValue::UNDEFINED, None).unwrap()
}

fn field(value: &JsValue, key: &str) -> JsValue {
    Reflect::get(value, &key.into()).unwrap()
}

fn js(value: serde_json::Value) -> JsValue {
    js_sys::JSON::parse(&value.to_string()).unwrap()
}

/// A JS value as JSON text, for comparing whole reports.
fn text(value: &JsValue) -> String {
    js_sys::JSON::stringify(value).unwrap().into()
}

fn message(error: &JsValue) -> String {
    field(error, "message").as_string().unwrap_or_default()
}

fn state(wb: &Workbook) -> String {
    field(&wb.preservation_status().unwrap(), "state")
        .as_string()
        .unwrap()
}

fn value(wb: &Workbook, row: u32, col: u32) -> JsValue {
    let sheet = wb.sheet("Sheet1".into()).unwrap();
    sheet.get_value(row, col).unwrap()
}

fn preserved(wb: &Workbook) -> Vec<u8> {
    let result = wb.to_preserved_xlsx_bytes().unwrap();
    field(&result, "bytes")
        .dyn_into::<Uint8Array>()
        .unwrap()
        .to_vec()
}

/// A write the workbook is expected to refuse.
type Attempt<'a> = Box<dyn Fn() -> Result<(), JsValue> + 'a>;

fn set(wb: &Workbook, row: u32, col: u32, value: impl Into<JsValue>) -> Result<(), JsValue> {
    wb.set_value("Sheet1".into(), row, col, value.into())
}

#[wasm_bindgen_test]
fn edits_between_passes_are_written_with_every_cache() {
    let source = source();
    let wb = open(&source);
    assert!(wb.has_preserving_sink().unwrap());
    let status = wb.preservation_status().unwrap();
    assert_eq!(
        text(&status),
        r#"{"edits":0,"lastPass":null,"pass":0,"saveBlockedBy":"preserving save needs a completed full pass: call evaluate_all()","state":"ingested"}"#
    );
    // No pass stands yet: nothing can be taken, and the reason is given.
    let early = wb.to_preserved_xlsx_bytes().unwrap_err();
    assert_eq!(
        field(&early, "kind").as_string().unwrap(),
        "PreservingState"
    );
    assert!(message(&early).contains("needs a completed full pass"));

    // Pass 1, then an edit decided from what it computed.
    wb.evaluate_all().unwrap();
    assert_eq!(state(&wb), "clean");
    assert_eq!(value(&wb, 1, 2).as_f64(), Some(20.0));
    assert_eq!(value(&wb, 1, 3).as_f64(), Some(21.0));
    set(&wb, 1, 1, value(&wb, 2, 2).as_f64().unwrap() - 3.0).unwrap();
    assert_eq!(state(&wb), "dirty");
    assert!(wb.to_preserved_xlsx_bytes().is_err());

    // Pass 2 is incremental and says what it changed.
    let delta = wb.evaluate_all_with_delta(None).unwrap();
    assert_eq!(
        text(&field(&delta, "changed")),
        r#"[{"endColumn":3,"endRow":1,"sheet":"Sheet1","startColumn":2,"startRow":1}]"#
    );
    assert_eq!(text(&field(&delta, "overflowSheets")), "[]");
    let result = field(&delta, "result");
    // B1, C1 and the defined name that reads A1; not B2.
    assert_eq!(field(&result, "computedVertices").as_f64(), Some(3.0));
    assert_eq!(field(&result, "cycleErrors").as_f64(), Some(0.0));
    assert_eq!(value(&wb, 1, 3).as_f64(), Some(51.0));

    // A third round: a new row and a new cell in an existing one.
    let sheet = wb.sheet("Sheet1".into()).unwrap();
    sheet.set_value(6, 1, " a note".into()).unwrap();
    set(&wb, 2, 4, true).unwrap();
    wb.evaluate_all().unwrap();
    let status = wb.preservation_status().unwrap();
    assert_eq!(field(&status, "state").as_string().unwrap(), "clean");
    assert_eq!(field(&status, "pass").as_f64(), Some(3.0));
    assert_eq!(field(&status, "edits").as_f64(), Some(3.0));
    assert!(field(&status, "saveBlockedBy").is_null());
    let last = field(&status, "lastPass");
    assert_eq!(field(&last, "pass").as_f64(), Some(3.0));
    assert_eq!(field(&last, "computedVertices").as_f64(), Some(0.0));
    assert_eq!(field(&last, "volatileRecomputed").as_bool(), Some(false));
    assert!(field(&last, "clockNowUtc").is_string());

    let result: Object = wb.to_preserved_xlsx_bytes().unwrap().unchecked_into();
    let bytes: Uint8Array = field(&result, "bytes").dyn_into().unwrap();
    let output = bytes.to_vec();
    let summary = field(&result, "summary");
    assert_eq!(field(&summary, "status").as_string().unwrap(), "success");
    assert_eq!(field(&result, "formula_cells").as_f64(), Some(3.0));
    assert!(field(&result, "seed").is_bigint());
    // The same state gives the same bytes.
    assert_eq!(preserved(&wb), output);

    let xml = sheet_xml(&output);
    // The edited cell kept its style; the caches are the last pass's.
    assert!(xml.contains(r#"<c r="A1" s="1"><v>5</v></c>"#), "{xml}");
    assert!(
        xml.contains(r#"<c r="B1"><f>A1*10</f><v>50</v></c>"#),
        "{xml}"
    );
    assert!(
        xml.contains(r#"<c r="C1"><f>B1+1</f><v>51</v></c>"#),
        "{xml}"
    );
    assert!(
        xml.contains(r#"<c r="B2"><f>A2+1</f><v>8</v></c>"#),
        "{xml}"
    );
    // New cells are in order, as inline strings, with the dimension grown.
    assert!(xml.contains(r#"<c r="D2" t="b"><v>1</v></c>"#), "{xml}");
    assert!(
        xml.contains(r#"<row r="6"><c r="A6" t="inlineStr"><is><t xml:space="preserve"> a note</t></is></c></row>"#),
        "{xml}"
    );
    assert!(xml.find(r#"<row r="4""#).unwrap() < xml.find(r#"<row r="6""#).unwrap());
    assert!(xml.contains(r#"<dimension ref="A1:D6"/>"#), "{xml}");
    assert!(xml.contains(r#"<mergeCell ref="A4:B4"/>"#), "{xml}");
    // Every other part is the source's, byte for byte.
    let (before, after) = (members(&source), members(&output));
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>()
    );
    for (name, contents) in &before {
        assert_eq!(name == SHEET, contents != &after[name], "{name}");
    }
    // The output is a fixed point of the one-shot recalculation.
    let again: Object = recalculate_xlsx_bytes(bytes, None, JsValue::UNDEFINED)
        .unwrap()
        .unchecked_into();
    assert_eq!(field(&again, "cache_cells_changed").as_f64(), Some(0.0));
}

#[wasm_bindgen_test]
fn a_pass_without_edits_is_the_one_shot_recalculation() {
    let source = source();
    let options = js(serde_json::json!({
        "profile": "workbook",
        "rngSeed": 7,
        "deterministicTimestampUtc": "2024-01-02T03:04:05Z",
        "deterministicTimezone": "+02:00",
    }));
    let one_shot: Object = recalculate_xlsx_bytes(
        Uint8Array::from(source.as_slice()),
        Some(3),
        options.clone(),
    )
    .unwrap()
    .unchecked_into();
    let wb =
        Workbook::open_preserving(Uint8Array::from(source.as_slice()), options, Some(3)).unwrap();
    wb.evaluate_all().unwrap();
    let result: Object = wb.to_preserved_xlsx_bytes().unwrap().unchecked_into();

    let bytes = |result: &Object| {
        field(result, "bytes")
            .unchecked_into::<Uint8Array>()
            .to_vec()
    };
    assert_eq!(bytes(&result), bytes(&one_shot));
    // Everything but the bytes, which JSON cannot carry, and the 64-bit seed.
    let report = |result: &Object| {
        let copy = Object::assign(&Object::new(), result);
        Reflect::delete_property(&copy, &"bytes".into()).unwrap();
        Reflect::delete_property(&copy, &"seed".into()).unwrap();
        text(&copy)
    };
    assert_eq!(report(&result), report(&one_shot));
    assert_eq!(
        String::from(
            field(&result, "seed")
                .unchecked_into::<js_sys::BigInt>()
                .to_string(10)
                .unwrap()
        ),
        "7"
    );
    assert_eq!(
        text(&field(&result, "clock")),
        r#"{"now":"2024-01-02T05:04:05+02:00","timezone":"+02:00","fixed":true}"#
    );
}

#[wasm_bindgen_test]
fn close_preserving_releases_the_source_and_the_workbook_stays_readable() {
    let wb = open(&source());
    // A sheet handle shares the workbook: the release does not wait for it.
    let sheet = wb.sheet("Sheet1".into()).unwrap();
    wb.evaluate_all().unwrap();
    set(&wb, 1, 1, 3.0).unwrap();
    wb.evaluate_all().unwrap();
    assert!(wb.to_preserved_xlsx_bytes().is_ok());

    assert!(wb.close_preserving().unwrap());
    assert!(!wb.close_preserving().unwrap());
    assert!(!wb.has_preserving_sink().unwrap());
    assert_eq!(
        text(&wb.preservation_status().unwrap()),
        r#"{"edits":0,"lastPass":null,"pass":0,"saveBlockedBy":"the workbook has no source package attached (open_preserving)","state":"none"}"#
    );
    let closed = wb.to_preserved_xlsx_bytes().unwrap_err();
    assert_eq!(
        field(&closed, "kind").as_string().unwrap(),
        "PreservingState"
    );
    assert!(message(&closed).contains("no source package attached"));
    assert!(wb.apply_preserving_edits(Array::new().into()).is_err());
    assert!(wb.revert_preserving_cell("Sheet1".into(), 1, 1).is_err());

    // Values are still there, and it works as any other workbook.
    assert_eq!(sheet.get_value(1, 2).unwrap().as_f64(), Some(30.0));
    assert_eq!(value(&wb, 1, 3).as_f64(), Some(31.0));
    sheet.set_value(1, 1, 4.0.into()).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(sheet.get_value(1, 3).unwrap().as_f64(), Some(41.0));
    assert!(wb.begin_recalc(None).is_ok());
}

#[wasm_bindgen_test]
fn a_refused_target_throws_and_leaves_the_workbook_intact() {
    let wb = open(&source());
    wb.evaluate_all().unwrap();
    set(&wb, 1, 1, 3.0).unwrap();
    wb.evaluate_all().unwrap();
    let status = text(&wb.preservation_status().unwrap());
    let before = preserved(&wb);
    let sheet = wb.sheet("Sheet1".into()).unwrap();

    let refusals: Vec<(&str, Attempt<'_>)> = vec![
        // A merged cell other than its top-left would be invisible.
        ("merged", Box::new(|| set(&wb, 4, 2, 1.0))),
        (
            "sheet handle",
            Box::new(|| sheet.set_value(4, 2, 1.0.into())),
        ),
        // Formula edits are not available yet.
        (
            "formula",
            Box::new(|| wb.set_formula("Sheet1".into(), 2, 3, "=A1".into())),
        ),
        ("non-finite", Box::new(|| set(&wb, 2, 3, f64::NAN))),
        (
            "control character",
            Box::new(|| set(&wb, 2, 3, "bad\u{1}text")),
        ),
        // One refused cell refuses the whole batch.
        (
            "batch",
            Box::new(|| {
                wb.apply_preserving_edits(js(serde_json::json!([
                    ["Sheet1", 2, 3, 9],
                    {"sheet": "Sheet1", "row": 4, "column": 2, "value": 1},
                ])))
            }),
        ),
        (
            "formula edit",
            Box::new(|| {
                wb.apply_preserving_edits(js(serde_json::json!([
                    ["Sheet1", 2, 3, 9],
                    {"sheet": "Sheet1", "row": 3, "column": 3, "formula": "=A1"},
                ])))
            }),
        ),
        (
            "missing sheet",
            Box::new(|| wb.apply_preserving_edits(js(serde_json::json!([["Missing", 1, 1, 1]])))),
        ),
        ("undo", Box::new(|| wb.undo())),
    ];
    for (name, refused) in &refusals {
        let error = refused().expect_err(name);
        assert!(
            message(&error).contains("Unsupported feature"),
            "{name}: {}",
            message(&error)
        );
        // Nothing moved: not the values, not the edits, not the state.
        assert!(value(&wb, 2, 3).is_null(), "{name}");
        assert!(value(&wb, 4, 2).is_null(), "{name}");
        assert_eq!(value(&wb, 1, 3).as_f64(), Some(31.0), "{name}");
        assert_eq!(text(&wb.preservation_status().unwrap()), status, "{name}");
    }
    // Stepwise recalculation is refused without reserving a job.
    for _ in 0..2 {
        let refused = wb.begin_recalc(None).err().unwrap();
        assert_eq!(field(&refused, "code").as_string().unwrap(), "EVALUATION");
    }
    assert!(!wb.has_active_recalc_job().unwrap());
    assert_eq!(text(&wb.preservation_status().unwrap()), status);
    // Still clean, so what can be taken is what could be taken before.
    assert!(wb.has_preserving_sink().unwrap());
    assert_eq!(preserved(&wb), before);
}

#[wasm_bindgen_test]
fn apply_preserving_edits_takes_arrays_and_objects_and_reverts_by_cell() {
    let source = source();
    let wb = open(&source);
    wb.evaluate_all().unwrap();
    let untouched = preserved(&wb);

    wb.apply_preserving_edits(Array::new().into()).unwrap();
    let edits = js(serde_json::json!([
        ["Sheet1", 1, 1, 4],
        {"sheet": "Sheet1", "row": 6, "column": 2, "value": "text"},
        // null clears: A2 goes, and B2 reads an empty cell.
        {"sheet": "Sheet1", "row": 2, "column": 1, "value": null},
        // The value the source already has is not an edit.
        ["Sheet1", 4, 1, "merged"],
    ]));
    // A Date is written as its serial number.
    let edits: Array = edits.unchecked_into();
    edits.push(&Array::of4(
        &"Sheet1".into(),
        &6.into(),
        &3.into(),
        &js_sys::Date::new(&"2024-01-02T00:00:00Z".into()),
    ));
    wb.apply_preserving_edits(edits.into()).unwrap();
    let status = wb.preservation_status().unwrap();
    assert_eq!(field(&status, "edits").as_f64(), Some(4.0));
    assert_eq!(field(&status, "state").as_string().unwrap(), "dirty");
    wb.evaluate_all().unwrap();
    assert_eq!(value(&wb, 1, 3).as_f64(), Some(41.0));
    assert_eq!(value(&wb, 2, 2).as_f64(), Some(1.0));
    let xml = sheet_xml(&preserved(&wb));
    assert!(xml.contains(r#"<c r="A1" s="1"><v>4</v></c>"#), "{xml}");
    // A cleared cell stays in its row, empty.
    assert!(
        xml.contains(r#"<c r="A2"/><c r="B2"><f>A2+1</f><v>1</v></c>"#),
        "{xml}"
    );
    assert!(xml.contains(r#"<c r="C6"><v>45293</v></c>"#), "{xml}");

    // A malformed edit is refused before anything changes.
    for bad in [
        serde_json::json!("Sheet1!A1"),
        serde_json::json!([["Sheet1", 1, 1]]),
        serde_json::json!([["Sheet1", 0, 1, 1]]),
        serde_json::json!([["Sheet1", 1.5, 1, 1]]),
        serde_json::json!([[1, 1, 1, 1]]),
        serde_json::json!([{"sheet": "Sheet1", "row": 1, "column": 1}]),
        serde_json::json!([{"sheet": "Sheet1", "row": 1, "column": 1, "value": 1, "formula": "=1"}]),
        serde_json::json!([{"sheet": "Sheet1", "row": 1, "col": 1, "value": 1}]),
        serde_json::json!([["Sheet1", 1, 1, [1, 2]]]),
        serde_json::json!([["Sheet1", 1, 1, 9], ["Sheet1", 2, 2]]),
    ] {
        assert!(wb.apply_preserving_edits(js(bad.clone())).is_err(), "{bad}");
        assert_eq!(value(&wb, 1, 1).as_f64(), Some(4.0), "{bad}");
        assert_eq!(state(&wb), "clean", "{bad}");
    }

    // Reverting every edit gives back the untouched source's save.
    for (row, col) in [(1, 1), (6, 2), (2, 1), (6, 3)] {
        assert!(
            wb.revert_preserving_cell("Sheet1".into(), row, col)
                .unwrap()
        );
        assert!(
            !wb.revert_preserving_cell("Sheet1".into(), row, col)
                .unwrap()
        );
    }
    assert!(wb.revert_preserving_cell("Sheet1".into(), 0, 1).is_err());
    assert_eq!(state(&wb), "dirty");
    wb.evaluate_all().unwrap();
    assert_eq!(value(&wb, 2, 2).as_f64(), Some(8.0));
    assert_eq!(preserved(&wb), untouched);
}

#[wasm_bindgen_test]
fn native_temporal_egress_is_refused_and_serial_keeps_the_source() {
    let wb = open(&source());
    wb.evaluate_all().unwrap();
    let status = text(&wb.preservation_status().unwrap());

    let refused = wb.set_temporal_egress("native".into()).unwrap_err();
    assert!(message(&refused).contains("native temporal egress"));
    assert_eq!(text(&wb.preservation_status().unwrap()), status);
    // "serial" no longer reaches for the raw engine, which would release
    // the source: the pass still stands.
    wb.set_temporal_egress("serial".into()).unwrap();
    assert!(wb.has_preserving_sink().unwrap());
    assert_eq!(text(&wb.preservation_status().unwrap()), status);
    assert!(wb.to_preserved_xlsx_bytes().is_ok());
    assert!(wb.set_temporal_egress("iso".into()).is_err());

    // A structural change does release it, and the status says why.
    wb.add_sheet("Scratch".into()).unwrap();
    assert!(!wb.has_preserving_sink().unwrap());
    let status = wb.preservation_status().unwrap();
    assert_eq!(field(&status, "state").as_string().unwrap(), "invalidated");
    assert_eq!(
        field(&status, "saveBlockedBy").as_string().unwrap(),
        "sheet \"Scratch\" was added"
    );
    let released = wb.to_preserved_xlsx_bytes().unwrap_err();
    assert_eq!(message(&released), "sheet \"Scratch\" was added");
    // Released, native egress is available as on any workbook.
    wb.set_temporal_egress("native".into()).unwrap();
}

#[wasm_bindgen_test]
fn open_preserving_takes_the_options_of_the_one_shot_and_refuses_what_it_refuses() {
    let source = source();
    let open = |options: serde_json::Value, limit: Option<u32>| {
        Workbook::open_preserving(Uint8Array::from(source.as_slice()), js(options), limit)
    };
    assert!(open(serde_json::json!({}), Some(0)).is_ok());
    assert!(
        open(
            serde_json::json!({"profile": "workbook", "externalLinks": "refuse"}),
            None
        )
        .is_ok()
    );
    let unknown = open(serde_json::json!({"profil": "workbook"}), None)
        .err()
        .unwrap();
    assert!(message(&unknown).contains("unknown recalculation option: profil"));
    assert!(open(serde_json::json!({"profile": "lenient"}), None).is_err());
    let large = open(serde_json::json!({"limits": {"maxInputBytes": 16}}), None)
        .err()
        .unwrap();
    assert!(message(&large).contains("input size limit exceeded"));
    assert!(
        Workbook::open_preserving(
            Uint8Array::from(&b"not a zip"[..]),
            JsValue::UNDEFINED,
            None
        )
        .is_err()
    );
    // null options are no options, as for the one-shot.
    assert!(
        Workbook::open_preserving(Uint8Array::from(source.as_slice()), JsValue::NULL, None).is_ok()
    );
}

#[wasm_bindgen_test]
fn evaluate_all_with_delta_works_on_an_ordinary_workbook() {
    let wb = Workbook::new(None).unwrap();
    for sheet in ["Data", "Other"] {
        wb.add_sheet(sheet.into()).unwrap();
    }
    wb.set_value("Data".into(), 1, 1, 2.0.into()).unwrap();
    for row in 1..=3 {
        wb.set_formula("Data".into(), row, 2, format!("=$A$1*{row}"))
            .unwrap();
    }
    wb.set_formula("Other".into(), 1, 1, "=Data!B3+1".into())
        .unwrap();

    let first = wb.evaluate_all_with_delta(None).unwrap();
    assert_eq!(
        field(&field(&first, "result"), "computedVertices").as_f64(),
        Some(4.0)
    );
    wb.set_value("Data".into(), 1, 1, 5.0.into()).unwrap();
    let second = wb
        .evaluate_all_with_delta(Some(JsValue::UNDEFINED))
        .unwrap();
    assert_eq!(
        text(&field(&second, "changed")),
        r#"[{"endColumn":2,"endRow":3,"sheet":"Data","startColumn":2,"startRow":1},{"endColumn":1,"endRow":1,"sheet":"Other","startColumn":1,"startRow":1}]"#
    );
    assert_eq!(text(&field(&second, "overflowSheets")), "[]");
    // Nothing pending: nothing changed.
    let idle = wb.evaluate_all_with_delta(None).unwrap();
    assert_eq!(text(&field(&idle, "changed")), "[]");

    // Past the cap the changed sheets are named instead.
    wb.set_value("Data".into(), 1, 1, 6.0.into()).unwrap();
    let capped = wb
        .evaluate_all_with_delta(Some(js(serde_json::json!({"maxDeltaRecords": 1}))))
        .unwrap();
    assert_eq!(text(&field(&capped, "changed")), "[]");
    assert_eq!(
        text(&field(&capped, "overflowSheets")),
        r#"["Data","Other"]"#
    );
    assert_eq!(
        wb.sheet("Other".into())
            .unwrap()
            .get_value(1, 1)
            .unwrap()
            .as_f64(),
        Some(19.0)
    );

    for bad in [
        serde_json::json!({"maxDeltaRecords": -1}),
        serde_json::json!({"maxDeltaRecords": 1.5}),
        serde_json::json!({"maxDeltaRecords": "8"}),
        serde_json::json!({"max": 8}),
        serde_json::json!([8]),
    ] {
        let error = wb
            .evaluate_all_with_delta(Some(js(bad.clone())))
            .unwrap_err();
        assert_eq!(
            field(&error, "code").as_string().unwrap(),
            "INVALID_OPTIONS",
            "{bad}"
        );
    }
    // A stepwise job owns evaluation until it ends.
    wb.set_value("Data".into(), 1, 1, 7.0.into()).unwrap();
    let job = wb.begin_recalc(None).unwrap();
    let busy = wb.evaluate_all_with_delta(None).unwrap_err();
    assert_eq!(
        field(&busy, "code").as_string().unwrap(),
        "RECALC_JOB_ACTIVE"
    );
    job.cancel().unwrap();
    assert!(wb.evaluate_all_with_delta(None).is_ok());
}
