//! Regression tests verifying `-0.0` canonicalization across XLSX load,
//! export (`to_xlsx_bytes`), and source-preserving recalculation (`recalculate_xlsx_bytes`).

#![cfg(feature = "xlsx-recalc")]

use std::io::{Cursor, Read};

use formualizer_common::LiteralValue;
use formualizer_workbook::{
    LoadStrategy, NativeXlsxAdapter, SpreadsheetReader, Workbook, WorkbookConfig,
    XlsxRecalculateOptions, recalculate_xlsx_bytes,
};

fn extract_sheet1_xml(xlsx_bytes: &[u8]) -> String {
    let mut archive = zip::ZipArchive::new(Cursor::new(xlsx_bytes)).expect("valid xlsx zip");
    let mut xml = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .expect("sheet1.xml present")
        .read_to_string(&mut xml)
        .expect("utf8 sheet1.xml");
    xml
}

#[test]
fn xlsx_export_and_recalc_never_emit_negative_zero_v_tag() {
    let mut wb = Workbook::new();
    wb.add_sheet("Sheet1").unwrap();
    wb.set_value("Sheet1", 1, 1, LiteralValue::Number(-0.0))
        .unwrap();
    wb.set_value("Sheet1", 2, 1, LiteralValue::Number(0.0))
        .unwrap();
    wb.set_formula("Sheet1", 1, 2, "=-0").unwrap();
    wb.set_formula("Sheet1", 2, 2, "=-1*0").unwrap();
    wb.set_formula("Sheet1", 3, 2, "=COUNTIF(A1:A2,0)").unwrap();
    wb.evaluate_all().unwrap();

    assert_eq!(
        wb.get_value("Sheet1", 3, 2),
        Some(LiteralValue::Number(2.0))
    );

    let exported = wb.to_xlsx_bytes().expect("to_xlsx_bytes");
    let exported_xml = extract_sheet1_xml(&exported);
    assert!(
        !exported_xml.contains("<v>-0</v>"),
        "to_xlsx_bytes must never write <v>-0</v>: {exported_xml}"
    );

    // Inject raw `<v>-0</v>` into value cell A1, and clear B1/B2's cached `<v>`
    // so load canonicalizes A1 to +0.0 and source-preserving recalculation writes
    // `<v>0</v>` (never `<v>-0</v>`) for `=-0` and `=-1*0`.
    let mut raw_neg_zero_xml =
        exported_xml.replace(r#"<c r="A1"><v>0</v></c>"#, r#"<c r="A1"><v>-0</v></c>"#);
    raw_neg_zero_xml = raw_neg_zero_xml
        .replace("<f>-0</f><v>0</v>", "<f>-0</f><v>1</v>")
        .replace("<f>-1 * 0</f><v>0</v>", "<f>-1 * 0</f>");
    assert!(raw_neg_zero_xml.contains("<v>-0</v>"));
    assert!(raw_neg_zero_xml.contains("<f>-0</f><v>1</v>"));
    assert!(raw_neg_zero_xml.contains("<f>-1 * 0</f></c>"));

    // Repackage archive with the injected `<v>-0</v>`.
    let mut orig = zip::ZipArchive::new(Cursor::new(&exported)).unwrap();
    let mut patched_buf = Cursor::new(Vec::new());
    {
        let mut writer = zip::ZipWriter::new(&mut patched_buf);
        for i in 0..orig.len() {
            let mut file = orig.by_index(i).unwrap();
            let name = file.name().expect("zip entry name").into_owned();
            let options = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Deflated);
            writer.start_file(&name, options).unwrap();
            if name == "xl/worksheets/sheet1.xml" {
                std::io::Write::write_all(&mut writer, raw_neg_zero_xml.as_bytes()).unwrap();
            } else {
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes).unwrap();
                std::io::Write::write_all(&mut writer, &bytes).unwrap();
            }
        }
        writer.finish().unwrap();
    }
    let patched_bytes = patched_buf.into_inner();

    // 1. In-memory loader canonicalizes raw `<v>-0</v>` to `+0.0`.
    let adapter = NativeXlsxAdapter::open_bytes(patched_bytes.clone()).expect("open patched xlsx");
    let mut loaded = Workbook::from_reader(
        adapter,
        LoadStrategy::EagerAll,
        WorkbookConfig::interactive(),
    )
    .expect("load patched xlsx");
    let a1 = loaded.get_value("Sheet1", 1, 1);
    match a1 {
        Some(LiteralValue::Number(n)) => assert_eq!(n.to_bits(), 0.0_f64.to_bits()),
        other => panic!("expected +0.0 for A1, got {other:?}"),
    }
    loaded.evaluate_all().unwrap();
    assert_eq!(
        loaded.get_value("Sheet1", 3, 2),
        Some(LiteralValue::Number(2.0))
    );

    // 2. Source-preserving recalculation rewrites formula `<v>-0</v>` to `<v>0</v>`.
    let recalc =
        recalculate_xlsx_bytes(&patched_bytes, XlsxRecalculateOptions::default()).expect("recalc");
    let recalc_xml = extract_sheet1_xml(&recalc.bytes);
    assert!(
        !recalc_xml.contains("<f>-0</f><v>-0</v>"),
        "recalculate_xlsx_bytes must rewrite formula <v>-0</v> to <v>0</v>: {recalc_xml}"
    );
    assert!(
        recalc_xml.contains("<f>-0</f><v>0</v>"),
        "expected <f>-0</f><v>0</v> in recalc XML: {recalc_xml}"
    );
    assert!(
        recalc_xml.contains("<f>-1 * 0</f><v>0</v>"),
        "expected <f>-1 * 0</f><v>0</v> in recalc XML: {recalc_xml}"
    );
}
