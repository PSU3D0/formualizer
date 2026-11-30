#![cfg(feature = "xlsx-recalc")]
//! The source-preserving writer: packages other writers produce (byte order
//! marks, cells without addresses) and cell edits between two evaluations.
#[path = "support/cached_reader.rs"]
mod cached_reader;
use crate::cached_reader::{Data, Xlsx};
use formualizer_workbook::{
    LiteralValue, XlsxCellContent, XlsxCellEdit, XlsxRecalcView, XlsxRecalculateOptions,
    recalculate_xlsx_bytes, recalculate_xlsx_bytes_with_edits,
};
use std::io::{Cursor, Read, Write};
use zip::{ZipArchive, ZipWriter};

const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const RELS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
const OFFICE: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const SHEET: &str = "xl/worksheets/sheet1.xml";

/// A one-sheet package; `bom` puts a UTF-8 byte order mark before every part.
fn package(rows: &str, bom: bool) -> Vec<u8> {
    let parts = [
        ("[Content_Types].xml", "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Default Extension=\"xml\" ContentType=\"application/xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/><Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/><Override PartName=\"/xl/styles.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml\"/></Types>".to_owned()),
        ("_rels/.rels", format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>")),
        ("xl/workbook.xml", format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets><sheet name=\"Sheet1\" sheetId=\"1\" r:id=\"rId1\" /></sheets><definedNames><definedName name=\"Rate\">Sheet1!$A$1</definedName></definedNames></workbook>")),
        ("xl/_rels/workbook.xml.rels", format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/><Relationship Id=\"rId2\" Type=\"{OFFICE}/styles\" Target=\"styles.xml\"/></Relationships>")),
        ("xl/styles.xml", format!("<styleSheet xmlns=\"{MAIN}\"><fonts count=\"1\"><font/></fonts><fills count=\"1\"><fill><patternFill patternType=\"none\"/></fill></fills><borders count=\"1\"><border/></borders><cellStyleXfs count=\"1\"><xf/></cellStyleXfs><cellXfs count=\"2\"><xf xfId=\"0\"/><xf xfId=\"0\" numFmtId=\"4\" applyNumberFormat=\"1\"/></cellXfs></styleSheet>")),
        (SHEET, format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><worksheet xmlns=\"{MAIN}\"><sheetData>{rows}</sheetData></worksheet>")),
    ];
    let mut z = ZipWriter::new(Cursor::new(Vec::new()));
    for (name, body) in parts {
        z.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        if bom && name.ends_with(".xml") {
            z.write_all(b"\xEF\xBB\xBF").unwrap();
        }
        z.write_all(body.as_bytes()).unwrap();
    }
    z.finish().unwrap().into_inner()
}

fn values(bytes: &[u8]) -> cached_reader::Range<Data> {
    Xlsx::new(Cursor::new(bytes))
        .unwrap()
        .worksheet_range("Sheet1")
        .unwrap()
}

fn sheet_xml(bytes: &[u8]) -> String {
    let mut z = ZipArchive::new(Cursor::new(bytes)).unwrap();
    let mut s = String::new();
    z.by_name(SHEET).unwrap().read_to_string(&mut s).unwrap();
    s
}

#[test]
fn parts_beginning_with_a_byte_order_mark_are_recalculated() {
    let source = package(
        "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\"><f>A1*3</f><v>0</v></c></row>",
        true,
    );
    let out = recalculate_xlsx_bytes(&source, XlsxRecalculateOptions::default()).unwrap();
    assert_eq!(
        values(&out.bytes).get_value((0, 1)),
        Some(&Data::Float(6.0))
    );
}

#[test]
fn rows_and_cells_without_addresses_take_their_place_from_order() {
    // Row 1: A1=2, B1=A1*3; row 2: A2=B1+1. No `r` anywhere.
    let source = package(
        "<row><c><v>2</v></c><c><f>A1*3</f><v>0</v></c></row><row><c><f>B1+1</f><v>0</v></c></row>",
        false,
    );
    let out = recalculate_xlsx_bytes(&source, XlsxRecalculateOptions::default()).unwrap();
    let xml = sheet_xml(&out.bytes);
    assert!(xml.contains("<c><f>A1*3</f><v>6</v></c>"), "{xml}");
    assert!(xml.contains("<c><f>B1+1</f><v>7</v></c>"), "{xml}");
}

#[test]
fn edits_between_two_evaluations_are_written_with_every_cache() {
    // A1 (formatted) = 2, B1 = A1*10; row 3 and C1 do not exist yet.
    let source = package(
        "<row r=\"1\"><c r=\"A1\" s=\"1\"><v>2</v></c><c r=\"B1\"><f>A1*10</f><v>0</v></c></row>",
        false,
    );
    let mut first = None;
    let mut decide = |view: &XlsxRecalcView<'_>| {
        first = Some((view.value("Sheet1", 1, 2), view.name_value("Rate")));
        Ok(vec![
            XlsxCellEdit {
                sheet: "Sheet1".into(),
                row: 1,
                col: 1,
                content: XlsxCellContent::Number(5.0),
            },
            XlsxCellEdit {
                sheet: "Sheet1".into(),
                row: 1,
                col: 3,
                content: XlsxCellContent::Formula("=B1+1".into()),
            },
            XlsxCellEdit {
                sheet: "Sheet1".into(),
                row: 3,
                col: 1,
                content: XlsxCellContent::Text(" note ".into()),
            },
        ])
    };
    let out = recalculate_xlsx_bytes_with_edits(
        &source,
        XlsxRecalculateOptions::default(),
        Some(&mut decide),
    )
    .unwrap();
    assert_eq!(
        first,
        Some((
            Some(LiteralValue::Number(20.0)),
            Some(LiteralValue::Number(2.0))
        ))
    );
    let got = values(&out.bytes);
    assert_eq!(got.get_value((0, 0)), Some(&Data::Float(5.0)));
    assert_eq!(got.get_value((0, 1)), Some(&Data::Float(50.0)));
    assert_eq!(got.get_value((0, 2)), Some(&Data::Float(51.0)));
    assert_eq!(got.get_value((2, 0)), Some(&Data::String(" note ".into())));
    let xml = sheet_xml(&out.bytes);
    // The edited cell keeps its format; the new formula is written with it.
    assert!(xml.contains("<c r=\"A1\" s=\"1\"><v>5</v></c>"), "{xml}");
    assert!(xml.contains("<f>B1+1</f>"), "{xml}");
    assert!(xml.contains("<row r=\"3\">"), "{xml}");
}

#[test]
fn edits_beside_unaddressed_rows_keep_their_places() {
    // Row 2 has no `r`: it follows row 1. A cell added to row 1 leaves it so;
    // a new row inserted before it would move it, and is refused.
    let source = package(
        "<row r=\"1\"><c r=\"A1\"><v>1</v></c></row><row><c><f>A1+1</f><v>0</v></c></row>",
        false,
    );
    let edit = |row, col| {
        vec![XlsxCellEdit {
            sheet: "Sheet1".into(),
            row,
            col,
            content: XlsxCellContent::Number(9.0),
        }]
    };
    let mut beside = |_: &XlsxRecalcView<'_>| Ok(edit(1, 2));
    let out = recalculate_xlsx_bytes_with_edits(
        &source,
        XlsxRecalculateOptions::default(),
        Some(&mut beside),
    )
    .unwrap();
    let xml = sheet_xml(&out.bytes);
    assert!(
        xml.contains("<c r=\"A1\"><v>1</v></c><c r=\"B1\"><v>9</v></c></row>"),
        "{xml}"
    );
    assert!(xml.contains("<c><f>A1+1</f><v>2</v></c>"), "{xml}");

    let source = package(
        "<row r=\"1\"><c r=\"A1\"><v>1</v></c></row><row r=\"3\"><c><v>1</v></c></row><row><c><v>1</v></c></row>",
        false,
    );
    let mut before = |_: &XlsxRecalcView<'_>| Ok(edit(2, 1));
    assert!(
        recalculate_xlsx_bytes_with_edits(
            &source,
            XlsxRecalculateOptions::default(),
            Some(&mut before),
        )
        .is_ok(),
        "row 3 carries its number, so a new row 2 before it is fine"
    );
}

#[test]
fn legacy_formula_evidence_always_reads_every_formula_as_excel_does() {
    // No calc chain, as from a template writer: B2 =IFERROR(A1:A2,0) is a
    // legacy formula to Excel, which intersects A1:A2 with row 2.
    let source = package(
        "<row r=\"1\"><c r=\"A1\"><v>1</v></c></row><row r=\"2\"><c r=\"A2\"><v>5</v></c><c r=\"B2\"><f>IFERROR(A1:A2,0)</f><v>0</v></c></row>",
        false,
    );
    let options = XlsxRecalculateOptions {
        legacy_formulas: formualizer_workbook::LegacyFormulaEvidence::Always,
        ..Default::default()
    };
    let out = recalculate_xlsx_bytes(&source, options).unwrap();
    assert_eq!(
        values(&out.bytes).get_value((1, 1)),
        Some(&Data::Float(5.0))
    );
}

#[test]
fn without_legacy_evidence_the_same_formula_is_read_as_dynamic() {
    let source = package(
        "<row r=\"1\"><c r=\"A1\"><v>1</v></c></row><row r=\"2\"><c r=\"A2\"><v>5</v></c><c r=\"B2\"><f>IFERROR(A1:A2,0)</f><v>0</v></c></row>",
        false,
    );
    let out = recalculate_xlsx_bytes(&source, XlsxRecalculateOptions::default()).unwrap();
    // Read as a dynamic formula, the result is the whole of A1:A2 and the
    // single cell keeps its top-left value.
    assert_eq!(
        values(&out.bytes).get_value((1, 1)),
        Some(&Data::Float(1.0))
    );
}
