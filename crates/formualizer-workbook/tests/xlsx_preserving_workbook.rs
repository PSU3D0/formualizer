//! `Workbook::open_preserving`: a workbook that edits and recalculates an
//! XLSX package and saves it back with everything it did not touch intact.
#![cfg(feature = "xlsx-recalc")]
mod support {
    pub mod source_xlsx;
}
use formualizer_common::LiteralValue;
use formualizer_workbook::{
    IoError, PreservationState, Workbook, XlsxCellContent, XlsxCellEdit, XlsxRecalculateOptions,
    recalculate_xlsx_bytes,
};
use support::source_xlsx::*;

fn open(bytes: &[u8]) -> Workbook {
    Workbook::open_preserving(bytes.to_vec(), XlsxRecalculateOptions::default())
        .expect("opened preserving")
}
/// A one-sheet package without dynamic-array metadata.
fn rows(dimension: &str, rows: &str) -> Vec<u8> {
    pack(&without_metadata(package(dimension, rows, "")))
}
fn n(v: f64) -> LiteralValue {
    LiteralValue::Number(v)
}
fn t(v: &str) -> LiteralValue {
    LiteralValue::Text(v.into())
}
#[track_caller]
fn refused<T>(result: Result<T, IoError>, needle: &str) {
    match result {
        Ok(_) => panic!("accepted; expected a refusal containing {needle:?}"),
        Err(IoError::Unsupported { feature, context }) => assert!(
            feature.contains(needle) || context.contains(needle),
            "expected {needle:?}, got {feature:?} / {context:?}"
        ),
        Err(other) => panic!("expected Unsupported({needle:?}), got {other:?}"),
    }
}
#[track_caller]
fn blocked<T>(result: Result<T, IoError>, needle: &str) {
    match result {
        Ok(_) => panic!("accepted; expected a state error containing {needle:?}"),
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
fn save(wb: &Workbook) -> Vec<u8> {
    let first = wb.to_preserved_xlsx_bytes().expect("saved");
    // Materialization is pure: the same state gives the same bytes.
    let again = wb.to_preserved_xlsx_bytes().expect("saved again");
    assert!(first.bytes == again.bytes, "materializing twice differs");
    first.bytes
}
/// Every edited cell holds in the engine what the overlay says it holds.
#[track_caller]
fn assert_overlay_is_engine(wb: &Workbook) {
    for edit in wb.preserving_edits() {
        let value = wb
            .get_value(&edit.sheet, edit.row, edit.col)
            .unwrap_or(LiteralValue::Empty);
        let expected = match &edit.content {
            XlsxCellContent::Number(v) => n(*v),
            XlsxCellContent::Text(v) => t(v),
            XlsxCellContent::Boolean(v) => LiteralValue::Boolean(*v),
            XlsxCellContent::Clear => LiteralValue::Empty,
            other => panic!("unexpected overlay content {other:?}"),
        };
        assert_eq!(value, expected, "{}!R{}C{}", edit.sheet, edit.row, edit.col);
    }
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
fn cell_edit(sheet: &str, row: u32, col: u32, content: XlsxCellContent) -> XlsxCellEdit {
    XlsxCellEdit {
        sheet: sheet.into(),
        row,
        col,
        content,
    }
}

const BASIC: &str = concat!(
    "<row r=\"1\" spans=\"1:2\"><c r=\"A1\" s=\"1\"><v>2</v></c><c r=\"B1\"><f>A1*10</f><v>0</v></c></row>",
    "<row r=\"2\" spans=\"1:2\"><c r=\"A2\" t=\"s\"><v>0</v></c><c r=\"B2\"><f>B1+1</f><v>0</v></c></row>",
);

#[test]
fn edit_evaluate_and_save_as_many_times_as_needed() {
    let source = rows("A1:B2", BASIC);
    let mut wb = open(&source);
    assert!(wb.has_preserving_sink());
    assert_eq!(wb.preservation_status().state, PreservationState::Ingested);
    blocked(wb.to_preserved_xlsx_bytes(), "call evaluate_all()");

    // Pass 1 computes everything.
    let first = wb.evaluate_all().unwrap();
    assert_eq!(first.computed_vertices, 2);
    assert_eq!(wb.get_value("Sheet1", 1, 2), Some(n(20.0)));
    let status = wb.preservation_status();
    assert_eq!(
        (status.state, status.pass, status.edits),
        (PreservationState::Clean, 1, 0)
    );
    assert_eq!(status.save_blocked_by, None);
    // No edit: exactly what the one-shot writes.
    let one_shot = recalculate_xlsx_bytes(&source, Default::default()).unwrap();
    assert!(save(&wb) == one_shot.bytes);

    // A decision from computed values: overwrite a styled input, add a cell
    // to an existing row and a row that does not exist yet.
    wb.set_value("Sheet1", 1, 1, n(5.0)).unwrap();
    wb.set_value("Sheet1", 1, 3, LiteralValue::Boolean(true))
        .unwrap();
    wb.set_value("Sheet1", 4, 2, t(" note ")).unwrap();
    assert_eq!(wb.preservation_status().state, PreservationState::Dirty);
    blocked(wb.to_preserved_xlsx_bytes(), "call evaluate_all()");
    assert_overlay_is_engine(&wb);

    // Pass 2 is incremental.
    let second = wb.evaluate_all().unwrap();
    assert_eq!(second.computed_vertices, 2, "B1 and B2 read the edited A1");
    assert_eq!(wb.get_value("Sheet1", 2, 2), Some(n(51.0)));
    let out = save(&wb);
    let xml = sheet_xml(&out);
    // The edited cell keeps its format; the caches are current.
    assert!(xml.contains("<c r=\"A1\" s=\"1\"><v>5</v></c>"), "{xml}");
    assert!(
        xml.contains("<c r=\"B1\"><f>A1*10</f><v>50</v></c><c r=\"C1\" t=\"b\"><v>1</v></c></row>"),
        "{xml}"
    );
    assert!(
        xml.contains("<c r=\"B2\"><f>B1+1</f><v>51</v></c>"),
        "{xml}"
    );
    assert!(
        xml.contains("<row r=\"4\"><c r=\"B4\" t=\"inlineStr\"><is><t xml:space=\"preserve\"> note </t></is></c></row></sheetData>"),
        "{xml}"
    );
    // The dimension and the row's spans cover the new cells.
    assert!(xml.contains("<dimension ref=\"A1:C4\"/>"), "{xml}");
    assert!(xml.contains("<row r=\"1\" spans=\"1:3\">"), "{xml}");
    assert_other_parts_unchanged(&source, &out, &[SHEET]);

    // A third pass, after the second pass's values changed the decision.
    wb.set_value("Sheet1", 1, 1, n(7.0)).unwrap();
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    assert!(sheet_xml(&out).contains("<c r=\"A1\" s=\"1\"><v>7</v></c>"));
    assert_eq!(wb.preservation_status().pass, 3);
    // The saved file reads back to the workbook's values.
    let mut reopened = open(&out);
    reopened.evaluate_all().unwrap();
    for (row, col) in [(1, 1), (1, 2), (1, 3), (2, 2), (4, 2)] {
        assert_eq!(
            reopened.get_value("Sheet1", row, col),
            wb.get_value("Sheet1", row, col),
            "R{row}C{col}"
        );
    }
}

/// Open, run the first pass, apply `edits` (each must be accepted), run the
/// next pass and save.
fn edited(source: &[u8], edits: &[(u32, u32, LiteralValue)]) -> (Workbook, Vec<u8>) {
    let mut wb = open(source);
    wb.evaluate_all().unwrap();
    for (row, col, value) in edits {
        wb.set_value("Sheet1", *row, *col, value.clone())
            .unwrap_or_else(|e| panic!("R{row}C{col}: {e:?}"));
    }
    assert_overlay_is_engine(&wb);
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    (wb, out)
}
/// The worksheet with `sheet_data` as its `sheetData` element, no dimension.
fn sheet_with(prefix: &str, sheet_data: &str) -> Vec<u8> {
    let xmlns = if prefix.is_empty() {
        format!("xmlns=\"{MAIN}\"")
    } else {
        format!("xmlns:{}=\"{MAIN}\"", prefix.trim_end_matches(':'))
    };
    let mut parts = without_metadata(package("A1", "", ""));
    parts.insert(
        SHEET.into(),
        format!("<{prefix}worksheet {xmlns}>{sheet_data}</{prefix}worksheet>"),
    );
    parts.remove("xl/worksheets/_rels/sheet1.xml.rels");
    pack(&parts)
}

#[test]
fn missing_cells_and_rows_are_inserted_in_order() {
    // E2/E3: before the first, between and after the last cell of a row, and
    // rows before the first, between and after the last row.
    let source = rows(
        "B2:D4",
        concat!(
            "<row r=\"2\" spans=\"2:4\"><c r=\"B2\"><v>1</v></c><c r=\"D2\"><v>2</v></c></row>",
            "<row r=\"4\" spans=\"2:4\"><c r=\"C4\"><f>B2+D2</f><v>0</v></c></row>",
        ),
    );
    let (_, out) = edited(
        &source,
        &[
            (2, 5, n(5.0)),
            (2, 3, n(3.0)),
            (2, 1, n(1.5)),
            (5, 1, n(9.0)),
            (3, 2, n(7.0)),
            (1, 4, n(8.0)),
            (1, 1, n(6.0)),
        ],
    );
    let xml = sheet_xml(&out);
    assert!(
        xml.contains(concat!(
            "<sheetData>",
            "<row r=\"1\"><c r=\"A1\"><v>6</v></c><c r=\"D1\"><v>8</v></c></row>",
            "<row r=\"2\" spans=\"1:5\"><c r=\"A2\"><v>1.5</v></c><c r=\"B2\"><v>1</v></c><c r=\"C2\"><v>3</v></c><c r=\"D2\"><v>2</v></c><c r=\"E2\"><v>5</v></c></row>",
            "<row r=\"3\"><c r=\"B3\"><v>7</v></c></row>",
            "<row r=\"4\" spans=\"2:4\"><c r=\"C4\"><f>B2+D2</f><v>3</v></c></row>",
            "<row r=\"5\"><c r=\"A5\"><v>9</v></c></row>",
            "</sheetData>"
        )),
        "{xml}"
    );
    assert!(xml.contains("<dimension ref=\"A1:E5\"/>"), "{xml}");
    assert_other_parts_unchanged(&source, &out, &[SHEET]);
}

#[test]
fn rows_are_added_to_an_empty_sheet_in_its_own_prefix() {
    // R13: the prefix of a new row is the sheetData element's, whether or
    // not any row exists to copy it from.
    for (prefix, data, expected) in [
        (
            "",
            "<sheetData/>",
            "<sheetData><row r=\"3\"><c r=\"B3\"><v>4</v></c></row></sheetData>",
        ),
        (
            "",
            "<sheetData></sheetData>",
            "<sheetData><row r=\"3\"><c r=\"B3\"><v>4</v></c></row></sheetData>",
        ),
        (
            "x:",
            "<x:sheetData/>",
            "<x:sheetData><x:row r=\"3\"><x:c r=\"B3\"><x:v>4</x:v></x:c></x:row></x:sheetData>",
        ),
        (
            "x:",
            "<x:sheetData></x:sheetData>",
            "<x:sheetData><x:row r=\"3\"><x:c r=\"B3\"><x:v>4</x:v></x:c></x:row></x:sheetData>",
        ),
    ] {
        let source = sheet_with(prefix, data);
        let (_, out) = edited(&source, &[(3, 2, n(4.0))]);
        let xml = sheet_xml(&out);
        assert!(xml.contains(expected), "{data}: {xml}");
        let mut reopened = open(&out);
        reopened.evaluate_all().unwrap();
        assert_eq!(reopened.get_value("Sheet1", 3, 2), Some(n(4.0)), "{data}");
    }
    // A prefixed sheet with rows: text and booleans take the row's prefix.
    let source = sheet_with(
        "x:",
        "<x:sheetData><x:row r=\"1\"><x:c r=\"A1\" t=\"b\"><x:v>1</x:v></x:c></x:row></x:sheetData>",
    );
    let (_, out) = edited(
        &source,
        &[(1, 1, t("a")), (1, 2, LiteralValue::Boolean(false))],
    );
    let xml = sheet_xml(&out);
    assert!(
        xml.contains("<x:row r=\"1\"><x:c r=\"A1\" t=\"inlineStr\"><x:is><x:t>a</x:t></x:is></x:c><x:c r=\"B1\" t=\"b\"><x:v>0</x:v></x:c></x:row>"),
        "{xml}"
    );
}

#[test]
fn a_literal_cell_of_any_type_is_rewritten_whole() {
    // The start tag keeps its address and style (and anything else it has);
    // the attributes and children of the old content go.
    let source = rows(
        "A1:H1",
        concat!(
            "<row r=\"1\">",
            "<c r=\"A1\" s=\"1\" t=\"s\"><v>0</v></c>",
            "<c r=\"B1\" t=\"b\" s=\"1\"><v>1</v></c>",
            "<c r=\"C1\" t=\"inlineStr\"><is><r><t>ri</t></r><r><t>ch</t></r></is></c>",
            "<c r=\"D1\" s=\"1\" t=\"e\"><v>#N/A</v></c>",
            "<c r=\"E1\" s=\"1\"/>",
            "<c r=\"F1\" t=\"str\" ph=\"1\"><v>phonetic</v></c>",
            "<c s=\"1\" t=\"n\"><v>7</v></c>",
            "<c r='H1' s='1' t='s' ><v>1</v></c>",
            "</row>",
        ),
    );
    let (wb, out) = edited(
        &source,
        &[
            (1, 1, n(1.5)),
            (1, 2, t("b")),
            (1, 3, LiteralValue::Boolean(true)),
            (1, 4, n(4.0)),
            (1, 5, t("e")),
            (1, 6, LiteralValue::Empty),
            (1, 7, n(8.0)),
            (1, 8, LiteralValue::Empty),
        ],
    );
    assert_eq!(wb.preservation_status().edits, 8);
    let xml = sheet_xml(&out);
    assert!(
        xml.contains(concat!(
            "<row r=\"1\">",
            "<c r=\"A1\" s=\"1\"><v>1.5</v></c>",
            "<c r=\"B1\" s=\"1\" t=\"inlineStr\"><is><t>b</t></is></c>",
            "<c r=\"C1\" t=\"b\"><v>1</v></c>",
            "<c r=\"D1\" s=\"1\"><v>4</v></c>",
            "<c r=\"E1\" s=\"1\" t=\"inlineStr\"><is><t>e</t></is></c>",
            "<c r=\"F1\"/>",
            // A cell without an address stays without one.
            "<c s=\"1\"><v>8</v></c>",
            "<c r='H1' s='1' />",
            "</row>",
        )),
        "{xml}"
    );
    // The shared-string table is not touched: a displaced entry stays.
    assert_other_parts_unchanged(&source, &out, &[SHEET]);
}

#[test]
fn an_edit_equal_to_the_source_is_not_an_edit() {
    let source = rows(
        "A1:D2",
        concat!(
            "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\" t=\"s\"><v>1</v></c><c r=\"C1\" t=\"b\"><v>1</v></c><c r=\"D1\" s=\"1\"/></row>",
            "<row r=\"2\"><c r=\"A2\"><f>A1*2</f><v>0</v></c></row>",
        ),
    );
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    // The values the source already has, a clear of a cell that holds
    // nothing and a clear of a cell the source does not have.
    wb.set_value("Sheet1", 1, 1, n(2.0)).unwrap();
    wb.set_value("Sheet1", 1, 2, t("tail")).unwrap();
    wb.set_value("Sheet1", 1, 3, LiteralValue::Boolean(true))
        .unwrap();
    wb.set_value("Sheet1", 1, 4, LiteralValue::Empty).unwrap();
    wb.set_value("Sheet1", 9, 9, LiteralValue::Empty).unwrap();
    let status = wb.preservation_status();
    assert_eq!((status.state, status.edits), (PreservationState::Clean, 0));
    assert!(wb.preserving_edits().is_empty());
    // Same value, another type: an edit.
    wb.set_value("Sheet1", 1, 1, t("2")).unwrap();
    assert_eq!(wb.preservation_status().edits, 1);
    // Back to the source value: the entry goes and the file is the source's.
    wb.set_value("Sheet1", 1, 1, n(2.0)).unwrap();
    assert!(wb.preserving_edits().is_empty());
    wb.evaluate_all().unwrap();
    let one_shot = recalculate_xlsx_bytes(&source, Default::default()).unwrap();
    assert!(save(&wb) == one_shot.bytes);
    // A value equal to a formula's result is still an edit of a formula.
    wb.set_value("Sheet1", 2, 1, n(4.0)).unwrap();
    assert_eq!(wb.preservation_status().edits, 1);
    assert_eq!(wb.get_formula("Sheet1", 2, 1), None);
}

#[test]
fn a_formula_can_become_a_literal_but_a_shared_formula_keeps_its_first_cell() {
    // E8: a shared follower is editable, the cell that holds the definition
    // is not.
    let source = rows(
        "A1:B4",
        concat!(
            "<row r=\"1\"><c r=\"A1\"><v>1</v></c><c r=\"B1\"><f>A1*2</f><v>0</v></c></row>",
            "<row r=\"2\"><c r=\"A2\"><v>2</v></c><c r=\"B2\"><f t=\"shared\" ref=\"B2:B4\" si=\"0\">A2+$A$1</f><v>0</v></c></row>",
            "<row r=\"3\"><c r=\"A3\"><v>3</v></c><c r=\"B3\"><f t=\"shared\" si=\"0\"/><v>0</v></c></row>",
            "<row r=\"4\"><c r=\"A4\"><v>4</v></c><c r=\"B4\"><f t=\"shared\" si=\"0\"/><v>0</v></c></row>",
        ),
    );
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    // The formula text of the file, not the text the engine evaluates.
    assert_eq!(wb.get_formula("Sheet1", 1, 2).as_deref(), Some("=A1*2"));
    assert_eq!(wb.get_formula("Sheet1", 2, 2).as_deref(), Some("=A2+$A$1"));
    // A later cell of a shared formula has no text of its own: the first
    // cell's, moved to it (in canonical spelling).
    assert_eq!(
        wb.get_formula("Sheet1", 4, 2).as_deref(),
        Some("=A4 + $A$1")
    );
    assert_eq!(wb.get_formula("Sheet1", 1, 1), None);
    refused(
        wb.set_value("Sheet1", 2, 2, n(9.0)),
        "shared formula's first cell",
    );
    assert_eq!(wb.preservation_status().state, PreservationState::Clean);
    wb.set_value("Sheet1", 1, 2, n(100.0)).unwrap();
    wb.set_value("Sheet1", 3, 2, t("plug")).unwrap();
    assert_eq!(wb.get_formula("Sheet1", 1, 2), None);
    assert_eq!(wb.get_formula("Sheet1", 3, 2), None);
    wb.evaluate_all().unwrap();
    let result = wb.to_preserved_xlsx_bytes().unwrap();
    // The two overwritten formulas are no longer formulas of the file.
    assert_eq!(result.formula_cells, 2);
    assert_eq!(result.summary.evaluated, 2);
    let xml = sheet_xml(&result.bytes);
    assert!(xml.contains("<c r=\"B1\"><v>100</v></c>"), "{xml}");
    assert!(
        xml.contains("<c r=\"B2\"><f t=\"shared\" ref=\"B2:B4\" si=\"0\">A2+$A$1</f><v>3</v></c>"),
        "{xml}"
    );
    assert!(
        xml.contains("<c r=\"B3\" t=\"inlineStr\"><is><t>plug</t></is></c>"),
        "{xml}"
    );
    assert!(
        xml.contains("<c r=\"B4\"><f t=\"shared\" si=\"0\"/><v>5</v></c>"),
        "{xml}"
    );
    // Reverting gives the formula back, in the engine and in the file.
    assert!(wb.revert_preserving_cell("Sheet1", 3, 2).unwrap());
    assert!(!wb.revert_preserving_cell("Sheet1", 3, 2).unwrap());
    assert_eq!(
        wb.get_formula("Sheet1", 3, 2).as_deref(),
        Some("=A3 + $A$1")
    );
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 3, 2), Some(n(4.0)));
    assert!(sheet_xml(&save(&wb)).contains("<c r=\"B3\"><f t=\"shared\" si=\"0\"/><v>4</v></c>"));
}

#[test]
fn array_formula_cells_are_not_editable() {
    // The producer fixture: C2 spills over C2:C4 (prior footprint), C10 is a
    // one-cell array formula.
    let source = pack(&producer());
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    refused(wb.set_value("Sheet1", 2, 3, n(1.0)), "array formula's cell");
    refused(
        wb.set_value("Sheet1", 3, 3, n(1.0)),
        "inside an array formula's cells",
    );
    refused(
        wb.set_value("Sheet1", 4, 3, LiteralValue::Empty),
        "inside an array formula's cells",
    );
    refused(
        wb.set_value("Sheet1", 10, 3, n(1.0)),
        "array formula's cell",
    );
    let status = wb.preservation_status();
    assert_eq!((status.state, status.edits), (PreservationState::Clean, 0));
    // Beside the footprint the sheet is editable, and the spill still grows.
    wb.set_value("Sheet1", 1, 2, n(4.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 9, 3), Some(n(10.0)));
    let xml = sheet_xml(&save(&wb));
    assert!(xml.contains("<c r=\"B1\"><v>4</v></c>"), "{xml}");
    assert!(xml.contains("ref=\"C2:C5\""), "{xml}");
}

#[test]
fn a_data_table_keeps_its_definition_and_follows_its_input() {
    // E10/R3: the input cell is an ordinary cell; the table's formula cell
    // and its interior are the table's.
    let source = pack(&without_metadata(package(
        "A1:D3",
        concat!(
            "<row r=\"1\"><c r=\"A1\"><v>1</v></c></row>",
            "<row r=\"2\"><c r=\"C2\"><f>2*A1</f><v>99</v></c></row>",
            "<row r=\"3\"><c r=\"B3\"><v>3</v></c><c r=\"C3\"><f t=\"dataTable\" ref=\"C3\" r1=\"A1\"/><v>99</v></c><c r=\"D3\"><f>C3</f><v>99</v></c></row>",
        ),
        "",
    )));
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 3, 4), Some(n(6.0)));
    refused(wb.set_value("Sheet1", 3, 3, n(1.0)), "data table");
    wb.set_value("Sheet1", 3, 2, n(5.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 3, 4), Some(n(10.0)));
    let xml = sheet_xml(&save(&wb));
    assert!(
        xml.contains("<c r=\"B3\"><v>5</v></c><c r=\"C3\"><f t=\"dataTable\" ref=\"C3\" r1=\"A1\"/><v>10</v></c>"),
        "{xml}"
    );

    // A two-cell table: the cell beside the definition is its interior.
    let source = pack(&without_metadata(package(
        "A1:D4",
        concat!(
            "<row r=\"1\"><c r=\"A1\"><v>1</v></c></row>",
            "<row r=\"2\"><c r=\"C2\"><f>2*A1</f><v>99</v></c></row>",
            "<row r=\"3\"><c r=\"B3\"><v>3</v></c><c r=\"C3\"><f t=\"dataTable\" ref=\"C3:C4\" r1=\"A1\"/><v>99</v></c></row>",
            "<row r=\"4\"><c r=\"B4\"><v>4</v></c><c r=\"C4\"><v>99</v></c></row>",
        ),
        "",
    )));
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    refused(wb.set_value("Sheet1", 4, 3, n(1.0)), "inside a data table");
    refused(wb.set_value("Sheet1", 3, 3, n(1.0)), "data table");
    wb.set_value("Sheet1", 4, 2, n(8.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 4, 3), Some(n(16.0)));
}

#[test]
fn table_headers_and_merged_cells_keep_what_the_package_says_about_them() {
    // R4: a header cell's text is the column name the table part stores.
    let source = book(
        &[Ws::new(
            "Data",
            vec![
                text("A1", "Item"),
                text("B1", "Amount"),
                text("A2", "a"),
                num("B2", 2.0),
                text("A3", "b"),
                num("B3", 3.0),
                formula("D1", "SUM(Sales[Amount])"),
            ],
        )
        .table(table_xml(1, "Sales", "A1:B3", &["Item", "Amount"], false))],
        "",
    );
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Data", 1, 4), Some(n(5.0)));
    refused(wb.set_value("Data", 1, 2, t("Total")), "table header");
    wb.set_value("Data", 3, 2, n(10.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Data", 1, 4), Some(n(12.0)));
    let out = save(&wb);
    assert_other_parts_unchanged(&source, &out, &["xl/worksheets/sheet1.xml"]);

    // A totals row is the table part's too: Excel repairs a file whose
    // totals cells hold what the part does not say (found by the live
    // Excel Web gate: a number in a totals cell of a column without a total).
    let source = book(
        &[Ws::new(
            "Data",
            vec![
                text("A1", "Item"),
                text("B1", "Amount"),
                text("A2", "a"),
                num("B2", 2.0),
                text("A3", "Total"),
                formula("B3", "SUBTOTAL(109,Sales[Amount])"),
                num("C3", 1.0),
            ],
        )
        .table(table_xml(1, "Sales", "A1:B3", &["Item", "Amount"], true))],
        "",
    );
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    refused(wb.set_value("Data", 3, 1, t("Sum")), "table totals cell");
    refused(wb.set_value("Data", 3, 2, n(9.0)), "table totals cell");
    refused(wb.set_value("Data", 1, 1, t("Name")), "table header");
    // Beside the table and in its body the sheet is editable.
    wb.set_value("Data", 3, 3, n(4.0)).unwrap();
    wb.set_value("Data", 3, 4, n(5.0)).unwrap();
    wb.set_value("Data", 2, 2, n(6.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Data", 3, 2), Some(n(6.0)));
    save(&wb);

    // Only the top-left cell of a merge shows a value.
    let source = pack(&without_metadata(package(
        "A1:C3",
        "<row r=\"1\"><c r=\"A1\"><v>1</v></c><c r=\"B1\"/></row><row r=\"2\"><c r=\"A2\"/><c r=\"B2\"/></row>",
        "<mergeCells count=\"1\"><mergeCell ref=\"A1:B2\"/></mergeCells>",
    )));
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    for (row, col) in [(1, 2), (2, 1), (2, 2)] {
        refused(wb.set_value("Sheet1", row, col, n(1.0)), "merged cell");
    }
    wb.set_value("Sheet1", 1, 1, n(4.0)).unwrap();
    wb.set_value("Sheet1", 3, 3, n(5.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert!(sheet_xml(&save(&wb)).contains("<c r=\"A1\"><v>4</v></c><c r=\"B1\"/>"));
}

/// `BASIC` with a chartsheet after the worksheet.
fn with_chartsheet() -> Vec<u8> {
    let mut parts = without_metadata(package("A1:B2", BASIC, ""));
    parts = edit(
        parts,
        "xl/workbook.xml",
        "</sheets>",
        "<sheet name=\"Chart1\" sheetId=\"2\" r:id=\"rId9\"/></sheets>",
    );
    parts = edit(
        parts,
        WB_RELS,
        "</Relationships>",
        &format!(
            "<Relationship Id=\"rId9\" Type=\"{OFFICE}/chartsheet\" Target=\"chartsheets/sheet1.xml\"/></Relationships>"
        ),
    );
    parts = edit(
        parts,
        TYPES,
        "</Types>",
        "<Override PartName=\"/xl/chartsheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.chartsheet+xml\"/></Types>",
    );
    parts.insert(
        "xl/chartsheets/sheet1.xml".into(),
        format!("<chartsheet xmlns=\"{MAIN}\"><sheetViews><sheetView workbookViewId=\"0\"/></sheetViews></chartsheet>"),
    );
    pack(&parts)
}

#[test]
fn a_chartsheet_or_a_sheet_the_package_lacks_cannot_be_written_to() {
    // R1: an edit addressed to a chartsheet would otherwise replace its part
    // with a patched empty worksheet.
    let source = with_chartsheet();
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    refused(wb.set_value("Chart1", 1, 1, n(1.0)), "chartsheet");
    refused(wb.set_value("Nowhere", 1, 1, n(1.0)), "does not have");
    refused(
        wb.apply_preserving_edits(&[cell_edit("Chart1", 1, 1, XlsxCellContent::Clear)]),
        "chartsheet",
    );
    assert!(wb.has_preserving_sink());
    assert!(!wb.has_sheet("Nowhere"));
    wb.set_value("Sheet1", 1, 1, n(3.0)).unwrap();
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    assert_other_parts_unchanged(&source, &out, &[SHEET]);
}

#[test]
fn an_edit_stays_within_the_grid_and_the_configured_bounds() {
    // R9: the bounds admission enforced hold for every later edit.
    let source = rows("A1:B2", BASIC);
    let mut options = XlsxRecalculateOptions::default();
    options.limits.max_columns = 8;
    options.limits.max_cells = 16;
    let mut wb = Workbook::open_preserving(source.clone(), options).unwrap();
    wb.evaluate_all().unwrap();
    assert!(wb.set_value("Sheet1", 0, 1, n(1.0)).is_err());
    assert!(wb.set_value("Sheet1", 1, 16_385, n(1.0)).is_err());
    assert!(wb.set_value("Sheet1", 1_048_577, 1, n(1.0)).is_err());
    refused(wb.set_value("Sheet1", 1, 9, n(1.0)), "width limit");
    // The logical area of the sheet with the new cell: 3 rows by 8 columns.
    refused(wb.set_value("Sheet1", 3, 8, n(1.0)), "logical cell limit");
    // Rows 1 and 2 can be filled to the width limit: sixteen cells.
    let fill: Vec<Vec<LiteralValue>> = vec![(0..6).map(|i| n(f64::from(i) + 0.5)).collect(); 2];
    wb.set_values("Sheet1", 1, 3, &fill).unwrap();
    assert_eq!(wb.preservation_status().edits, 12);
    wb.evaluate_all().unwrap();
    save(&wb);

    // The serialized-cell bound, where no logical bound applies: the source
    // has four cells, so two more fit.
    let mut options = XlsxRecalculateOptions::workbook();
    options.limits.max_cells = 6;
    let mut wb = Workbook::open_preserving(source.clone(), options).unwrap();
    wb.evaluate_all().unwrap();
    wb.set_value("Sheet1", 9, 1, n(1.0)).unwrap();
    wb.set_value("Sheet1", 9, 2, n(2.0)).unwrap();
    refused(
        wb.set_value("Sheet1", 9, 3, n(3.0)),
        "serialized cell limit",
    );
    // An edit of a cell the source has adds nothing; a reverted one frees
    // its place.
    wb.set_value("Sheet1", 1, 1, n(8.0)).unwrap();
    assert!(wb.revert_preserving_cell("Sheet1", 9, 2).unwrap());
    wb.set_value("Sheet1", 9, 3, n(3.0)).unwrap();
    assert_eq!(wb.preservation_status().edits, 3);

    // A batch is bounded as a whole, and refused as a whole.
    let mut options = XlsxRecalculateOptions::default();
    options.limits.max_cells = 6;
    let mut wb = Workbook::open_preserving(source, options).unwrap();
    wb.evaluate_all().unwrap();
    let three = vec![vec![n(1.0), n(2.0), n(3.0)]];
    refused(wb.set_values("Sheet1", 3, 1, &three), "cell limit");
    let status = wb.preservation_status();
    assert_eq!((status.state, status.edits), (PreservationState::Clean, 0));
    assert_eq!(wb.get_value("Sheet1", 3, 1), None);
    wb.set_values("Sheet1", 3, 1, &[vec![n(1.0), n(2.0)]])
        .unwrap();
}

#[test]
fn values_the_file_cannot_hold_are_refused() {
    // R8 and the value rules: nothing ill-formed or ambiguous is written.
    let source = rows("A1:B2", BASIC);
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    for content in [
        XlsxCellContent::Number(f64::NAN),
        XlsxCellContent::Number(f64::NEG_INFINITY),
        XlsxCellContent::Text("bell\u{7}".into()),
        XlsxCellContent::Text("_x0041_".into()),
        XlsxCellContent::Text("x".repeat(32_768)),
    ] {
        let attempt = wb.apply_preserving_edits(&[cell_edit("Sheet1", 5, 1, content.clone())]);
        assert!(
            matches!(attempt, Err(IoError::Unsupported { .. })),
            "{content:?}"
        );
    }
    // The setters store a non-finite number as #NUM!, an error literal.
    refused(
        wb.set_value("Sheet1", 5, 1, n(f64::INFINITY)),
        "error literal",
    );
    refused(
        wb.set_value(
            "Sheet1",
            5,
            1,
            LiteralValue::Error(formualizer_common::ExcelError::new(
                formualizer_common::ExcelErrorKind::Na,
            )),
        ),
        "error literal",
    );
    refused(wb.set_value("Sheet1", 5, 1, t("a\u{0}b")), "XML-invalid");
    refused(
        wb.set_value("Sheet1", 5, 1, LiteralValue::Array(vec![vec![n(1.0)]])),
        "array",
    );
    let status = wb.preservation_status();
    assert_eq!((status.state, status.edits), (PreservationState::Clean, 0));
    // A date is written as its serial; the cell keeps its style.
    let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 2).unwrap();
    wb.set_value("Sheet1", 1, 1, LiteralValue::Date(date))
        .unwrap();
    assert_eq!(wb.get_value("Sheet1", 1, 1), Some(n(45_293.0)));
    wb.evaluate_all().unwrap();
    assert!(sheet_xml(&save(&wb)).contains("<c r=\"A1\" s=\"1\"><v>45293</v></c>"));
}

#[test]
fn text_is_written_so_that_it_reads_back_exactly() {
    // E7: white space at either end, line breaks and astral characters.
    let source = rows("A1:B2", BASIC);
    let texts = [
        " lead",
        "trail ",
        "line\nbreak",
        "carriage\r\nreturn\r",
        "tab\there",
        "astral \u{1F600} \u{10FFFF}",
        "markup <&> \"quoted\" 'single'",
        "",
        "two  spaces",
    ];
    let edits: Vec<_> = texts
        .iter()
        .enumerate()
        .map(|(i, text)| (i as u32 + 5, 1, t(text)))
        .collect();
    let (_, out) = edited(&source, &edits);
    let xml = sheet_xml(&out);
    assert!(
        xml.contains("<is><t xml:space=\"preserve\">carriage&#13;\nreturn&#13;</t></is>"),
        "{xml}"
    );
    let mut reopened = open(&out);
    reopened.evaluate_all().unwrap();
    for (i, text) in texts.iter().enumerate() {
        assert_eq!(
            reopened.get_value("Sheet1", i as u32 + 5, 1),
            Some(t(text)),
            "{text:?}"
        );
    }
    // And through an independent reader.
    assert_eq!(
        data(&out, "A5"),
        cached_reader::Data::String(" lead".into())
    );
    assert_eq!(
        data(&out, "A7"),
        cached_reader::Data::String("line\nbreak".into())
    );
}

const CHAIN_REL: &str = "<Relationship Id=\"rIdChain\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/calcChain\" Target=\"calcChain.xml\"/>";
const CHAIN_TYPE: &str = "<Override PartName=\"/xl/calcChain.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.calcChain+xml\"/>";
const CHAIN: &str = "xl/calcChain.xml";
/// `bytes` with a calculation chain listing `body`.
fn with_chain(bytes: &[u8], body: &str) -> Vec<u8> {
    let mut parts = unpack(bytes);
    parts.insert(
        CHAIN.into(),
        format!("<calcChain xmlns=\"{MAIN}\">{body}</calcChain>"),
    );
    let parts = edit(
        parts,
        WB_RELS,
        "</Relationships>",
        &format!("{CHAIN_REL}</Relationships>"),
    );
    pack(&edit(
        parts,
        TYPES,
        "</Types>",
        &format!("{CHAIN_TYPE}</Types>"),
    ))
}

#[test]
fn a_formula_that_becomes_a_literal_leaves_the_calculation_chain() {
    // R6/E4: a chain entry for a cell that is no longer a formula makes
    // Excel repair the file; the chain itself is evidence of how the other
    // formulas were calculated, so only that entry goes.
    let two_sheets = book(
        &[
            Ws::new(
                "One",
                vec![num("A1", 1.0), formula("B1", "A1+1"), formula("B2", "B1+1")],
            ),
            Ws::new(
                "Two",
                vec![formula("A1", "One!B2*2"), formula("A2", "A1+1")],
            ),
        ],
        "",
    );
    let source = with_chain(
        &two_sheets,
        "<c r=\"B1\" i=\"1\"/><c r=\"B2\"/><c r=\"A1\" i=\"2\"/><c r=\"A2\"/>",
    );
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    // Untouched formulas: the chain is the source's, byte for byte.
    wb.set_value("One", 1, 1, n(10.0)).unwrap();
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    assert_other_parts_unchanged(
        &source,
        &out,
        &["xl/worksheets/sheet1.xml", "xl/worksheets/sheet2.xml"],
    );
    // Two!A1 becomes a literal: its entry goes and A2 takes over its sheet id.
    wb.set_value("Two", 1, 1, n(7.0)).unwrap();
    wb.evaluate_all().unwrap();
    let result = wb.to_preserved_xlsx_bytes().unwrap();
    assert_eq!(result.formula_cells, 3);
    let parts = unpack(&result.bytes);
    assert_eq!(
        parts[CHAIN],
        format!(
            "<calcChain xmlns=\"{MAIN}\"><c r=\"B1\" i=\"1\"/><c r=\"B2\"/><c i=\"2\" r=\"A2\"/></calcChain>"
        )
    );
    assert_other_parts_unchanged(
        &source,
        &result.bytes,
        &[
            "xl/worksheets/sheet1.xml",
            "xl/worksheets/sheet2.xml",
            CHAIN,
        ],
    );
    // Read back, the output computes what the workbook holds: the entries
    // that are left still say how their formulas were calculated.
    let mut reopened = open(&result.bytes);
    reopened.evaluate_all().unwrap();
    for (sheet, row, col) in [("One", 1, 2), ("One", 2, 2), ("Two", 1, 1), ("Two", 2, 1)] {
        assert_eq!(
            reopened.get_value(sheet, row, col),
            wb.get_value(sheet, row, col)
        );
    }
    assert_eq!(wb.get_value("Two", 2, 1), Some(n(8.0)));
    // Reverting the edit restores the chain with the formula.
    assert!(wb.revert_preserving_cell("Two", 1, 1).unwrap());
    wb.evaluate_all().unwrap();
    assert_eq!(unpack(&save(&wb))[CHAIN], unpack(&source)[CHAIN]);
}

#[test]
fn a_chain_left_empty_goes_with_its_relationship_and_content_type() {
    let source = with_chain(&rows("A1:B2", BASIC), "<c r=\"B1\" i=\"1\"/><c r=\"B2\"/>");
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    wb.set_value("Sheet1", 1, 2, n(1.0)).unwrap();
    wb.set_value("Sheet1", 2, 2, n(2.0)).unwrap();
    wb.evaluate_all().unwrap();
    let result = wb.to_preserved_xlsx_bytes().unwrap();
    assert_eq!(result.formula_cells, 0);
    let parts = unpack(&result.bytes);
    assert!(!parts.contains_key(CHAIN));
    assert!(!parts[WB_RELS].contains("calcChain"), "{}", parts[WB_RELS]);
    assert!(!parts[TYPES].contains("calcChain"), "{}", parts[TYPES]);
    // Nothing else of the relationships and content types changed.
    let source_parts = unpack(&source);
    assert_eq!(parts[WB_RELS], source_parts[WB_RELS].replace(CHAIN_REL, ""));
    assert_eq!(parts[TYPES], source_parts[TYPES].replace(CHAIN_TYPE, ""));
    assert_other_parts_unchanged(&source, &result.bytes, &[SHEET, CHAIN, WB_RELS, TYPES]);
    // The package is whole: it opens, here and through the one-shot.
    let mut reopened = open(&result.bytes);
    reopened.evaluate_all().unwrap();
    assert_eq!(reopened.get_value("Sheet1", 2, 2), Some(n(2.0)));
    recalculate_xlsx_bytes(&result.bytes, Default::default()).unwrap();
    // An archive comment and a stored member survive the member removal.
    let archive = zip::ZipArchive::new(std::io::Cursor::new(&result.bytes)).unwrap();
    assert_eq!(archive.comment(), ARCHIVE_COMMENT.as_bytes());

    // A chain this writer cannot read is not guessed at.
    let unreadable = {
        let mut parts = unpack(&source);
        parts.insert(
            CHAIN.into(),
            "<calcChain><c r=\"B1\" i=\"1\"/></calcChain>".into(),
        );
        pack(&parts)
    };
    let mut wb = open(&unreadable);
    wb.evaluate_all().unwrap();
    refused(wb.set_value("Sheet1", 1, 2, n(1.0)), "calculation chain");
    wb.set_value("Sheet1", 1, 1, n(1.0)).unwrap();
}

#[test]
fn a_chain_that_cannot_be_patched_with_confidence_is_removed() {
    // A chain entry left for a cell that is now a literal is what the chain
    // patch exists to prevent. When the chain cannot be located as one
    // member, or holds an entry that names no known cell, no entry can be
    // shown to be the overwritten formula's or not: the chain goes (it is
    // optional; a reader rebuilds it) rather than stay stale.
    let plain = rows("A1:B2", BASIC);
    let chained = |body: &str| with_chain(&plain, body);
    let whole = "<c r=\"B1\" i=\"1\"/><c r=\"B2\"/>";
    let relinked = |from: &str, to: &str| {
        let parts = unpack(&chained(whole));
        pack(&edit(parts, WB_RELS, from, to))
    };
    let second_rel = CHAIN_REL.replace("rIdChain", "rIdChainAgain");
    let cases: Vec<(&str, Vec<u8>)> = vec![
        // Two relationships of the chain's type.
        (
            "two relationships",
            relinked(CHAIN_REL, &format!("{CHAIN_REL}{second_rel}")),
        ),
        // The member is a chain by content type; its relationship is of
        // another type.
        (
            "other relationship type",
            relinked("relationships/calcChain", "relationships/customProperty"),
        ),
        // The first entry has no sheet id.
        ("no sheet id", chained("<c r=\"B1\"/><c r=\"B2\"/>")),
        // A coordinate that is not one.
        (
            "padded coordinate",
            chained("<c r=\" B1 \" i=\"1\"/><c r=\"B2\"/>"),
        ),
        // A sheet id the workbook does not have.
        (
            "unknown sheet id",
            chained("<c r=\"B1\" i=\"7\"/><c r=\"B2\" i=\"1\"/>"),
        ),
        // An entry under another element of the root.
        (
            "nested entry",
            chained("<extLst><c r=\"B1\" i=\"1\"/></extLst><c r=\"B2\" i=\"1\"/>"),
        ),
        // The chain has no entry for the overwritten formula at all.
        ("missing entry", chained("<c r=\"B2\" i=\"1\"/>")),
    ];
    for (case, source) in cases {
        let mut wb = open(&source);
        wb.evaluate_all().unwrap();
        // While every formula is a formula the chain is the source's.
        wb.set_value("Sheet1", 1, 1, n(10.0)).unwrap();
        wb.evaluate_all().unwrap();
        assert_other_parts_unchanged(&source, &save(&wb), &[SHEET]);
        // B1 becomes a literal.
        wb.set_value("Sheet1", 1, 2, n(7.0)).unwrap();
        wb.evaluate_all().unwrap();
        let result = wb.to_preserved_xlsx_bytes().unwrap();
        let parts = unpack(&result.bytes);
        assert!(!parts.contains_key(CHAIN), "{case}");
        assert!(
            !parts[WB_RELS].contains("calcChain.xml"),
            "{case}: {}",
            parts[WB_RELS]
        );
        assert!(
            !parts[TYPES].contains("calcChain"),
            "{case}: {}",
            parts[TYPES]
        );
        assert_other_parts_unchanged(&source, &result.bytes, &[SHEET, CHAIN, WB_RELS, TYPES]);
        // The package is whole: it opens, here and through the one-shot.
        let mut reopened = open(&result.bytes);
        reopened.evaluate_all().unwrap();
        assert_eq!(reopened.get_value("Sheet1", 1, 2), Some(n(7.0)), "{case}");
        assert_eq!(
            reopened.get_value("Sheet1", 2, 2),
            wb.get_value("Sheet1", 2, 2),
            "{case}"
        );
        recalculate_xlsx_bytes(&result.bytes, Default::default()).unwrap();
        // Reverting the edit keeps the source's chain.
        assert!(wb.revert_preserving_cell("Sheet1", 1, 2).unwrap());
        wb.evaluate_all().unwrap();
        assert_other_parts_unchanged(&source, &save(&wb), &[SHEET]);
    }
}

#[test]
fn formula_edits_are_refused_until_they_go_through_the_source_pipeline() {
    // R7: every route that could set a formula says no, and changes nothing.
    let source = rows("A1:B2", BASIC);
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    refused(wb.set_formula("Sheet1", 3, 1, "=A1+1"), "formula edit");
    refused(
        wb.set_formulas("Sheet1", 3, 1, &[vec!["=A1+1".to_string()]]),
        "formula edit",
    );
    let cell =
        |value: Option<LiteralValue>, formula: Option<&str>| formualizer_workbook::CellData {
            value,
            formula: formula.map(str::to_owned),
            style: None,
        };
    let mut cells = std::collections::BTreeMap::new();
    cells.insert((3, 1), cell(Some(n(1.0)), None));
    cells.insert((3, 2), cell(None, Some("=A1+1")));
    refused(
        wb.write_range("Sheet1", (3, 1), cells.clone()),
        "formula edit",
    );
    refused(
        wb.apply_preserving_edits(&[
            cell_edit("Sheet1", 3, 1, XlsxCellContent::Number(1.0)),
            cell_edit("Sheet1", 3, 2, XlsxCellContent::Formula("=A1+1".into())),
        ]),
        "formula edit",
    );
    refused(
        wb.action("formula", |tx| {
            tx.set_value("Sheet1", 3, 1, n(1.0))?;
            tx.set_formula("Sheet1", 3, 2, "=A1+1")
        }),
        "formula edit",
    );
    refused(
        wb.action("formula", |tx| {
            tx.write_range("Sheet1", (3, 1), cells.clone())
        }),
        "formula edit",
    );
    use formualizer_workbook::SpreadsheetWriter;
    refused(
        wb.write_cell("Sheet1", 3, 2, cell(None, Some("=A1+1"))),
        "formula edit",
    );
    assert_eq!(wb.preservation_status().edits, 0);
    assert_eq!(wb.get_value("Sheet1", 3, 1), None);
    assert_eq!(wb.get_formula("Sheet1", 3, 2), None);
    refused(wb.undo(), "undo");
    refused(wb.redo(), "redo");
    assert!(wb.begin_recalc(Default::default()).is_err());
    assert!(
        wb.set_temporal_egress(formualizer_eval::engine::TemporalEgress::Native)
            .is_err()
    );
    wb.set_temporal_egress(formualizer_eval::engine::TemporalEgress::Serial)
        .unwrap();
    // A per-read override follows the same rule as the policy setter.
    assert!(
        wb.get_value_with_temporal_egress(
            "Sheet1",
            1,
            1,
            formualizer_eval::engine::TemporalEgress::Native
        )
        .is_err()
    );
    assert_eq!(
        wb.get_value_with_temporal_egress(
            "Sheet1",
            1,
            1,
            formualizer_eval::engine::TemporalEgress::Serial
        )
        .unwrap(),
        wb.get_value("Sheet1", 1, 1)
    );
    // The first action wrote a value before it failed: the write was rolled
    // back, and a pass confirms the engine before a save.
    wb.evaluate_all().unwrap();
    let one_shot = recalculate_xlsx_bytes(&source, Default::default()).unwrap();
    assert!(save(&wb) == one_shot.bytes);
}

#[test]
fn a_refused_edit_takes_the_whole_batch_with_it() {
    // R10: validate everything, then apply.
    let source = pack(&producer());
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    let before: Vec<_> = (1..=11)
        .flat_map(|row| (1..=3).map(move |col| (row, col)))
        .map(|(row, col)| wb.get_value("Sheet1", row, col))
        .collect();
    let values = |wb: &Workbook| -> Vec<_> {
        (1..=11)
            .flat_map(|row| (1..=3).map(move |col| (row, col)))
            .map(|(row, col)| wb.get_value("Sheet1", row, col))
            .collect()
    };
    // The third edit is inside the array formula's cells.
    refused(
        wb.apply_preserving_edits(&[
            cell_edit("Sheet1", 1, 2, XlsxCellContent::Number(2.0)),
            cell_edit("Sheet1", 6, 1, XlsxCellContent::Text("x".into())),
            cell_edit("Sheet1", 3, 3, XlsxCellContent::Number(9.0)),
        ]),
        "array formula",
    );
    // The same block through the batch setters: C3 is in the last column.
    refused(
        wb.set_values("Sheet1", 3, 1, &[vec![n(1.0), n(2.0), n(3.0)]]),
        "array formula",
    );
    let batch = formualizer_workbook::CellBatch {
        rows: &[6, 3],
        cols: &[1, 3],
        tags: &[1, 1],
        numbers: &[1.0, 2.0],
        text_bytes: &[],
        text_offsets: &[0],
    };
    refused(wb.set_cells("Sheet1", &batch), "array formula");
    let status = wb.preservation_status();
    assert_eq!((status.state, status.edits), (PreservationState::Clean, 0));
    assert_eq!(values(&wb), before);
    // An action that fails after two accepted writes rolls both back, in
    // the engine and in the overlay.
    let failed: Result<(), IoError> = wb.action("partial", |tx| {
        tx.set_value("Sheet1", 1, 2, n(2.0))?;
        tx.set_value("Sheet1", 6, 1, t("x"))?;
        tx.set_value("Sheet1", 3, 3, n(9.0))
    });
    refused(failed, "array formula");
    assert_eq!(wb.preservation_status().edits, 0);
    assert_eq!(values(&wb), before);
    // The rolled-back writes marked their readers: a pass settles them.
    wb.evaluate_all().unwrap();
    assert_eq!(values(&wb), before);
    let one_shot = recalculate_xlsx_bytes(&source, Default::default()).unwrap();
    assert!(save(&wb) == one_shot.bytes);
}

#[test]
fn an_edit_and_a_new_spill_member_in_one_gap_are_written_in_order() {
    // R2/E6: C2 spills a row of three over C2:E2 (new members D2, E2); an
    // edit lands on A2 and on G2 of the same row, one before and one after
    // them. Out-of-order cells make Excel repair the sheet.
    let source = pack(&without_metadata(package(
        "A1:C2",
        concat!(
            "<row r=\"1\" spans=\"1:3\"><c r=\"B1\"><v>3</v></c></row>",
            "<row r=\"2\" spans=\"1:3\"><c r=\"C2\"><f>_xlfn.SEQUENCE(1,$B$1)</f><v>0</v></c></row>",
        ),
        "",
    )));
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    wb.set_value("Sheet1", 2, 1, n(0.5)).unwrap();
    wb.set_value("Sheet1", 2, 7, t("after")).unwrap();
    wb.set_value("Sheet1", 2, 2, n(0.75)).unwrap();
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    let sheet = parse_sheet(&sheet_xml(&out));
    assert_eq!(sheet.row(2).2, ["A2", "B2", "C2", "D2", "E2", "G2"]);
    let xml = sheet_xml(&out);
    assert!(xml.contains("<row r=\"2\" spans=\"1:7\">"), "{xml}");
    assert!(xml.contains("<dimension ref=\"A1:G2\"/>"), "{xml}");
    assert_eq!(data(&out, "E2"), cached_reader::Data::Float(3.0));
    // The spill grows over a cell edited in an earlier pass: the engine
    // blocks it, and the file says so.
    wb.set_value("Sheet1", 1, 2, n(6.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert!(matches!(
        wb.get_value("Sheet1", 2, 3),
        Some(LiteralValue::Error(_))
    ));
    let xml = sheet_xml(&save(&wb));
    assert!(xml.contains("<v>#SPILL!</v>"), "{xml}");
    // Reverting the blocker gives the cell back to the spill too.
    assert!(wb.revert_preserving_cell("Sheet1", 2, 7).unwrap());
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 2, 7), Some(n(5.0)));
    assert_eq!(data(&save(&wb), "G2"), cached_reader::Data::Float(5.0));
    wb.set_value("Sheet1", 2, 7, t("after")).unwrap();
    wb.evaluate_all().unwrap();
    assert!(matches!(
        wb.get_value("Sheet1", 2, 3),
        Some(LiteralValue::Error(_))
    ));
    // E5: clearing the blocker lets it land; the cleared cell takes the
    // member's cache. Shrinking afterwards clears the members again.
    wb.set_value("Sheet1", 2, 7, LiteralValue::Empty).unwrap();
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    assert_eq!(
        parse_sheet(&sheet_xml(&out)).row(2).2,
        ["A2", "B2", "C2", "D2", "E2", "F2", "G2", "H2"]
    );
    assert_eq!(data(&out, "G2"), cached_reader::Data::Float(5.0));
    wb.set_value("Sheet1", 1, 2, n(2.0)).unwrap();
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    let mut reopened = open(&out);
    reopened.evaluate_all().unwrap();
    for col in 1..=8 {
        assert_eq!(
            reopened.get_value("Sheet1", 2, col),
            wb.get_value("Sheet1", 2, col),
            "C{col}"
        );
    }
}

#[test]
fn an_edit_beside_cells_and_rows_without_addresses_keeps_their_places() {
    // Ported from PR #669 (bahhajf): row 2 and its cell have no `r`, so they
    // take their place from what precedes them.
    let source = sheet_with(
        "",
        "<sheetData><row r=\"1\"><c r=\"A1\"><v>1</v></c></row><row><c><f>A1+1</f><v>0</v></c></row></sheetData>",
    );
    let (_, out) = edited(&source, &[(1, 2, n(9.0))]);
    let xml = sheet_xml(&out);
    assert!(
        xml.contains("<c r=\"A1\"><v>1</v></c><c r=\"B1\"><v>9</v></c></row>"),
        "{xml}"
    );
    assert!(
        xml.contains("<row><c><f>A1+1</f><v>2</v></c></row>"),
        "{xml}"
    );
    // An edit of the cell without an address keeps it without one; a cell
    // after it in its row is written with its own.
    let (_, out) = edited(&source, &[(2, 1, n(4.0)), (2, 3, n(5.0)), (3, 1, n(6.0))]);
    let xml = sheet_xml(&out);
    assert!(
        xml.contains("<row><c><v>4</v></c><c r=\"C2\"><v>5</v></c></row><row r=\"3\"><c r=\"A3\"><v>6</v></c></row>"),
        "{xml}"
    );
    // Row 3 carries its number, so a new row 2 before it moves nothing; the
    // row after it has none and still follows it.
    let source = sheet_with(
        "",
        "<sheetData><row r=\"1\"><c r=\"A1\"><v>1</v></c></row><row r=\"3\"><c><v>1</v></c></row><row><c><v>1</v></c></row></sheetData>",
    );
    let (_, out) = edited(&source, &[(2, 1, n(9.0))]);
    let mut reopened = open(&out);
    reopened.evaluate_all().unwrap();
    for (row, value) in [(1, 1.0), (2, 9.0), (3, 1.0), (4, 1.0)] {
        assert_eq!(
            reopened.get_value("Sheet1", row, 1),
            Some(n(value)),
            "row {row}"
        );
    }
}

#[test]
fn edits_between_evaluations_are_written_with_every_cache() {
    // Ported from PR #669 (bahhajf): A1 (formatted) = 2, B1 = A1*10; row 3
    // and C1 do not exist yet. Read the first evaluation, decide, write.
    let mut parts = without_metadata(package(
        "A1:B1",
        "<row r=\"1\"><c r=\"A1\" s=\"1\"><v>2</v></c><c r=\"B1\"><f>A1*10</f><v>0</v></c></row>",
        "",
    ));
    parts = edit(
        parts,
        "xl/workbook.xml",
        "</sheets>",
        "</sheets><definedNames><definedName name=\"Rate\">Sheet1!$A$1</definedName></definedNames>",
    );
    let source = pack(&parts);
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 1, 2), Some(n(20.0)));
    assert_eq!(wb.resolved_name_value("Rate", None), Some(n(2.0)));
    assert_eq!(wb.sheet_names(), ["Sheet1"]);
    wb.apply_preserving_edits(&[
        cell_edit("Sheet1", 1, 1, XlsxCellContent::Number(5.0)),
        cell_edit("Sheet1", 3, 1, XlsxCellContent::Text(" note ".into())),
    ])
    .unwrap();
    // His third edit was a formula, which waits for the source pipeline.
    refused(
        wb.apply_preserving_edits(&[cell_edit(
            "Sheet1",
            1,
            3,
            XlsxCellContent::Formula("=B1+1".into()),
        )]),
        "formula edit",
    );
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    assert_eq!(data(&out, "A1"), cached_reader::Data::Float(5.0));
    assert_eq!(data(&out, "B1"), cached_reader::Data::Float(50.0));
    assert_eq!(
        data(&out, "A3"),
        cached_reader::Data::String(" note ".into())
    );
    let xml = sheet_xml(&out);
    // The edited cell keeps its format.
    assert!(xml.contains("<c r=\"A1\" s=\"1\"><v>5</v></c>"), "{xml}");
    assert!(xml.contains("<row r=\"3\">"), "{xml}");
    assert_other_parts_unchanged(&source, &out, &[SHEET]);
}

#[test]
fn every_pass_and_every_setter_observes_the_instant_pinned_at_open() {
    // R11: NOW() in pass 2 is NOW() in pass 1, so a value decided from the
    // first still balances in the second.
    use chrono::TimeZone;
    use formualizer_eval::engine::DeterministicMode;
    use formualizer_eval::timezone::TimeZoneSpec;
    let source = rows(
        "A1:C1",
        "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\"><f>NOW()</f><v>1</v></c><c r=\"C1\"><f>B1+A1</f><v>1</v></c></row>",
    );
    let now = |wb: &Workbook| match wb.get_value("Sheet1", 1, 2) {
        Some(LiteralValue::Number(serial)) => serial,
        other => panic!("NOW() gave {other:?}"),
    };
    let instant = chrono::Utc.with_ymd_and_hms(2001, 2, 3, 4, 5, 6).unwrap();
    let serial = 36_925.0 + (4.0 * 3600.0 + 5.0 * 60.0 + 6.0) / 86_400.0;
    let mut options = XlsxRecalculateOptions::default();
    options.eval_config.deterministic_mode = DeterministicMode::Enabled {
        timestamp_utc: instant,
        timezone: TimeZoneSpec::Utc,
    };
    let mut wb = Workbook::open_preserving(source.clone(), options).unwrap();
    wb.evaluate_all().unwrap();
    assert!((now(&wb) - serial).abs() < 1e-6);
    let first = wb.preservation_status().last_pass.unwrap();
    assert_eq!((first.pass, first.clock_now_utc), (1, Some(instant)));
    assert!(!first.volatile_recomputed);
    wb.set_value("Sheet1", 1, 1, n(3.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert!((now(&wb) - serial).abs() < 1e-6);
    let second = wb.preservation_status().last_pass.unwrap();
    // The workbook has a volatile formula: this pass computed it again.
    assert!(second.volatile_recomputed);
    assert_eq!(second.clock_now_utc, Some(instant));
    assert_eq!(
        wb.to_preserved_xlsx_bytes().unwrap().clock_now_utc,
        Some(instant)
    );

    // A system clock is sampled once, at open: a later pass does not move.
    let before = chrono::SubsecRound::trunc_subsecs(chrono::Utc::now(), 0);
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    let pinned = wb
        .preservation_status()
        .last_pass
        .unwrap()
        .clock_now_utc
        .unwrap();
    assert!(before <= pinned && pinned <= chrono::Utc::now());
    let first = now(&wb);
    std::thread::sleep(std::time::Duration::from_millis(1100));
    wb.set_value("Sheet1", 1, 1, n(4.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(now(&wb), first);
    // Not even a partial evaluation moves it.
    assert_eq!(wb.evaluate_cell("Sheet1", 1, 2).unwrap(), n(first));
    assert_eq!(wb.preservation_status().state, PreservationState::Dirty);
    // The engine rebuilds its clock when the mode is set: a system clock is
    // pinned again to the same instant, in the new timezone.
    wb.set_deterministic_mode(DeterministicMode::Disabled {
        timezone: TimeZoneSpec::Utc,
    })
    .unwrap();
    wb.evaluate_all().unwrap();
    let utc = now(&wb);
    assert_eq!(
        wb.preservation_status().last_pass.unwrap().clock_now_utc,
        Some(pinned)
    );
    wb.set_deterministic_mode(DeterministicMode::Disabled {
        timezone: TimeZoneSpec::Utc,
    })
    .unwrap();
    assert_eq!(wb.preservation_status().state, PreservationState::Dirty);
    wb.evaluate_all().unwrap();
    assert_eq!(now(&wb), utc);
    // A fixed timestamp becomes the pinned instant.
    wb.set_deterministic_mode(DeterministicMode::Enabled {
        timestamp_utc: instant,
        timezone: TimeZoneSpec::Utc,
    })
    .unwrap();
    wb.evaluate_all().unwrap();
    assert!((now(&wb) - serial).abs() < 1e-6);
    assert_eq!(
        wb.to_preserved_xlsx_bytes().unwrap().clock_now_utc,
        Some(instant)
    );
    // Leaving the fixed timestamp comes back to the instant sampled at open,
    // not to the timestamp in the system clock's timezone: a caller that
    // sets a mode for one evaluation and restores the one before (a
    // SheetPort `evaluate_once` with an override) is where it was.
    wb.set_deterministic_mode(DeterministicMode::Disabled {
        timezone: TimeZoneSpec::Utc,
    })
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(now(&wb), utc);
    assert_eq!(
        wb.to_preserved_xlsx_bytes().unwrap().clock_now_utc,
        Some(pinned)
    );
}

#[test]
fn what_a_pass_could_not_calculate_is_kept_for_the_passes_after_it() {
    // The engine reports an unknown function once, in the pass that
    // evaluated the cell. A later pass that does not evaluate it again must
    // not report complete coverage.
    use formualizer_workbook::{CustomFnOptions, SourceCalculationCoverage};
    let source = rows(
        "A1:E1",
        "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\"><f>SOME_MISSING_FN(A1)</f><v>99</v></c><c r=\"C1\"><f>B1+1</f><v>99</v></c><c r=\"D1\"><f>A1*3</f><v>99</v></c><c r=\"E1\"><v>1</v></c></row>",
    );
    let gaps = |result: &formualizer_workbook::XlsxRecalculateResult| {
        format!("{:?}", result.operation_diagnostics.unavailable_functions)
    };
    for options in [
        XlsxRecalculateOptions::default(),
        XlsxRecalculateOptions::workbook(),
    ] {
        let workbook_profile = options.calculation.is_some();
        let mut wb = Workbook::open_preserving(source.clone(), options.clone()).unwrap();
        wb.evaluate_all().unwrap();
        let first = wb.to_preserved_xlsx_bytes().unwrap();
        assert_eq!(first.coverage, SourceCalculationCoverage::Partial);
        // Pass 2 after an edit that reaches neither B1 nor C1.
        wb.set_value("Sheet1", 1, 5, n(7.0)).unwrap();
        let second = wb.evaluate_all().unwrap();
        assert_eq!(second.computed_vertices, 0);
        let out = wb.to_preserved_xlsx_bytes().unwrap();
        assert_eq!(out.coverage, SourceCalculationCoverage::Partial, "pass 2");
        assert_eq!(gaps(&out), gaps(&first));
        assert_eq!(
            out.summary.unknown_functions,
            first.summary.unknown_functions
        );
        if workbook_profile {
            // The caches the gap reaches stay withheld in every pass.
            assert_eq!(out.caches_invalidated, first.caches_invalidated);
            assert!(out.caches_invalidated >= 2);
        }
        // Pass 3 after a partial evaluation and an edit that does reach B1.
        wb.evaluate_cell("Sheet1", 1, 4).unwrap();
        wb.set_value("Sheet1", 1, 1, n(3.0)).unwrap();
        wb.evaluate_all().unwrap();
        let out = wb.to_preserved_xlsx_bytes().unwrap();
        assert_eq!(out.coverage, SourceCalculationCoverage::Partial, "pass 3");
        assert_eq!(gaps(&out), gaps(&first));

        // Registering the function: the next pass evaluates B1 again, and
        // only a clean evaluation clears its gap.
        let mut registered = Workbook::open_preserving(source.clone(), options.clone()).unwrap();
        registered.evaluate_all().unwrap();
        registered
            .register_custom_function(
                "SOME_MISSING_FN",
                CustomFnOptions::default(),
                std::sync::Arc::new(|args: &[LiteralValue]| match args.first() {
                    Some(LiteralValue::Number(v)) => Ok(n(v * 100.0)),
                    other => panic!("unexpected argument {other:?}"),
                }),
            )
            .unwrap();
        assert_eq!(
            registered.preservation_status().state,
            PreservationState::Dirty
        );
        registered.evaluate_all().unwrap();
        assert_eq!(registered.get_value("Sheet1", 1, 3), Some(n(201.0)));
        let out = registered.to_preserved_xlsx_bytes().unwrap();
        // B1 was evaluated again and reported for itself: it no longer calls
        // an unknown function. What it calls now is a function of the host,
        // which the source pipeline reports as unverified, so coverage is
        // still partial, for that reason and no other.
        assert!(out.summary.unknown_functions.is_empty(), "registered");
        let reasons = format!("{:?}", out.operation_diagnostics.samples);
        assert!(reasons.contains("UnverifiedProvider"), "{reasons}");
        assert!(!reasons.contains("UnknownFunction"), "{reasons}");
        assert_eq!(
            out.coverage,
            SourceCalculationCoverage::Partial,
            "registered"
        );
        if !workbook_profile {
            assert!(sheet_xml(&out.bytes).contains("<f>SOME_MISSING_FN(A1)</f><v>200</v>"));
        }
        // Unregistering it brings the unknown function back, in the pass
        // that evaluates the cell again.
        registered
            .unregister_custom_function("SOME_MISSING_FN")
            .unwrap();
        registered.evaluate_all().unwrap();
        let out = registered.to_preserved_xlsx_bytes().unwrap();
        assert_eq!(
            out.coverage,
            SourceCalculationCoverage::Partial,
            "unregistered"
        );
        assert_eq!(
            out.summary.unknown_functions,
            first.summary.unknown_functions
        );
        let reasons = format!("{:?}", out.operation_diagnostics.samples);
        assert!(!reasons.contains("UnverifiedProvider"), "{reasons}");

        // Overwriting the cell with a literal: nothing is uncalculated.
        let mut plugged = Workbook::open_preserving(source.clone(), options).unwrap();
        plugged.evaluate_all().unwrap();
        plugged.set_value("Sheet1", 1, 2, n(40.0)).unwrap();
        plugged.evaluate_all().unwrap();
        let out = plugged.to_preserved_xlsx_bytes().unwrap();
        assert_eq!(out.coverage, SourceCalculationCoverage::Complete, "plugged");
        assert!(out.summary.unknown_functions.is_empty());
        assert_eq!(plugged.get_value("Sheet1", 1, 3), Some(n(41.0)));
        // Reverting brings the formula, and with it the gap, back.
        assert!(plugged.revert_preserving_cell("Sheet1", 1, 2).unwrap());
        plugged.evaluate_all().unwrap();
        let out = plugged.to_preserved_xlsx_bytes().unwrap();
        assert_eq!(out.coverage, SourceCalculationCoverage::Partial, "reverted");
    }
    // Under require_complete the pass fails; the evidence survives the
    // failure, and a pass after the gap is plugged succeeds.
    let mut options = XlsxRecalculateOptions::workbook();
    options.require_complete = true;
    let mut wb = Workbook::open_preserving(source, options).unwrap();
    assert!(matches!(
        wb.evaluate_all(),
        Err(IoError::CalculationDeferred { .. })
    ));
    let status = wb.preservation_status();
    assert_eq!(
        (status.state, status.pass),
        (PreservationState::Ingested, 0)
    );
    assert!(
        status
            .save_blocked_by
            .unwrap()
            .contains("the last full pass failed")
    );
    assert!(
        wb.evaluate_all().is_err(),
        "nothing was evaluated again, the gap stands"
    );
    wb.set_value("Sheet1", 1, 2, n(40.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.to_preserved_xlsx_bytes().unwrap().coverage,
        SourceCalculationCoverage::Complete
    );
}

#[test]
fn a_workbook_without_formulas_is_a_workbook_and_saves_as_itself() {
    // The one-shot never ingests such a file; a workbook must still read
    // and write its cells.
    let source = rows(
        "A1:B1",
        "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\" t=\"s\"><v>1</v></c></row>",
    );
    let mut wb = open(&source);
    assert_eq!(wb.get_value("Sheet1", 1, 1), Some(n(2.0)));
    assert_eq!(wb.get_value("Sheet1", 1, 2), Some(t("tail")));
    assert_eq!(wb.evaluate_all().unwrap().computed_vertices, 0);
    let out = wb.to_preserved_xlsx_bytes().unwrap();
    assert!(out.bytes == source, "no edit: the source bytes");
    assert_eq!((out.formula_cells, out.worksheet_parts_changed), (0, 0));
    wb.set_value("Sheet1", 2, 1, n(3.0)).unwrap();
    wb.evaluate_all().unwrap();
    let out = save(&wb);
    assert!(sheet_xml(&out).contains("<row r=\"2\"><c r=\"A2\"><v>3</v></c></row>"));
    assert_other_parts_unchanged(&source, &out, &[SHEET]);
    assert!(wb.revert_preserving_cell("Sheet1", 2, 1).unwrap());
    wb.evaluate_all().unwrap();
    assert!(save(&wb) == source);
}

#[test]
fn reverting_a_cell_restores_the_engine_and_the_file() {
    // E9: the same cell edited in two passes, then reverted.
    let source = rows("A1:B2", BASIC);
    let one_shot = recalculate_xlsx_bytes(&source, Default::default()).unwrap();
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    wb.set_value("Sheet1", 1, 1, n(5.0)).unwrap();
    wb.set_value("Sheet1", 3, 3, t("new")).unwrap();
    wb.evaluate_all().unwrap();
    wb.set_value("Sheet1", 1, 1, n(6.0)).unwrap();
    wb.set_value("Sheet1", 1, 1, LiteralValue::Empty).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.preservation_status().edits, 2, "one entry per cell");
    assert_eq!(
        wb.preserving_edits(),
        [
            cell_edit("Sheet1", 1, 1, XlsxCellContent::Clear),
            cell_edit("Sheet1", 3, 3, XlsxCellContent::Text("new".into())),
        ]
    );
    assert!(sheet_xml(&save(&wb)).contains("<c r=\"A1\" s=\"1\"/>"));
    assert!(wb.revert_preserving_cell("Sheet1", 1, 1).unwrap());
    assert_eq!(wb.preservation_status().state, PreservationState::Dirty);
    assert!(wb.revert_preserving_cell("Sheet1", 3, 3).unwrap());
    assert!(!wb.revert_preserving_cell("Sheet1", 3, 3).unwrap());
    assert!(!wb.revert_preserving_cell("Nowhere", 1, 1).unwrap());
    assert_eq!(wb.get_value("Sheet1", 1, 1), Some(n(2.0)));
    assert_eq!(wb.get_value("Sheet1", 3, 3), None);
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 2, 2), Some(n(21.0)));
    assert!(
        save(&wb) == one_shot.bytes,
        "every edit reverted: the one-shot output"
    );
}

#[test]
fn every_value_route_writes_the_same_file() {
    // E12: the bulk setters and an action are the same edits as set_value.
    use formualizer_workbook::{CellBatch, CellData, ColumnData, SpreadsheetWriter};
    let source = pack(&producer());
    let via_set_value = {
        let mut wb = open(&source);
        wb.evaluate_all().unwrap();
        wb.set_value("Sheet1", 1, 2, n(4.0)).unwrap();
        wb.set_value("Sheet1", 6, 1, n(1.5)).unwrap();
        wb.set_value("Sheet1", 7, 1, n(2.5)).unwrap();
        wb.evaluate_all().unwrap();
        save(&wb)
    };
    let cell = |value: f64| CellData {
        value: Some(n(value)),
        formula: None,
        style: None,
    };
    type Route = Box<dyn Fn(&mut Workbook)>;
    let routes: Vec<(&str, Route)> = vec![
        (
            "apply_preserving_edits",
            Box::new(|wb| {
                wb.apply_preserving_edits(&[
                    cell_edit("Sheet1", 7, 1, XlsxCellContent::Number(2.5)),
                    cell_edit("Sheet1", 1, 2, XlsxCellContent::Number(4.0)),
                    cell_edit("Sheet1", 6, 1, XlsxCellContent::Number(1.5)),
                ])
                .unwrap()
            }),
        ),
        (
            "set_values",
            Box::new(|wb| {
                wb.set_values("Sheet1", 1, 2, &[vec![n(4.0)]]).unwrap();
                let report = wb
                    .set_values("Sheet1", 6, 1, &[vec![n(1.5)], vec![n(2.5)]])
                    .unwrap();
                assert_eq!(
                    (report.start_row, report.end_row, report.history_cleared),
                    (6, 7, false)
                );
            }),
        ),
        (
            "write_range",
            Box::new(move |wb| {
                let cells = [
                    ((1, 2), cell(4.0)),
                    ((6, 1), cell(1.5)),
                    ((7, 1), cell(2.5)),
                ];
                Workbook::write_range(wb, "Sheet1", (1, 1), cells.into_iter().collect()).unwrap()
            }),
        ),
        (
            "set_cells",
            Box::new(|wb| {
                let batch = CellBatch {
                    rows: &[6, 1, 7],
                    cols: &[1, 2, 1],
                    tags: &[1, 1, 1],
                    numbers: &[1.5, 4.0, 2.5],
                    text_bytes: &[],
                    text_offsets: &[0],
                };
                wb.set_cells("Sheet1", &batch).unwrap();
            }),
        ),
        (
            "set_columns",
            Box::new(|wb| {
                let column = |values: &'static [f64]| {
                    [ColumnData::Float64 {
                        values,
                        validity: None,
                    }]
                };
                wb.set_columns("Sheet1", 1, 2, &column(&[4.0])).unwrap();
                wb.set_columns("Sheet1", 6, 1, &column(&[1.5, 2.5]))
                    .unwrap();
            }),
        ),
        (
            "action",
            Box::new(|wb| {
                wb.action("plug", |tx| {
                    tx.set_value("Sheet1", 1, 2, n(4.0))?;
                    tx.set_values("Sheet1", 6, 1, &[vec![n(1.5)], vec![n(2.5)]])
                })
                .unwrap()
            }),
        ),
        (
            "SpreadsheetWriter",
            Box::new(move |wb| {
                wb.write_cell("Sheet1", 1, 2, cell(4.0)).unwrap();
                let cells = [((6, 1), cell(1.5)), ((7, 1), cell(2.5))];
                SpreadsheetWriter::write_range(wb, "Sheet1", cells.into_iter().collect()).unwrap();
                wb.clear_range("Sheet1", (20, 1), (21, 2)).unwrap();
            }),
        ),
    ];
    for (route, apply) in routes {
        let mut wb = open(&source);
        wb.evaluate_all().unwrap();
        apply(&mut wb);
        assert_eq!(wb.preservation_status().edits, 3, "{route}");
        assert_overlay_is_engine(&wb);
        wb.evaluate_all().unwrap();
        assert!(save(&wb) == via_set_value, "{route} wrote another file");
    }
}

#[test]
fn a_pass_reports_what_changed_and_a_partial_evaluation_is_not_a_pass() {
    let source = rows("A1:B2", BASIC);
    let mut wb = open(&source);
    let (result, delta) = wb.evaluate_all_with_target_delta().unwrap();
    assert_eq!(result.computed_vertices, 2);
    assert!(!delta.records.is_empty());
    assert_eq!(wb.preservation_status().state, PreservationState::Clean);
    // Nothing changed: nothing computed, nothing in the delta.
    let (result, delta) = wb.evaluate_all_with_target_delta().unwrap();
    assert_eq!((result.computed_vertices, delta.records.len()), (0, 0));
    wb.set_value("Sheet1", 1, 1, n(5.0)).unwrap();
    let (result, delta) = wb.evaluate_all_with_delta().unwrap();
    assert_eq!(result.computed_vertices, 2);
    assert!(!delta.changed_cells.is_empty());
    wb.set_value("Sheet1", 1, 1, n(6.0)).unwrap();
    let (result, _) = wb
        .evaluate_all_with_delta_policy(
            formualizer_eval::engine::EvalDeltaCompatibilityPolicy::Unlimited,
        )
        .unwrap();
    assert_eq!(result.computed_vertices, 2);
    let token = formualizer_eval::engine::CancelToken::new();
    wb.set_value("Sheet1", 1, 1, n(7.0)).unwrap();
    wb.evaluate_all_cancellable(token.clone()).unwrap();
    assert_eq!(wb.preservation_status().pass, 5);
    assert_eq!(wb.get_value("Sheet1", 2, 2), Some(n(71.0)));
    // A cancelled pass is not a pass: nothing is saved until one completes.
    wb.set_value("Sheet1", 1, 1, n(8.0)).unwrap();
    token.cancel();
    assert!(wb.evaluate_all_cancellable(token).is_err());
    let status = wb.preservation_status();
    assert_eq!((status.state, status.pass), (PreservationState::Dirty, 5));
    blocked(wb.to_preserved_xlsx_bytes(), "the last full pass failed");
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 2, 2), Some(n(81.0)));
    // An evaluation of some cells leaves others stale: it never makes the
    // workbook saveable, however often it runs.
    wb.set_value("Sheet1", 1, 1, n(9.0)).unwrap();
    assert_eq!(wb.evaluate_cell("Sheet1", 1, 2).unwrap(), n(90.0));
    wb.evaluate_cells(&[("Sheet1", 2, 2)]).unwrap();
    blocked(wb.to_preserved_xlsx_bytes(), "call evaluate_all()");
    wb.evaluate_all().unwrap();
    assert!(sheet_xml(&save(&wb)).contains("<f>B1+1</f><v>91</v>"));
}

#[test]
fn a_call_the_package_cannot_follow_releases_the_source_and_says_why() {
    let source = rows("A1:B2", BASIC);
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    wb.set_value("Sheet1", 1, 1, n(5.0)).unwrap();
    wb.add_sheet("Extra").unwrap();
    assert!(!wb.has_preserving_sink());
    let status = wb.preservation_status();
    assert_eq!(status.state, PreservationState::Invalidated);
    assert_eq!(
        status.save_blocked_by.as_deref(),
        Some("sheet \"Extra\" was added")
    );
    blocked(wb.to_preserved_xlsx_bytes(), "sheet \"Extra\" was added");
    blocked(
        wb.apply_preserving_edits(&[cell_edit("Sheet1", 1, 1, XlsxCellContent::Clear)]),
        "sheet \"Extra\" was added",
    );
    blocked(
        wb.revert_preserving_cell("Sheet1", 1, 1),
        "no source package",
    );
    // From here it is a workbook like any other.
    wb.set_formula("Extra", 1, 1, "=Sheet1!A1*2").unwrap();
    wb.set_value("Sheet1", 2, 2, n(1.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Extra", 1, 1), Some(n(10.0)));
    assert!(wb.get_formula("Sheet1", 1, 2).is_some());
    let exported = wb.to_xlsx_bytes().unwrap();
    assert!(exported.len() > 100);
    // A failed call changed nothing, so it releases nothing.
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    wb.add_sheet("Sheet1").unwrap();
    assert!(
        wb.define_table("T", "Nowhere", (1, 1, 2, 1), vec!["h".into()], true, false)
            .is_err()
    );
    assert!(wb.has_preserving_sink());
    assert_eq!(wb.preservation_status().state, PreservationState::Clean);
    // Detaching writes nothing and leaves the values readable.
    assert!(wb.detach_preserving());
    assert!(!wb.detach_preserving());
    assert_eq!(wb.preservation_status().state, PreservationState::None);
    assert_eq!(wb.get_value("Sheet1", 1, 2), Some(n(20.0)));
    blocked(wb.to_preserved_xlsx_bytes(), "no source package");
    // A workbook that was never opened preserving says so too.
    let plain = Workbook::new();
    assert_eq!(plain.preservation_status().state, PreservationState::None);
    blocked(plain.to_preserved_xlsx_bytes(), "no source package");
}

#[test]
fn a_function_registered_on_the_workbook_reaches_the_source_formulas() {
    let source = rows(
        "A1:B1",
        "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\"><f>TRIPLE(A1)</f><v>0</v></c></row>",
    );
    let mut wb = open(&source);
    wb.register_custom_function(
        "TRIPLE",
        formualizer_workbook::CustomFnOptions::default(),
        std::sync::Arc::new(|args: &[LiteralValue]| match args.first() {
            Some(LiteralValue::Number(v)) => Ok(n(v * 3.0)),
            other => panic!("unexpected argument {other:?}"),
        }),
    )
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("Sheet1", 1, 2), Some(n(6.0)));
    let out = wb.to_preserved_xlsx_bytes().unwrap();
    assert!(sheet_xml(&out.bytes).contains("<f>TRIPLE(A1)</f><v>6</v>"));
    // The value is the host's function's, which the result says.
    assert_eq!(
        out.coverage,
        formualizer_workbook::SourceCalculationCoverage::Partial
    );
    assert!(out.summary.unknown_functions.is_empty());
    assert!(format!("{:?}", out.operation_diagnostics.samples).contains("UnverifiedProvider"));
}

#[test]
fn a_refusal_that_depends_on_the_source_alone_is_raised_at_open() {
    // Precision as displayed under the workbook profile: no pass can ever
    // complete, so the workbook is not opened.
    let parts = edit(
        without_metadata(package("A1:B2", BASIC, "")),
        "xl/workbook.xml",
        "</sheets>",
        "</sheets><calcPr calcId=\"191029\" fullPrecision=\"0\"/>",
    );
    let source = pack(&parts);
    assert!(matches!(
        Workbook::open_preserving(source.clone(), XlsxRecalculateOptions::workbook()),
        Err(IoError::CalculationDeferred { .. })
    ));
    // The strict profile computes in full precision and reports the gap.
    let mut wb = open(&source);
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.to_preserved_xlsx_bytes().unwrap().coverage,
        formualizer_workbook::SourceCalculationCoverage::Partial
    );
    // What the one-shot refuses is refused here.
    assert!(Workbook::open_preserving(b"not a zip".to_vec(), Default::default()).is_err());
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn a_file_is_opened_and_saved_in_place_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.xlsx");
    let output = dir.path().join("out.xlsx");
    let source = rows("A1:B2", BASIC);
    std::fs::write(&input, &source).unwrap();
    let mut wb = Workbook::open_preserving_file(&input, Default::default()).unwrap();
    blocked(wb.save_preserving(&output), "call evaluate_all()");
    assert!(!output.exists());
    wb.evaluate_all().unwrap();
    wb.set_value("Sheet1", 1, 1, n(5.0)).unwrap();
    wb.evaluate_all().unwrap();
    let result = wb.save_preserving(&output).unwrap();
    assert!(std::fs::read(&output).unwrap() == result.bytes);
    // Saving over the input is fine: the workbook holds its own bytes.
    wb.save_preserving(&input).unwrap();
    assert!(std::fs::read(&input).unwrap() == result.bytes);
    #[cfg(unix)]
    {
        let link = dir.path().join("link.xlsx");
        std::os::unix::fs::symlink(&output, &link).unwrap();
        refused(wb.save_preserving(&link), "symlink destination");
    }
    assert!(
        Workbook::open_preserving_file(&dir.path().join("missing.xlsx"), Default::default())
            .is_err()
    );
}

#[test]
fn a_part_that_begins_with_a_byte_order_mark_is_edited_like_any_other() {
    let mut z = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, body) in without_metadata(package("A1:B2", BASIC, "")) {
        use std::io::Write;
        z.start_file(name.as_str(), zip::write::SimpleFileOptions::default())
            .unwrap();
        if name.ends_with(".xml") {
            z.write_all(b"\xEF\xBB\xBF").unwrap();
        }
        z.write_all(body.as_bytes()).unwrap();
    }
    let source = z.finish().unwrap().into_inner();
    let (_, out) = edited(&source, &[(1, 1, n(5.0)), (3, 1, t("x"))]);
    let xml = sheet_xml(&out);
    assert!(
        xml.contains("<c r=\"A1\" s=\"1\"><v>5</v></c><c r=\"B1\"><f>A1*10</f><v>50</v></c>"),
        "{xml}"
    );
    assert!(
        xml.contains("<row r=\"3\"><c r=\"A3\" t=\"inlineStr\"><is><t>x</t></is></c></row>"),
        "{xml}"
    );
}

#[test]
fn the_second_pass_of_a_large_workbook_computes_only_what_an_edit_reaches() {
    // 60,000 formulas in three chains of 20,000: ten edits at the foot of
    // one column reach ten formulas each, not the workbook.
    const ROWS: u32 = 20_000;
    let mut data = String::with_capacity(ROWS as usize * 160);
    for row in 1..=ROWS {
        data.push_str(&format!(
            "<row r=\"{row}\"><c r=\"A{row}\"><v>{row}</v></c><c r=\"B{row}\"><f>A{row}*2</f><v>0</v></c><c r=\"C{row}\"><f>B{row}+A{row}</f><v>0</v></c><c r=\"D{row}\"><f>SUM(A{row}:C{row})</f><v>0</v></c></row>"
        ));
    }
    let source = pack(&without_metadata(package(
        &format!("A1:D{ROWS}"),
        &data,
        "",
    )));
    let started = std::time::Instant::now();
    let mut wb = open(&source);
    let first = wb.evaluate_all().unwrap();
    assert_eq!(first.computed_vertices, 3 * ROWS as usize);
    let one_shot = wb.to_preserved_xlsx_bytes().unwrap();
    for i in 0..10 {
        wb.set_value("Sheet1", ROWS - i, 1, n(f64::from(i) + 0.5))
            .unwrap();
    }
    let second = wb.evaluate_all().unwrap();
    assert_eq!(
        second.computed_vertices, 30,
        "three formulas per edited row"
    );
    let out = wb.to_preserved_xlsx_bytes().unwrap();
    assert_eq!(out.formula_cells, one_shot.formula_cells);
    // The source's caches were all stale, and all are current.
    assert_eq!(out.cache_cells_changed, one_shot.cache_cells_changed);
    let report = wb.preservation_status().last_pass.unwrap();
    assert_eq!((report.pass, report.computed_vertices), (2, 30));
    assert!(!report.volatile_recomputed);
    // A block write through the per-cell route, sized for the record.
    let block: Vec<Vec<LiteralValue>> = (0..ROWS).map(|row| vec![n(f64::from(row))]).collect();
    let before = std::time::Instant::now();
    wb.set_values("Sheet1", 1, 5, &block).unwrap();
    let wrote = before.elapsed();
    assert_eq!(wb.preservation_status().edits, 10 + ROWS as usize);
    wb.evaluate_all().unwrap();
    let out = wb.to_preserved_xlsx_bytes().unwrap();
    assert!(
        sheet_xml(&out.bytes).contains(&format!("<c r=\"E{ROWS}\"><v>{}</v></c></row>", ROWS - 1))
    );
    eprintln!(
        "preserving perf: {} formulas, pass 1 {} vertices, pass 2 {} vertices, {ROWS}-cell set_values {wrote:?}, total {:?}",
        first.computed_vertices,
        first.computed_vertices,
        second.computed_vertices,
        started.elapsed()
    );
}
