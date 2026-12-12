#![cfg(feature = "xlsx-recalc")]

#[path = "support/source_xlsx.rs"]
mod source_xlsx;

use formualizer_common::{ExcelErrorKind, LiteralValue, coord::parse_a1_1based};
use formualizer_workbook::{
    LoadStrategy, NativeXlsxAdapter, SourceCalculationCoverage, SpreadsheetReader, Workbook,
    WorkbookConfig, XlsxRecalculateOptions, recalculate_xlsx_bytes,
};
use source_xlsx::{pack, package, parse_sheet, sheet_xml, without_metadata};

fn open(bytes: &[u8], config: WorkbookConfig) -> Workbook {
    let adapter = NativeXlsxAdapter::open_bytes(bytes.to_vec()).unwrap();
    Workbook::from_reader(adapter, LoadStrategy::EagerAll, config).unwrap()
}

fn evaluate(wb: &mut Workbook, cell: &str) -> LiteralValue {
    let (row, col, _, _) = parse_a1_1based(cell).unwrap();
    wb.evaluate_cell("Sheet1", row, col).unwrap()
}

#[test]
fn issue_598_targeted_evaluation_and_roundtrip() {
    let bytes = pack(&without_metadata(package(
        "A1:D3",
        concat!(
            r#"<row r="1"><c r="A1"><v>1</v></c></row>"#,
            r#"<row r="2"><c r="C2"><f>2*A1</f><v>99</v></c></row>"#,
            r#"<row r="3"><c r="B3"><v>3</v></c><c r="C3"><f t="dataTable" ref="C3" r1="A1"/><v>99</v></c><c r="D3"><f>C3</f><v>99</v></c></row>"#,
        ),
        "",
    )));
    for config in [WorkbookConfig::interactive(), WorkbookConfig::ephemeral()] {
        let mut wb = open(&bytes, config);
        assert_eq!(evaluate(&mut wb, "D3"), LiteralValue::Number(6.0));
        assert_eq!(evaluate(&mut wb, "A1"), LiteralValue::Number(1.0));
        assert_eq!(evaluate(&mut wb, "C2"), LiteralValue::Number(2.0));

        wb.set_value("Sheet1", 3, 2, LiteralValue::Number(5.0))
            .unwrap();
        assert_eq!(evaluate(&mut wb, "D3"), LiteralValue::Number(10.0));
        let exported = wb.to_xlsx_bytes().unwrap();
        let xml = sheet_xml(&exported);
        assert!(
            xml.contains(r#"<f t="dataTable" ref="C3" r1="A1"/><v>10</v>"#),
            "{xml}"
        );
        assert_eq!(
            evaluate(&mut open(&exported, WorkbookConfig::interactive()), "D3"),
            LiteralValue::Number(10.0)
        );
    }
}

#[test]
fn each_table_shape_recalculates_members_and_leaves_model_at_original_inputs() {
    let parts = without_metadata(package(
        "A1:K9",
        concat!(
            r#"<row r="1"><c r="A1"><f>1+1</f></c><c r="B1"><v>7</v></c><c r="C1"><f>SUM(E3:F4)</f></c><c r="D1"><f>SUM(H3:I4)</f></c><c r="E1"><f>SUM(E8:F9)</f></c></row>"#,
            r#"<row r="2"><c r="A2"><f>SUM(A1:B1)</f></c><c r="B2"><f>A1*B1</f></c><c r="E2"><f>A2</f></c><c r="F2"><f>B2</f></c><c r="H2"><f>B1+1</f></c><c r="I2"><v>9</v></c><c r="K2"><f>A2</f></c></row>"#,
            r#"<row r="3"><c r="D3"><v>3</v></c><c r="E3"><f t="dataTable" ref="E3:F4" dt2D="0" dtr="0" r1="A1" ca="1"/><v>99</v></c><c r="F3"><v>888</v></c><c r="G3"><f>B2</f></c><c r="H3"><f t="dataTable" ref="H3:I4" dtr="true" r1="B1"/><v>99</v></c><c r="J3"><v>5</v></c><c r="K3"><f t="dataTable" ref="K3" r1="A1" del1="1"/><v>99</v></c></row>"#,
            r#"<row r="4"><c r="D4"><v>4</v></c><c r="G4"><f>TrialTotal</f></c><c r="I4"/></row>"#,
            r#"<row r="7"><c r="D7"><f>A1*100+B1</f></c><c r="E7"><v>4</v></c><c r="F7"><v>5</v></c></row>"#,
            r#"<row r="8"><c r="D8"><v>6</v></c><c r="E8"><f t="dataTable" ref="E8:F9" dt2D="1" r1="B1" r2="A1"/><v>99</v></c></row>"#,
            r#"<row r="9"><c r="D9"><v>7</v></c></row>"#,
        ),
        "",
    ));
    let bytes = pack(&source_xlsx::edit(
        parts,
        "xl/workbook.xml",
        "</workbook>",
        r#"<definedNames><definedName name="TrialTotal">Sheet1!$A$1+Sheet1!$B$1</definedName></definedNames></workbook>"#,
    ));
    let expected = [
        ("A1", 2),
        ("B1", 7),
        ("A2", 9),
        ("B2", 14),
        ("H2", 8),
        ("D7", 207),
        ("E3", 10),
        ("F3", 21),
        ("E4", 11),
        ("F4", 28),
        ("C1", 70),
        ("H3", 16),
        ("I3", 18),
        ("H4", 10),
        ("I4", 11),
        ("D1", 55),
        ("E8", 604),
        ("F8", 605),
        ("E9", 704),
        ("F9", 705),
        ("E1", 2618),
    ];
    let mut wb = open(&bytes, WorkbookConfig::interactive());
    assert_eq!(evaluate(&mut wb, "C1"), LiteralValue::Number(70.0));
    wb.evaluate_all().unwrap();
    for (cell, number) in expected {
        assert_eq!(
            evaluate(&mut wb, cell),
            LiteralValue::Number(f64::from(number)),
            "{cell}"
        );
    }
    let deleted = evaluate(&mut wb, "K3");
    assert!(matches!(deleted, LiteralValue::Error(error) if error.kind == ExcelErrorKind::Ref));

    let source = parse_sheet(&sheet_xml(&bytes));
    let exported = wb.to_xlsx_bytes().unwrap();
    for options in [
        XlsxRecalculateOptions::default(),
        XlsxRecalculateOptions::workbook(),
    ] {
        let output = recalculate_xlsx_bytes(&bytes, options.clone()).unwrap();
        assert_eq!(output.coverage, SourceCalculationCoverage::Complete);
        for updated in [&exported, &output.bytes] {
            let actual = parse_sheet(&sheet_xml(updated));
            for (cell, number) in expected {
                assert_eq!(
                    actual.cell(cell).v.as_deref(),
                    Some(number.to_string().as_str()),
                    "{cell}"
                );
            }
            for anchor in ["E3", "H3", "E8", "K3"] {
                assert_eq!(actual.cell(anchor).f, source.cell(anchor).f);
            }
            for child in ["F3", "E4", "F4", "I3", "H4", "I4", "F8", "E9", "F9"] {
                assert!(actual.cell(child).f.is_none(), "{child}");
            }
            assert_eq!(actual.cell("K3").v.as_deref(), Some("#REF!"));
        }
        let again = recalculate_xlsx_bytes(&output.bytes, options).unwrap();
        assert_eq!(again.bytes, output.bytes);
        assert_eq!(again.cache_cells_changed, 0);
    }
}

#[test]
fn table_input_can_reference_a_quoted_sheet_and_deleted_second_input_is_ref_error() {
    use source_xlsx::{MAIN, OFFICE, SHEET, TYPES, WB_RELS, edit};

    let xml = concat!(
        r#"<row r="1"><c r="A1"><v>1</v></c><c r="B1"><f>'Model &amp; Inputs'!$A$1</f></c></row>"#,
        r#"<row r="2"><c r="B2"><f>B1*3</f></c><c r="E2"><f>B1+A1</f></c><c r="F2"><v>7</v></c></row>"#,
        r#"<row r="3"><c r="A3"><v>5</v></c><c r="B3"><f t="dataTable" ref="B3" r1="'Model &amp; Inputs'!$A$1"/></c><c r="E3"><v>10</v></c><c r="F3"><f t="dataTable" ref="F3" dt2D="true" r1="A1" del2="true"/></c></row>"#,
    );
    let mut parts = without_metadata(package("A1:F3", xml, ""));
    let extra = r#"<sheet name="Model &amp; Inputs" sheetId="2" r:id="rId2"/>"#;
    parts = edit(
        parts,
        "xl/workbook.xml",
        "</sheets>",
        &format!("{extra}</sheets>"),
    );
    parts = edit(
        parts,
        WB_RELS,
        "</Relationships>",
        &format!(
            r#"<Relationship Id="rId2" Type="{OFFICE}/worksheet" Target="worksheets/sheet2.xml"/></Relationships>"#
        ),
    );
    parts = edit(
        parts,
        TYPES,
        "</Types>",
        r#"<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>"#,
    );
    parts.insert("xl/worksheets/sheet2.xml".into(), format!(r#"<worksheet xmlns="{MAIN}"><sheetData><row r="1"><c r="A1"><v>4</v></c></row></sheetData></worksheet>"#));
    let bytes = pack(&parts);
    let mut wb = open(&bytes, WorkbookConfig::interactive());
    assert_eq!(evaluate(&mut wb, "B3"), LiteralValue::Number(15.0));
    assert_eq!(evaluate(&mut wb, "B1"), LiteralValue::Number(4.0));
    assert!(
        matches!(evaluate(&mut wb, "F3"), LiteralValue::Error(e) if e.kind == ExcelErrorKind::Ref)
    );
    let out = recalculate_xlsx_bytes(&bytes, Default::default()).unwrap();
    let cache = parse_sheet(&source_xlsx::unpack(&out.bytes)[SHEET]);
    assert_eq!(cache.cell("B3").v.as_deref(), Some("15"));
    assert_eq!(cache.cell("F3").v.as_deref(), Some("#REF!"));

    // Moving the input on the other sheet moves `r1` with it.
    wb.engine_mut().insert_rows("Model & Inputs", 1, 1).unwrap();
    assert_eq!(evaluate(&mut wb, "B3"), LiteralValue::Number(15.0));
    let exported = wb.to_xlsx_bytes().unwrap();
    let sheet = parse_sheet(&sheet_xml(&exported));
    let f = sheet.cell("B3").f.as_ref().unwrap();
    // `parse_sheet` reports attribute values as written.
    assert_eq!(f["r1"], "&apos;Model &amp; Inputs&apos;!$A$2");
    assert_eq!(f["ref"], "B3");
    let f = sheet.cell("F3").f.as_ref().unwrap();
    assert_eq!(f.get("del2").map(String::as_str), Some("true"));
    assert_eq!(
        evaluate(&mut open(&exported, WorkbookConfig::interactive()), "B3"),
        LiteralValue::Number(15.0)
    );
}

/// A one-cell table C3, a column table E3:F4 and a two-input table C8:D9.
fn tables_for_structural_edits() -> Vec<u8> {
    pack(&without_metadata(package(
        "A1:F9",
        concat!(
            r#"<row r="1"><c r="A1"><v>1</v></c><c r="B1"><v>2</v></c></row>"#,
            r#"<row r="2"><c r="C2"><f>2*A1</f><v>0</v></c><c r="E2"><f>A1*10</f><v>0</v></c><c r="F2"><f>A1*100</f><v>0</v></c></row>"#,
            r#"<row r="3"><c r="B3"><v>3</v></c><c r="C3"><f t="dataTable" ref="C3" r1="A1"/><v>0</v></c>"#,
            r#"<c r="E3"><f t="dataTable" ref="E3:F4" dt2D="0" dtr="0" r1="A1"/><v>0</v></c><c r="F3"><v>0</v></c></row>"#,
            r#"<row r="4"><c r="D4"><v>4</v></c><c r="E4"><v>0</v></c><c r="F4"><v>0</v></c></row>"#,
            r#"<row r="7"><c r="B7"><f>A1*100+B1</f><v>0</v></c><c r="C7"><v>4</v></c><c r="D7"><v>5</v></c></row>"#,
            r#"<row r="8"><c r="A8"><v>6</v></c><c r="C8"><f t="dataTable" ref="C8:D9" dt2D="1" r1="B1" r2="A1"/><v>0</v></c><c r="D8"><v>0</v></c></row>"#,
            r#"<row r="9"><c r="A9"><v>7</v></c><c r="C9"><v>0</v></c><c r="D9"><v>0</v></c></row>"#,
        ),
        "",
    )))
}

/// Every exported anchor is the top-left cell of its own `ref`.
fn data_table_anchors(xml: &str) -> Vec<(String, std::collections::BTreeMap<String, String>)> {
    let sheet = parse_sheet(xml);
    let anchors: Vec<_> = sheet
        .cells
        .iter()
        .filter_map(|(cell, x)| {
            let f = x.f.as_ref()?;
            (f.get("t").map(String::as_str) == Some("dataTable")).then(|| (cell.clone(), f.clone()))
        })
        .collect();
    for (cell, f) in &anchors {
        let extent = &f["ref"];
        let first = extent.split(':').next().unwrap();
        assert_eq!(
            first, cell,
            "anchor {cell} is not the top-left of ref {extent}"
        );
    }
    anchors
}

#[test]
fn exported_data_table_attributes_follow_structural_edits() {
    type Edit = fn(&mut Workbook);
    let attrs = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    type Anchors = Vec<(&'static str, std::collections::BTreeMap<String, String>)>;
    let edits: [(&str, Edit, Anchors); 5] = [
        (
            "insert a row above",
            |wb| {
                wb.engine_mut().insert_rows("Sheet1", 1, 1).unwrap();
            },
            vec![
                (
                    "C4",
                    attrs(&[("t", "dataTable"), ("ref", "C4"), ("r1", "A2")]),
                ),
                (
                    "E4",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "E4:F5"),
                        ("dt2D", "0"),
                        ("dtr", "0"),
                        ("r1", "A2"),
                    ]),
                ),
                (
                    "C9",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "C9:D10"),
                        ("dt2D", "1"),
                        ("r1", "B2"),
                        ("r2", "A2"),
                    ]),
                ),
            ],
        ),
        (
            "insert a column left",
            |wb| {
                wb.engine_mut().insert_columns("Sheet1", 1, 1).unwrap();
            },
            vec![
                (
                    "D3",
                    attrs(&[("t", "dataTable"), ("ref", "D3"), ("r1", "B1")]),
                ),
                (
                    "F3",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "F3:G4"),
                        ("dt2D", "0"),
                        ("dtr", "0"),
                        ("r1", "B1"),
                    ]),
                ),
                (
                    "D8",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "D8:E9"),
                        ("dt2D", "1"),
                        ("r1", "C1"),
                        ("r2", "B1"),
                    ]),
                ),
            ],
        ),
        (
            "delete an empty row between tables",
            |wb| {
                wb.engine_mut().delete_rows("Sheet1", 6, 1).unwrap();
            },
            vec![
                (
                    "C3",
                    attrs(&[("t", "dataTable"), ("ref", "C3"), ("r1", "A1")]),
                ),
                (
                    "E3",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "E3:F4"),
                        ("dt2D", "0"),
                        ("dtr", "0"),
                        ("r1", "A1"),
                    ]),
                ),
                (
                    "C7",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "C7:D8"),
                        ("dt2D", "1"),
                        ("r1", "B1"),
                        ("r2", "A1"),
                    ]),
                ),
            ],
        ),
        (
            // Splits E3:F4. Its result cells keep their values without a table.
            "insert a row through a table",
            |wb| {
                wb.engine_mut().insert_rows("Sheet1", 4, 1).unwrap();
            },
            vec![
                (
                    "C3",
                    attrs(&[("t", "dataTable"), ("ref", "C3"), ("r1", "A1")]),
                ),
                (
                    "C9",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "C9:D10"),
                        ("dt2D", "1"),
                        ("r1", "B1"),
                        ("r2", "A1"),
                    ]),
                ),
            ],
        ),
        (
            "delete the input row",
            |wb| {
                wb.engine_mut().delete_rows("Sheet1", 1, 1).unwrap();
            },
            vec![
                (
                    "C2",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "C2"),
                        ("r1", "A1"),
                        ("del1", "1"),
                    ]),
                ),
                (
                    "E2",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "E2:F3"),
                        ("dt2D", "0"),
                        ("dtr", "0"),
                        ("r1", "A1"),
                        ("del1", "1"),
                    ]),
                ),
                (
                    "C7",
                    attrs(&[
                        ("t", "dataTable"),
                        ("ref", "C7:D8"),
                        ("dt2D", "1"),
                        ("r1", "B1"),
                        ("r2", "A1"),
                        ("del1", "1"),
                        ("del2", "1"),
                    ]),
                ),
            ],
        ),
    ];
    for (name, edit, expected) in edits {
        for config in [WorkbookConfig::interactive(), WorkbookConfig::ephemeral()] {
            let mut wb = open(&tables_for_structural_edits(), config);
            wb.evaluate_all().unwrap();
            edit(&mut wb);
            wb.evaluate_all().unwrap();
            let exported = wb.to_xlsx_bytes().unwrap();
            let xml = sheet_xml(&exported);
            let anchors = data_table_anchors(&xml);
            let mut expected: Vec<_> = expected
                .iter()
                .map(|(cell, f)| ((*cell).to_owned(), f.clone()))
                .collect();
            expected.sort();
            assert_eq!(anchors, expected, "{name}");

            // The export reloads, and recalculating it reproduces the values
            // and formulas the edited workbook wrote.
            let adapter = NativeXlsxAdapter::open_bytes(exported.clone()).unwrap();
            let mut reopened = Workbook::from_reader(
                adapter,
                LoadStrategy::EagerAll,
                WorkbookConfig::interactive(),
            )
            .unwrap_or_else(|e| panic!("{name}: reopen failed: {e}"));
            reopened.evaluate_all().unwrap();
            let again = parse_sheet(&sheet_xml(&reopened.to_xlsx_bytes().unwrap()));
            let first = parse_sheet(&xml);
            for (cell, x) in &first.cells {
                let y = again.cell(cell);
                assert_eq!(
                    (&x.f, &x.formula, &x.v),
                    (&y.f, &y.formula, &y.v),
                    "{name}: {cell}"
                );
            }
            assert_eq!(first.cells.len(), again.cells.len(), "{name}");
        }
    }
}

#[test]
fn issue_684_the_data_table_function_is_internal_until_a_table_is_loaded() {
    let is_name = |value: &LiteralValue| matches!(value, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Name);

    // Typed into a workbook that has no data table, the name is unknown.
    let mut wb = Workbook::new_with_config(WorkbookConfig::interactive());
    wb.add_sheet("S").unwrap();
    wb.set_value("S", 1, 3, LiteralValue::Number(5.0)).unwrap();
    wb.set_formula("S", 1, 2, "=2*D1").unwrap();
    wb.set_formula("S", 1, 1, "=_FZ_XLSX_DATA_TABLE(B1,C1,D1)")
        .unwrap();
    wb.set_formula(
        "S",
        2,
        1,
        "=_FZ_XLSX_DATA_TABLE(B1,C1,D1)+_FZ_XLSX_DATA_TABLE(B1,C1,D1)",
    )
    .unwrap();
    wb.evaluate_all().unwrap();
    for row in [1, 2] {
        let value = wb.get_value("S", row, 1).unwrap();
        assert!(is_name(&value), "row {row}: {value:?}");
    }

    // So is ordinary formula text in a file that has no data table.
    let bytes = pack(&without_metadata(package(
        "A1:D3",
        concat!(
            r#"<row r="1"><c r="A1"><v>1</v></c><c r="B1"><f>_FZ_XLSX_DATA_TABLE(C2,B3,A1)</f><v>7</v></c></row>"#,
            r#"<row r="2"><c r="C2"><f>2*A1</f><v>2</v></c></row>"#,
            r#"<row r="3"><c r="B3"><v>3</v></c></row>"#,
        ),
        "",
    )));
    for config in [WorkbookConfig::interactive(), WorkbookConfig::ephemeral()] {
        let mut wb = open(&bytes, config);
        let value = evaluate(&mut wb, "B1");
        assert!(is_name(&value), "{value:?}");
    }

    // In a workbook with a table, typed text is still not a data table: only
    // the cells the loader installed evaluate (#TBD, draft 48). Two calls on
    // their own cell used to start 2^32 trials.
    let bytes = pack(&without_metadata(package(
        "A1:D3",
        concat!(
            r#"<row r="1"><c r="A1"><v>1</v></c></row>"#,
            r#"<row r="2"><c r="C2"><f>2*A1</f><v>99</v></c></row>"#,
            r#"<row r="3"><c r="B3"><v>3</v></c><c r="C3"><f t="dataTable" ref="C3" r1="A1"/><v>99</v></c></row>"#,
        ),
        "",
    )));
    let mut wb = open(&bytes, WorkbookConfig::interactive());
    wb.set_formula("Sheet1", 6, 1, "=A7+1").unwrap();
    wb.set_formula(
        "Sheet1",
        7,
        1,
        "=_FZ_XLSX_DATA_TABLE(A6,B3,A1)+_FZ_XLSX_DATA_TABLE(A6,B3,A1)",
    )
    .unwrap();
    let started = std::time::Instant::now();
    wb.evaluate_all().unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "ran {:?}",
        started.elapsed()
    );
    assert_eq!(evaluate(&mut wb, "C3"), LiteralValue::Number(6.0));
    assert!(matches!(
        wb.get_value("Sheet1", 7, 1),
        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Name
    ));
}

fn is_name_error(value: &LiteralValue) -> bool {
    matches!(value, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Name)
}

/// One-cell column table at C3 (r1=A1) and a 2x2 column table at E3:F4
/// (r1=A1) with model cells C2, E2 and F2.
fn two_tables() -> Vec<u8> {
    pack(&without_metadata(package(
        "A1:H6",
        concat!(
            r#"<row r="1"><c r="A1"><v>1</v></c></row>"#,
            r#"<row r="2"><c r="C2"><f>2*A1</f><v>99</v></c><c r="E2"><f>A1*10</f></c><c r="F2"><f>A1*100</f></c></row>"#,
            r#"<row r="3"><c r="B3"><v>3</v></c><c r="C3"><f t="dataTable" ref="C3" r1="A1"/><v>99</v></c><c r="D3"><f>C3</f><v>99</v></c>"#,
            r#"<c r="E3"><f t="dataTable" ref="E3:F4" dt2D="0" dtr="0" r1="A1"/><v>99</v></c><c r="F3"><v>99</v></c></row>"#,
            r#"<row r="4"><c r="D4"><v>4</v></c><c r="E4"><v>99</v></c><c r="F4"><v>99</v></c></row>"#,
        ),
        "",
    )))
}

fn formula(wb: &Workbook, cell: &str) -> String {
    let (row, col, _, _) = parse_a1_1based(cell).unwrap();
    wb.get_formula("Sheet1", row, col).unwrap()
}

/// A data-table cell's `get_formula` text parses, and writing it back to the
/// same cell keeps the data table (in the workbook and in the export). The
/// same text copied to another cell is an ordinary `#NAME?` formula, and the
/// export opens (#TBD, drafts 47 and 48).
#[test]
fn data_table_formula_text_round_trips() {
    let mut logged = WorkbookConfig::interactive();
    logged.enable_changelog = true;
    for config in [
        WorkbookConfig::interactive(),
        WorkbookConfig::ephemeral(),
        logged,
    ] {
        let changelog = config.enable_changelog;
        let mut wb = open(&two_tables(), config);
        assert_eq!(evaluate(&mut wb, "C3"), LiteralValue::Number(6.0));
        let shown = [formula(&wb, "C3"), formula(&wb, "E3"), formula(&wb, "F3")];
        for text in &shown {
            assert!(text.starts_with("=_FZ_XLSX_DATA_TABLE("), "{text}");
            formualizer_parse::parser::parse(text).unwrap();
        }

        wb.set_formula("Sheet1", 3, 3, &shown[0]).unwrap();
        wb.set_formulas("Sheet1", 3, 5, &[vec![shown[1].clone(), shown[2].clone()]])
            .unwrap();
        wb.set_formula("Sheet1", 1, 8, &shown[0]).unwrap();
        let f4 = formula(&wb, "F4");
        let cell = |text: &str| formualizer_workbook::CellData {
            value: None,
            formula: Some(text.to_owned()),
            style: None,
        };
        wb.write_range(
            "Sheet1",
            (4, 5),
            [((4, 5), cell(&formula(&wb, "E4"))), ((4, 6), cell(&f4))].into(),
        )
        .unwrap();
        wb.action("write back", |action| {
            action.set_formula("Sheet1", 4, 6, &f4)
        })
        .unwrap();
        assert_eq!(formula(&wb, "C3"), shown[0]);
        assert_eq!(evaluate(&mut wb, "C3"), LiteralValue::Number(6.0));
        assert_eq!(evaluate(&mut wb, "E3"), LiteralValue::Number(60.0));
        assert_eq!(evaluate(&mut wb, "F3"), LiteralValue::Number(600.0));
        assert_eq!(evaluate(&mut wb, "E4"), LiteralValue::Number(40.0));
        assert_eq!(evaluate(&mut wb, "F4"), LiteralValue::Number(400.0));
        let other = evaluate(&mut wb, "H1");
        assert!(is_name_error(&other), "H1: {other:?}");
        if changelog {
            // Undo and redo of the write-back keep the data table too.
            wb.undo().unwrap();
            wb.undo().unwrap();
            assert_eq!(evaluate(&mut wb, "F4"), LiteralValue::Number(400.0));
            wb.redo().unwrap();
            wb.redo().unwrap();
            assert_eq!(evaluate(&mut wb, "F4"), LiteralValue::Number(400.0));
            assert_eq!(evaluate(&mut wb, "E3"), LiteralValue::Number(60.0));
            assert_eq!(evaluate(&mut wb, "C3"), LiteralValue::Number(6.0));
        }

        let exported = wb.to_xlsx_bytes().unwrap();
        let xml = sheet_xml(&exported);
        assert_eq!(xml.matches(r#"t="dataTable""#).count(), 2, "{xml}");
        assert!(!xml.contains("#ERROR!") && !xml.contains("#XLSX"), "{xml}");
        let sheet = parse_sheet(&xml);
        assert!(sheet.cell("H1").formula.starts_with("_FZ_XLSX_DATA_TABLE("));
        assert!(
            sheet
                .cell("H1")
                .f
                .as_ref()
                .is_none_or(|f| !f.contains_key("t"))
        );

        let mut reopened = open(&exported, WorkbookConfig::interactive());
        reopened
            .set_value("Sheet1", 3, 2, LiteralValue::Number(5.0))
            .unwrap();
        assert_eq!(evaluate(&mut reopened, "C3"), LiteralValue::Number(10.0));
        assert_eq!(evaluate(&mut reopened, "E3"), LiteralValue::Number(100.0));
        let other = evaluate(&mut reopened, "H1");
        assert!(is_name_error(&other), "reopened H1: {other:?}");
    }
}

/// The writer decides from the stored call, not from formula text (#TBD,
/// draft 47). Typed call-shaped text, staged or built, in a workbook with or
/// without a table, is written as the ordinary formula it is, so it is
/// `#NAME?` after reload as it was before.
#[test]
fn typed_call_text_is_not_exported_as_a_data_table() {
    let anchor = r#"=_FZ_XLSX_DATA_TABLE($C$2,$B$3,A1,"C3","","","A1","","","","")"#;
    let member = "=_FZ_XLSX_DATA_TABLE($C$2,$B$3,A1)";
    let model = |wb: &mut Workbook| {
        wb.set_value("Sheet1", 1, 1, LiteralValue::Number(1.0))
            .unwrap();
        wb.set_formula("Sheet1", 2, 3, "=2*A1").unwrap();
        wb.set_value("Sheet1", 3, 2, LiteralValue::Number(3.0))
            .unwrap();
    };
    for config in [WorkbookConfig::interactive(), WorkbookConfig::ephemeral()] {
        for evaluate_first in [false, true] {
            // No table: the typed anchor at C3 and a member-shaped call at D5.
            let mut wb = Workbook::new_with_config(config.clone());
            wb.add_sheet("Sheet1").unwrap();
            model(&mut wb);
            wb.set_formula("Sheet1", 3, 3, anchor).unwrap();
            wb.set_formula("Sheet1", 5, 4, member).unwrap();
            // A table workbook: the same texts next to a loaded table.
            let mut with_table = open(&two_tables(), config.clone());
            with_table.set_formula("Sheet1", 8, 3, anchor).unwrap();
            with_table.set_formula("Sheet1", 9, 4, member).unwrap();
            for (wb, cells, tables) in [
                (&mut wb, ["C3", "D5"], 0),
                (&mut with_table, ["C8", "D9"], 2),
            ] {
                if evaluate_first {
                    wb.evaluate_all().unwrap();
                }
                let exported = wb.to_xlsx_bytes().unwrap();
                let xml = sheet_xml(&exported);
                assert_eq!(xml.matches(r#"t="dataTable""#).count(), tables, "{xml}");
                let sheet = parse_sheet(&xml);
                for cell in cells {
                    assert!(
                        sheet.cell(cell).formula.starts_with("_FZ_XLSX_DATA_TABLE("),
                        "{cell}: {xml}"
                    );
                }
                let mut reopened = open(&exported, WorkbookConfig::interactive());
                for cell in cells {
                    let value = evaluate(&mut reopened, cell);
                    assert!(is_name_error(&value), "reopened {cell}: {value:?}");
                }
            }
        }
    }
}

/// A typed call is `#NAME?` in a workbook that loaded a data table too, and
/// only the loaded cells evaluate as tables (#TBD, draft 48). A chain of typed
/// calls that each call the previous cell twice used to start 2^n trials.
#[test]
fn typed_call_is_name_error_in_a_workbook_with_a_table() {
    for mut config in [WorkbookConfig::interactive(), WorkbookConfig::ephemeral()] {
        config.eval.evaluation_budgets.deadline.max_elapsed =
            Some(std::time::Duration::from_secs(10));
        let mut wb = open(&two_tables(), config);
        wb.set_value("Sheet1", 3, 8, LiteralValue::Number(100.0))
            .unwrap();
        wb.set_formula("Sheet1", 2, 8, "=_FZ_XLSX_DATA_TABLE(C2,H3,A1)")
            .unwrap();
        wb.set_formula("Sheet1", 1, 10, "=2*A1").unwrap();
        for row in 2..=24 {
            let previous = row - 1;
            wb.set_formula(
                "Sheet1",
                row,
                10,
                &format!(
                    "=_FZ_XLSX_DATA_TABLE(J{previous},B3,A1)+_FZ_XLSX_DATA_TABLE(J{previous},B3,A1)"
                ),
            )
            .unwrap();
        }
        let started = std::time::Instant::now();
        let result = wb.evaluate_all();
        assert!(
            result.is_ok() && started.elapsed() < std::time::Duration::from_secs(5),
            "ran {:?}: {result:?}",
            started.elapsed()
        );
        for cell in ["H2", "J2", "J24"] {
            let value = evaluate(&mut wb, cell);
            assert!(is_name_error(&value), "{cell}: {value:?}");
        }
        assert_eq!(evaluate(&mut wb, "C3"), LiteralValue::Number(6.0));
        assert_eq!(evaluate(&mut wb, "F4"), LiteralValue::Number(400.0));
        assert_eq!(evaluate(&mut wb, "J1"), LiteralValue::Number(2.0));
    }
}

/// Regression guard (passes before and after): a loaded table whose model
/// reads its own results is still `#CIRC!` at once (#693's check), now that
/// only loaded cells evaluate as tables.
#[test]
fn loaded_table_reading_its_own_results_is_still_circ() {
    let bytes = pack(&without_metadata(package(
        "A1:C4",
        concat!(
            r#"<row r="1"><c r="A1"><v>1</v></c></row>"#,
            r#"<row r="2"><c r="C2"><f>A1+SUM(C3:C4)+SUM(C3:C4)</f><v>0</v></c></row>"#,
            r#"<row r="3"><c r="B3"><v>3</v></c><c r="C3"><f t="dataTable" ref="C3:C4" r1="A1"/><v>0</v></c></row>"#,
            r#"<row r="4"><c r="B4"><v>4</v></c><c r="C4"><v>0</v></c></row>"#,
        ),
        "",
    )));
    let mut wb = open(&bytes, WorkbookConfig::interactive());
    let started = std::time::Instant::now();
    wb.evaluate_all().unwrap();
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    for cell in ["C3", "C4"] {
        let value = evaluate(&mut wb, cell);
        assert!(
            matches!(&value, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Circ),
            "{cell}: {value:?}"
        );
    }
}

#[test]
fn trial_sumif_widens_past_the_substituted_range() {
    fn book(input: i32) -> Workbook {
        let rows = format!(
            r#"<row r="1"><c r="A1"><v>1</v></c><c r="B1"><v>1</v></c><c r="C1"><v>1</v></c><c r="D1"><v>{input}</v></c><c r="E1"><v>2</v></c><c r="F1"><v>7</v></c></row>
               <row r="2"><c r="H2"><f>SUMIF(A1:C1,"&gt;0",D1:E1)</f></c></row>
               <row r="3"><c r="G3"><v>5</v></c><c r="H3"><f t="dataTable" ref="H3" r1="D1"/><v>99</v></c></row>"#
        );
        open(
            &pack(&without_metadata(package("A1:H3", &rows, ""))),
            WorkbookConfig::interactive(),
        )
    }

    // SUMIF extends D1:E1 by one column to match A1:C1. Even a trial
    // that patched D1 must still see the value in F1.
    let control = evaluate(&mut book(5), "H2");
    assert_eq!(control, LiteralValue::Number(14.0));
    let mut wb = book(1);
    assert_eq!(evaluate(&mut wb, "H3"), control);
    assert_eq!(evaluate(&mut wb, "H2"), LiteralValue::Number(10.0));
    assert_eq!(evaluate(&mut wb, "D1"), LiteralValue::Number(1.0));
}

#[test]
fn nested_trials_keep_their_own_range_inputs() {
    let parts = without_metadata(package(
        "A1:H4",
        concat!(
            r#"<row r="1"><c r="A1"><v>1</v></c><c r="B1"><v>2</v></c><c r="C1"><v>3</v></c><c r="D1"><v>4</v></c></row>"#,
            r#"<row r="2"><c r="E2"><f>SUM(A1:B1)+SUM(C1:D1)+SUM(Pair)</f></c><c r="H2"><f>SUM(E3:E4)+SUM(A1:B1)</f></c></row>"#,
            r#"<row r="3"><c r="D3"><v>5</v></c><c r="E3"><f t="dataTable" ref="E3:E4" r1="A1"/><v>0</v></c><c r="G3"><v>11</v></c><c r="H3"><f t="dataTable" ref="H3:H4" r1="B1"/><v>0</v></c></row>"#,
            r#"<row r="4"><c r="D4"><v>7</v></c><c r="E4"><v>0</v></c><c r="G4"><v>13</v></c><c r="H4"><v>0</v></c></row>"#,
        ),
        "",
    ));
    let bytes = pack(&source_xlsx::edit(
        parts,
        "xl/workbook.xml",
        "</workbook>",
        r#"<definedNames><definedName name="Pair">Sheet1!$A$1:$B$1</definedName></definedNames></workbook>"#,
    ));
    for parallel in [false, true] {
        let mut config = WorkbookConfig::interactive();
        config.eval.enable_parallel = parallel;
        let mut wb = open(&bytes, config);
        for change in [0., 3.] {
            if change != 0. {
                wb.set_value("Sheet1", 3, 4, LiteralValue::Number(5. + change))
                    .unwrap();
            }
            wb.evaluate_all().unwrap();
            for (cell, value) in [
                ("H3", 94. + 2. * change),
                ("H4", 104. + 2. * change),
                ("H2", 49. + 2. * change),
                ("E3", 21. + 2. * change),
                ("E4", 25.),
                ("E2", 13.),
                ("A1", 1.),
                ("B1", 2.),
            ] {
                assert_eq!(
                    evaluate(&mut wb, cell),
                    LiteralValue::Number(value),
                    "{cell}"
                );
            }
        }
    }
}
