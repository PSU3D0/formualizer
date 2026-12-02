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

    // In a workbook with a table, a formula that names its own cell as the
    // header is circular at once. Two calls used to start 2^32 trials.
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
        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Circ
    ));
}
