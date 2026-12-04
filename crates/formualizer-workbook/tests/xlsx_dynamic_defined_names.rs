#![cfg(feature = "xlsx-recalc")]

#[path = "support/source_xlsx.rs"]
mod source_xlsx;

use formualizer_workbook::{
    LiteralValue, LoadStrategy, NativeXlsxAdapter, SpreadsheetReader, Workbook, WorkbookConfig,
    recalculate_xlsx_bytes,
};
use source_xlsx::{MAIN, TYPES, WB_RELS, Ws, book, edit, formula, num, pack, unpack, value_at};

const SCENARIOS: &str = "TRANSPOSE(OFFSET(Data!$A$1,0,0,COUNTIF(Data!$B$1:$B$3,1),1))";

fn scenarios_xlsx() -> Vec<u8> {
    book(
        &[
            Ws::new(
                "Summary",
                vec![formula("A1", "SUM(Scenarios)"), formula("A2", "Scenarios")],
            ),
            Ws::new(
                "Data",
                vec![
                    num("A1", 10.0),
                    formula("A2", "D2*2"),
                    num("A3", 30.0),
                    num("B1", 1.0),
                    num("B2", 1.0),
                    num("B3", 0.0),
                    formula("D1", "SUM(Scenarios)"),
                    num("D2", 10.0),
                ],
            ),
        ],
        &format!(
            r#"<definedName name="Scenarios">{SCENARIOS}</definedName>
               <definedName name="Scenarios" localSheetId="1">COUNTIF($B$1:$B$3,0)</definedName>"#
        ),
    )
}

fn load_scenarios() -> Workbook {
    Workbook::from_reader(
        NativeXlsxAdapter::open_bytes(scenarios_xlsx()).unwrap(),
        LoadStrategy::EagerAll,
        WorkbookConfig::interactive(),
    )
    .unwrap()
}

#[test]
fn imported_dynamic_name_resolves_in_a_scalar_consumer() {
    let mut wb = load_scenarios();
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.get_value("Summary", 1, 1),
        Some(LiteralValue::Number(30.0))
    );
    assert_eq!(wb.get_value("Data", 1, 4), Some(LiteralValue::Number(1.0)));
    assert!(wb.name_import_diagnostics().is_empty());
}

#[test]
fn imported_dynamic_name_spills_the_same_array_as_the_direct_formula() {
    let mut wb = load_scenarios();
    // Use modern worksheet formulas for the comparison, so legacy XLSX
    // implicit intersection cannot scalarize either spill.
    wb.set_formula("Summary", 3, 1, "=Scenarios").unwrap();
    wb.set_formula("Summary", 4, 1, &format!("={SCENARIOS}"))
        .unwrap();
    wb.evaluate_all().unwrap();
    for (col, expected) in [(1, 10.0), (2, 20.0)] {
        let expected = Some(LiteralValue::Number(expected));
        assert_eq!(wb.get_value("Summary", 4, col), expected, "direct formula");
        assert_eq!(wb.get_value("Summary", 3, col), expected, "defined name");
    }
}

#[test]
fn imported_dynamic_name_recalculates_after_target_and_criteria_edits() {
    let mut wb = load_scenarios();
    wb.set_formula("Summary", 3, 1, "=Scenarios").unwrap();
    wb.evaluate_all().unwrap();

    // D2 changes an OFFSET result cell that is not referenced in the name AST.
    wb.set_value("Data", 2, 4, LiteralValue::Number(12.0))
        .unwrap();
    assert_eq!(
        wb.evaluate_cell("Summary", 1, 1).unwrap(),
        LiteralValue::Number(34.0)
    );

    // The COUNTIF edit resizes the named array and its spill.
    wb.set_value("Data", 3, 2, LiteralValue::Number(1.0))
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.get_value("Summary", 1, 1),
        Some(LiteralValue::Number(64.0))
    );
    assert_eq!(
        wb.get_value("Summary", 3, 3),
        Some(LiteralValue::Number(30.0))
    );
    assert_eq!(wb.get_value("Data", 1, 4), Some(LiteralValue::Number(0.0)));
}

#[test]
fn source_recalculation_caches_imported_dynamic_names() {
    let output = recalculate_xlsx_bytes(&scenarios_xlsx(), Default::default()).unwrap();
    for (sheet, cell, expected) in [
        (1, "A1", "30"),
        (1, "A2", "10"),
        (1, "B2", "20"),
        (2, "D1", "1"),
    ] {
        assert_eq!(
            value_at(&output.bytes, sheet, cell).as_deref(),
            Some(expected),
            "{cell}"
        );
    }
}

/// `Summary` and `Data` (sheetId 2: A1=10, A2=20, B1=1) with `definitions`
/// and `Data!C2 = reader`. With `legacy`, `xl/calcChain.xml` lists Data!C2:
/// Excel calculated it as a pre-dynamic-array formula, which intersects a
/// multi-cell reference with its own row.
fn data_reader_xlsx(definitions: &[(&str, &str)], reader: &str, legacy: bool) -> Vec<u8> {
    let names: String = definitions
        .iter()
        .map(|(name, text)| format!("<definedName name=\"{name}\">{text}</definedName>"))
        .collect();
    data_reader_with_names(&names, reader, legacy)
}

fn data_reader_with_names(names: &str, reader: &str, legacy: bool) -> Vec<u8> {
    let bytes = book(
        &[
            Ws::new("Summary", vec![num("A1", 1.0)]),
            Ws::new(
                "Data",
                vec![
                    num("A1", 10.0),
                    num("A2", 20.0),
                    num("B1", 1.0),
                    num("B2", 1.0),
                    formula("C2", reader),
                ],
            ),
        ],
        names,
    );
    if !legacy {
        return bytes;
    }
    let mut parts = unpack(&bytes);
    parts.insert(
        "xl/calcChain.xml".into(),
        format!("<calcChain xmlns=\"{MAIN}\"><c r=\"C2\" i=\"2\"/></calcChain>"),
    );
    let parts = edit(
        parts,
        WB_RELS,
        "</Relationships>",
        "<Relationship Id=\"rIdChain\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/calcChain\" Target=\"calcChain.xml\"/></Relationships>",
    );
    let parts = edit(
        parts,
        TYPES,
        "</Types>",
        "<Override PartName=\"/xl/calcChain.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.calcChain+xml\"/></Types>",
    );
    pack(&parts)
}

#[test]
fn unused_alias_to_a_shadowing_range_does_not_prevent_recalculation() {
    let bytes = data_reader_with_names(
        r#"<definedName name="Pick">Inner</definedName>
           <definedName name="Inner">7</definedName>
           <definedName name="Inner" localSheetId="0">Data!$A$1:$A$2</definedName>"#,
        "1",
        true,
    );
    let out = recalculate_xlsx_bytes(&bytes, Default::default()).unwrap();
    assert_eq!(value_at(&out.bytes, 2, "C2").as_deref(), Some("1"));
}

#[test]
fn previously_supported_scalar_names_still_recalculate() {
    for (definition, expected) in [
        ("IF(TRUE,7,Data!$A$1:$A$2)", "7"),
        ("IF(TRUE,Data!$A$2:$A$2,0)", "20"),
    ] {
        let bytes = data_reader_xlsx(&[("Pick", definition)], "Pick", true);
        let out = recalculate_xlsx_bytes(&bytes, Default::default())
            .unwrap_or_else(|e| panic!("{definition}: {e}"));
        assert_eq!(value_at(&out.bytes, 2, "C2").as_deref(), Some(expected));
    }
}

#[test]
fn legacy_readers_of_names_consuming_offset_values_recalculate() {
    for (definitions, expected) in [
        (vec![("Total", "SUM(OFFSET(Data!$A$1,0,0,2,1))")], "30"),
        (
            vec![("Total", "IF(Data!$B$1=1,SUM(OFFSET(Data!$A$1,0,0,2,1)),0)")],
            "30",
        ),
        (
            vec![
                ("Total", "Inner"),
                ("Inner", "SUM(OFFSET(Data!$A$1,0,0,2,1))"),
            ],
            "30",
        ),
        (
            vec![(
                "Total",
                "SUM(TRANSPOSE(OFFSET(Data!$A$1,0,0,COUNTIF(Data!$B$1:$B$2,1),1)))",
            )],
            "30",
        ),
        (
            vec![("Total", "SUM(IF(Data!$B$1=1,OFFSET(Data!$A$1,0,0,2,1),0))")],
            "30",
        ),
    ] {
        let bytes = data_reader_xlsx(&definitions, "Total", true);
        let out = recalculate_xlsx_bytes(&bytes, Default::default())
            .unwrap_or_else(|e| panic!("{definitions:?}: {e}"));
        assert_eq!(
            value_at(&out.bytes, 2, "C2").as_deref(),
            Some(expected),
            "{definitions:?}"
        );
    }
}

#[test]
fn range_with_a_sheet_qualified_end_is_grounded() {
    // Excel writes `Data!$B$1:'Data'!$B$3`, which parses as a range operator.
    let bytes = book(
        &[
            Ws::new("Summary", vec![formula("A1", "SUM(Scenarios)")]),
            Ws::new(
                "Data",
                vec![
                    num("A1", 10.0),
                    num("A2", 20.0),
                    num("B1", 1.0),
                    num("B2", 1.0),
                ],
            ),
        ],
        r#"<definedName name="Scenarios">TRANSPOSE(OFFSET(Data!$A$1,0,0,1,COUNTIF(Data!$B$1:'Data'!$B$3,"&gt;0")))</definedName>"#,
    );
    let mut wb = Workbook::from_reader(
        NativeXlsxAdapter::open_bytes(bytes).unwrap(),
        LoadStrategy::EagerAll,
        WorkbookConfig::interactive(),
    )
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.get_value("Summary", 1, 1),
        Some(LiteralValue::Number(11.0))
    );
}

#[test]
fn reversed_mixed_flag_range_ends_keep_their_own_anchors() {
    // Data!A1:E5 holds distinct powers of two, so each sum identifies its cells.
    let data = (0..25)
        .map(|i| {
            let cell = format!("{}{}", (b'A' + (i % 5) as u8) as char, i / 5 + 1);
            num(&cell, f64::from(1u32 << i))
        })
        .collect();
    let bytes = book(
        &[
            Ws::new("Summary", vec![formula("C2", "Pick")]),
            Ws::new("Data", data),
        ],
        r#"<definedName name="Pick">SUM(Data!$A2:Data!A$1)</definedName>"#,
    );
    let mut wb = Workbook::from_reader(
        NativeXlsxAdapter::open_bytes(bytes).unwrap(),
        LoadStrategy::EagerAll,
        WorkbookConfig::interactive(),
    )
    .unwrap();
    wb.evaluate_all().unwrap();
    // From Summary!C2 the ends rebase to `$A3` and `C$1`: the box Data!A1:C3.
    assert_eq!(
        wb.get_value("Summary", 2, 3),
        Some(LiteralValue::Number(7399.0))
    );
    assert!(wb.name_import_diagnostics().is_empty());
}

#[test]
fn doubly_qualified_ranges_match_the_plain_spelling() {
    for (definition, expected) in [
        // A bare range name intersects a legacy reader's row.
        ("Data!$A$1:Data!$A$2", "20"),
        ("Data!$A$1:$A$2", "20"),
        ("SUM(OFFSET(Data!$A$1:Data!$A$2,0,1))", "2"),
        ("SUM(OFFSET(Data!$A$1:$A$2,0,1))", "2"),
    ] {
        let bytes = data_reader_xlsx(&[("Pick", definition)], "Pick", true);
        let out = recalculate_xlsx_bytes(&bytes, Default::default())
            .unwrap_or_else(|e| panic!("{definition}: {e}"));
        assert_eq!(
            value_at(&out.bytes, 2, "C2").as_deref(),
            Some(expected),
            "{definition}"
        );
    }
}
