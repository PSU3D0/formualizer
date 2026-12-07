#![cfg(feature = "xlsx-recalc")]

//! End-to-end tests for:
//! 1. `#571` Native XLSX `xl/tables/*.xml` import, structured-reference evaluation,
//!    and `to_xlsx_bytes()` round-trip preservation.
//! 2. Native XLSX `<row hidden="1">` row visibility hydration in both `in_memory`
//!    (`NativeXlsxAdapter`) and `recalculate_xlsx_bytes`.

mod support {
    pub mod source_xlsx;
}

use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_workbook::{
    LoadStrategy, NativeXlsxAdapter, SpreadsheetReader, Workbook, WorkbookConfig,
    XlsxRecalculateOptions, recalculate_xlsx_bytes,
};
use support::source_xlsx::*;

fn load_native(bytes: Vec<u8>) -> Workbook {
    let adapter = NativeXlsxAdapter::open_bytes(bytes).expect("open native xlsx");
    Workbook::from_reader(
        adapter,
        LoadStrategy::EagerAll,
        WorkbookConfig::interactive(),
    )
    .expect("load native workbook")
}

fn assert_num_close(actual: Option<LiteralValue>, expected: f64, label: &str) {
    match actual {
        Some(LiteralValue::Number(n)) => {
            assert!(
                (n - expected).abs() < 1e-9,
                "{label}: expected {expected}, got {n}"
            );
        }
        Some(LiteralValue::Int(i)) => {
            assert!(
                ((i as f64) - expected).abs() < 1e-9,
                "{label}: expected {expected}, got {i}"
            );
        }
        other => panic!("{label}: expected numeric {expected}, got {other:?}"),
    }
}

fn assert_recalc_num_close(bytes: &[u8], sheet_num: usize, cell: &str, expected: f64, label: &str) {
    let raw = value_at(bytes, sheet_num, cell)
        .unwrap_or_else(|| panic!("{label}: missing value at sheet{sheet_num}!{cell}"));
    let got: f64 = raw
        .parse()
        .unwrap_or_else(|e| panic!("{label}: non-numeric {raw:?} at {cell}: {e}"));
    assert!(
        (got - expected).abs() < 1e-9,
        "{label}: expected {expected}, got {got}"
    );
}

#[test]
fn calculated_column_demand_and_formula_text_survive_xlsx_roundtrip() {
    const FORMULA: &str = "Data[[#This Row],[Key]]*2+1";
    let bytes = book(
        &[Ws::new(
            "Sheet1",
            vec![
                text("A1", "Key"),
                text("B1", "Calc"),
                text("C1", "Sibling"),
                formula("A2", "2+1"),
                formula("B2", FORMULA),
                formula("C2", FORMULA),
                num("A3", 5.0),
                formula("B3", FORMULA),
                formula("C3", FORMULA),
                formula("D2", "FORMULATEXT(B2)"),
            ],
        )
        .table(table_xml(
            1,
            "Data",
            "A1:C3",
            &["Key", "Calc", "Sibling"],
            false,
        ))],
        "",
    );
    let mut wb = load_native(bytes);
    wb.evaluate_cell("Sheet1", 2, 2).unwrap();
    assert_num_close(wb.get_value("Sheet1", 2, 2), 7.0, "requested B2");
    assert_num_close(wb.get_value("Sheet1", 2, 1), 3.0, "precedent A2");
    for (row, col) in [(2, 3), (3, 2), (3, 3)] {
        assert_eq!(wb.get_value("Sheet1", row, col), None);
    }
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.get_value("Sheet1", 2, 4),
        Some(LiteralValue::Text("=Data[[@],[Key]]*2+1".into()))
    );
    let exported = wb.to_xlsx_bytes().unwrap();
    let sheet = parse_sheet(&sheet_xml(&exported));
    for cell in ["B2", "B3", "C2", "C3"] {
        // Native export uses the same canonical structured-reference spelling as FORMULATEXT.
        assert_eq!(
            sheet.cell(cell).formula.replace(' ', ""),
            "Data[[@],[Key]]*2+1"
        );
    }
    let mut restored = load_native(exported);
    restored.evaluate_all().unwrap();
    assert_num_close(restored.get_value("Sheet1", 3, 3), 11.0, "restored C3");
}

#[test]
fn issue_571_native_xlsx_loads_tables_and_evaluates_structured_references() {
    // Exact reproduction from #571: Cdlac table in A1:B2 with SUMIFS, SUM, ROWS, and #This Row.
    let bytes = book(
        &[Ws::new(
            "Sheet1",
            vec![
                text("A1", "Quantity"),
                text("B1", "iAMI"),
                num("A2", 32.0),
                num("B2", 0.3),
                formula("C1", r#"SUMIFS(Cdlac[Quantity],Cdlac[iAMI],"<=1")"#),
                formula("C2", "SUM(Cdlac[Quantity])"),
                formula("D2", "Cdlac[[#This Row],[Quantity]]"),
                formula("E1", "ROWS(Cdlac[#Data])"),
            ],
        )
        .table(table_xml(1, "Cdlac", "A1:B2", &["Quantity", "iAMI"], false))],
        "",
    );

    // 1. Native in-memory load
    let mut wb = load_native(bytes.clone());
    let tables = wb.tables();
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].name, "Cdlac");
    assert_eq!(tables[0].sheet, "Sheet1");
    assert_eq!(tables[0].headers, vec!["Quantity", "iAMI"]);
    wb.evaluate_all().unwrap();
    assert_num_close(wb.get_value("Sheet1", 1, 3), 32.0, "C1 SUMIFS");
    assert_num_close(wb.get_value("Sheet1", 2, 3), 32.0, "C2 SUM");
    assert_num_close(
        wb.get_value("Sheet1", 2, 4),
        32.0,
        "D2 #This Row outside cols",
    );
    assert_num_close(wb.get_value("Sheet1", 1, 5), 1.0, "E1 ROWS");

    // 2. recalc_xlsx also handles named #This Row on same-sheet data row outside table columns
    let out = recalculate_xlsx_bytes(&bytes, XlsxRecalculateOptions::default()).unwrap();
    assert_recalc_num_close(&out.bytes, 1, "C1", 32.0, "recalc C1");
    assert_recalc_num_close(&out.bytes, 1, "C2", 32.0, "recalc C2");
    assert_recalc_num_close(&out.bytes, 1, "D2", 32.0, "recalc D2");
    assert_recalc_num_close(&out.bytes, 1, "E1", 1.0, "recalc E1");
}

#[test]
fn native_xlsx_two_tables_escaped_headers_spans_and_hidden_table_row_in_both_modes() {
    // Mirrors D07_tables_names + P02_pareto_ops_reporting:
    // - Sales (A1:D5) with totalsRowFunction="sum" on input & formula cols,
    //   named #This Row inside & outside table cols, reversed spans, #Headers/#Totals/#All/#Data
    // - Inventory (A15:C19) with bracket-escaped header `SKU [Code]` and hidden row 17
    let sales_xml = format!(
        r#"<table xmlns="{MAIN}" id="1" name="Sales" displayName="Sales" ref="A1:D5" totalsRowCount="1"><autoFilter ref="A1:D4"/><tableColumns count="4"><tableColumn id="1" name="Item" totalsRowLabel="Total"/><tableColumn id="2" name="Qty" totalsRowFunction="sum"/><tableColumn id="3" name="Unit Cost" totalsRowFunction="average"/><tableColumn id="4" name="Amount" totalsRowFunction="sum"/></tableColumns></table>"#
    );
    let inv_xml = format!(
        r#"<table xmlns="{MAIN}" id="2" name="Inventory" displayName="Inventory" ref="A15:C19" totalsRowCount="1"><autoFilter ref="A15:C18"/><tableColumns count="3"><tableColumn id="1" name="SKU [Code]" totalsRowLabel="Total"/><tableColumn id="2" name="Stock" totalsRowFunction="sum"/><tableColumn id="3" name="Item Note" totalsRowFunction="count"/></tableColumns></table>"#
    );

    let ws = Ws::new(
        "SalesSheet",
        vec![
            // Sales table
            text("A1", "Item"),
            text("B1", "Qty"),
            text("C1", "Unit Cost"),
            text("D1", "Amount"),
            text("A2", "Widget"),
            num("B2", 5.0),
            num("C2", 20.0),
            formula(
                "D2",
                "Sales[[#This Row],[Qty]]*Sales[[#This Row],[Unit Cost]]",
            ),
            text("A3", "Gadget"),
            num("B3", 2.0),
            num("C3", 40.0),
            formula(
                "D3",
                "Sales[[#This Row],[Qty]]*Sales[[#This Row],[Unit Cost]]",
            ),
            text("A4", "Thing"),
            num("B4", 3.0),
            num("C4", 60.0),
            formula(
                "D4",
                "Sales[[#This Row],[Qty]]*Sales[[#This Row],[Unit Cost]]",
            ),
            text("A5", "Total"),
            formula("B5", "SUBTOTAL(109,Sales[Qty])"),
            formula("C5", "SUBTOTAL(101,Sales[Unit Cost])"),
            formula("D5", "SUBTOTAL(109,Sales[Amount])"),
            // Same-sheet #This Row probes outside table columns (valid data rows)
            formula("F2", "Sales[[#This Row],[Amount]]"),
            formula("F3", "Sales[[#This Row],[Unit Cost]]"),
            formula("F4", "Sales[[#This Row],[Qty]]"),
            formula("H2", "SUM(Sales[[#This Row],[Qty]:[Amount]])"),
            // Column spans, reversed spans, special items
            formula("G2", "SUM(Sales[Amount])"),
            formula("G3", "SUM(Sales[[Qty]:[Amount]])"),
            formula("G4", "SUM(Sales[[Amount]:[Qty]])"),
            formula("G5", "Sales[[#Totals],[Amount]]"),
            formula("G6", "Sales[[#Headers],[Unit Cost]]"),
            formula("G7", "COUNTA(Sales[#All])"),
            formula("G8", "COUNT(Sales[#Data])"),
            formula("G9", "ROWS(Sales[#Data])"),
            formula("G10", "SUM(Sales[#Data])"),
            formula("G11", "COUNTA(Sales[#Headers])"),
            // Inventory table (row 17 hidden!)
            text("A15", "SKU [Code]"),
            text("B15", "Stock"),
            text("C15", "Item Note"),
            text("A16", "A-1"),
            num("B16", 10.0),
            text("C16", "ok"),
            text("A17", "B-2"),
            num("B17", 25.0),
            text("C17", "hidden"),
            text("A18", "C-3"),
            num("B18", 15.0),
            text("C18", "ok"),
            text("A19", "Total"),
            formula("B19", "SUBTOTAL(109,Inventory[Stock])"),
            formula("C19", "SUBTOTAL(103,Inventory[Item Note])"),
            formula("E16", "COUNTA(Inventory[SKU '[Code']])"),
            formula("E17", "SUM(Inventory[Stock])"),
            formula("E18", "SUBTOTAL(9,Inventory[Stock])"),
        ],
    )
    .row_attr(17, r#"hidden="1""#)
    .table(sales_xml)
    .table(inv_xml);

    let bytes = book(&[ws], "");

    let expected_nums: &[(&str, u32, u32, f64)] = &[
        ("D2", 2, 4, 100.0),
        ("D3", 3, 4, 80.0),
        ("D4", 4, 4, 180.0),
        ("B5", 5, 2, 10.0),
        ("C5", 5, 3, 40.0),
        ("D5", 5, 4, 360.0),
        ("F2", 2, 6, 100.0),
        ("F3", 3, 6, 40.0),
        ("F4", 4, 6, 3.0),
        ("H2", 2, 8, 125.0),
        ("G2", 2, 7, 360.0),
        ("G3", 3, 7, 490.0),
        ("G4", 4, 7, 490.0),
        ("G5", 5, 7, 360.0),
        ("G7", 7, 7, 20.0),
        ("G8", 8, 7, 9.0),
        ("G9", 9, 7, 3.0),
        ("G10", 10, 7, 490.0),
        ("G11", 11, 7, 4.0),
        ("B19", 19, 2, 25.0), // excludes manually hidden row 17 (10+15)
        ("C19", 19, 3, 2.0),  // excludes manually hidden row 17 (2 visible notes)
        ("E16", 16, 5, 3.0),  // bracket-escaped header
        ("E17", 17, 5, 50.0), // SUM includes hidden row 17
        ("E18", 18, 5, 50.0), // SUBTOTAL(9) includes manually hidden row 17
    ];

    // 1. Native in_memory mode
    let mut wb = load_native(bytes.clone());
    assert_eq!(wb.tables().len(), 2);
    assert!(wb.is_row_hidden("SalesSheet", 17).unwrap());
    wb.evaluate_all().unwrap();
    for &(addr, r, c, exp) in expected_nums {
        assert_num_close(wb.get_value("SalesSheet", r, c), exp, addr);
    }
    assert_eq!(
        wb.get_value("SalesSheet", 6, 7),
        Some(LiteralValue::Text("Unit Cost".into()))
    );

    // 2. recalc_xlsx mode
    let out = recalculate_xlsx_bytes(&bytes, XlsxRecalculateOptions::default()).unwrap();
    for &(addr, _, _, exp) in expected_nums {
        assert_recalc_num_close(&out.bytes, 1, addr, exp, addr);
    }
    assert_eq!(value_at(&out.bytes, 1, "G6").as_deref(), Some("Unit Cost"));
}

#[test]
fn native_xlsx_row_visibility_subtotal_101_to_111_and_aggregate_options_0_to_7() {
    // Visibility sheet:
    //   Row 1: A1=10, B1=10
    //   Row 2: A2=20, B2=20
    //   Row 3 (hidden="1"): A3=30, B3=30
    //   Row 4: A4=40, B4=40
    //   Row 5 (hidden="true"): A5=50, B5=50
    //   Row 6: A6=SUBTOTAL(9,A1:A5) (=150), B6=1/0 (#DIV/0!)
    //   Row 7: B7=20
    let vis = Ws::new(
        "Visibility",
        vec![
            num("A1", 10.0),
            num("B1", 10.0),
            num("A2", 20.0),
            num("B2", 20.0),
            num("A3", 30.0),
            num("B3", 30.0),
            num("A4", 40.0),
            num("B4", 40.0),
            num("A5", 50.0),
            num("B5", 50.0),
            formula("A6", "SUBTOTAL(9,A1:A5)"),
            formula("B6", "1/0"),
            num("B7", 20.0),
        ],
    )
    .row_attr(3, r#"hidden="1""#)
    .row_attr(5, r#"hidden="true""#);

    // Visible rows in A1:A5 are [10, 20, 40]:
    //   mean = 70/3 = 23.333333333333332
    //   count = 3, counta = 3, max = 40, min = 10, product = 8000
    //   stdev.s = sqrt(((10-70/3)^2+(20-70/3)^2+(40-70/3)^2)/2) = sqrt(700/3)
    //   stdev.p = sqrt(1400/9)
    //   sum = 70
    //   var.s = 700/3 = 233.33333333333334
    //   var.p = 1400/9 = 155.55555555555554
    let probes_spec: &[(&str, u32, &str, f64)] = &[
        // SUBTOTAL(9) includes manually hidden rows; SUBTOTAL(101..111) excludes them
        ("A1", 1, "SUBTOTAL(9,Visibility!A1:A5)", 150.0),
        ("A2", 2, "SUBTOTAL(101,Visibility!A1:A5)", 70.0 / 3.0),
        ("A3", 3, "SUBTOTAL(102,Visibility!A1:A5)", 3.0),
        ("A4", 4, "SUBTOTAL(103,Visibility!A1:A5)", 3.0),
        ("A5", 5, "SUBTOTAL(104,Visibility!A1:A5)", 40.0),
        ("A6", 6, "SUBTOTAL(105,Visibility!A1:A5)", 10.0),
        ("A7", 7, "SUBTOTAL(106,Visibility!A1:A5)", 8000.0),
        (
            "A8",
            8,
            "SUBTOTAL(107,Visibility!A1:A5)",
            (700.0_f64 / 3.0).sqrt(),
        ),
        (
            "A9",
            9,
            "SUBTOTAL(108,Visibility!A1:A5)",
            (1400.0_f64 / 9.0).sqrt(),
        ),
        ("A10", 10, "SUBTOTAL(109,Visibility!A1:A5)", 70.0),
        ("A11", 11, "SUBTOTAL(110,Visibility!A1:A5)", 700.0 / 3.0),
        ("A12", 12, "SUBTOTAL(111,Visibility!A1:A5)", 1400.0 / 9.0),
        // AGGREGATE(9, opt, ...) across all options 0..=7
        ("A13", 13, "AGGREGATE(9,0,Visibility!A1:A6)", 150.0), // ignore nested only
        ("A14", 14, "AGGREGATE(9,1,Visibility!A1:A6)", 70.0),  // ignore nested + hidden
        ("A15", 15, "AGGREGATE(9,2,Visibility!B1:B7)", 170.0), // ignore nested + errors (10+20+30+40+50+20)
        ("A16", 16, "AGGREGATE(9,3,Visibility!B1:B7)", 90.0), // ignore nested + hidden + errors (10+20+40+20)
        ("A17", 17, "AGGREGATE(9,4,Visibility!A1:A6)", 300.0), // ignore nothing (150 + nested 150)
        ("A18", 18, "AGGREGATE(9,5,Visibility!A1:A6)", 220.0), // ignore hidden only (70 + nested 150)
        ("A19", 19, "AGGREGATE(9,6,Visibility!B1:B7)", 170.0), // ignore errors only
        ("A20", 20, "AGGREGATE(9,7,Visibility!B1:B7)", 90.0),  // ignore hidden + errors
    ];

    let mut probe_cells: Vec<(String, String)> = probes_spec
        .iter()
        .map(|&(addr, _, f, _)| formula(addr, f))
        .collect();
    // Option 0/1/4/5 on B1:B7 must propagate #DIV/0!
    probe_cells.push(formula("A21", "AGGREGATE(9,1,Visibility!B1:B7)"));
    let probes = Ws::new("Probes", probe_cells);

    let bytes = book(&[vis, probes], "");

    // 1. Native in_memory mode
    let mut wb = load_native(bytes.clone());
    assert!(wb.is_row_hidden("Visibility", 3).unwrap());
    assert!(wb.is_row_hidden("Visibility", 5).unwrap());
    assert!(!wb.is_row_hidden("Visibility", 4).unwrap());
    wb.evaluate_all().unwrap();
    assert_num_close(wb.get_value("Visibility", 6, 1), 150.0, "Visibility!A6");
    for &(addr, r, f, exp) in probes_spec {
        assert_num_close(wb.get_value("Probes", r, 1), exp, &format!("{addr} {f}"));
    }
    assert!(matches!(
        wb.get_value("Probes", 21, 1),
        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Div
    ));

    // 2. recalc_xlsx mode
    let out = recalculate_xlsx_bytes(&bytes, XlsxRecalculateOptions::default()).unwrap();
    assert_recalc_num_close(&out.bytes, 1, "A6", 150.0, "recalc Visibility!A6");
    for &(addr, _, f, exp) in probes_spec {
        assert_recalc_num_close(&out.bytes, 2, addr, exp, &format!("recalc {addr} {f}"));
    }
    assert_eq!(value_at(&out.bytes, 2, "A21").as_deref(), Some("#DIV/0!"));
}
