use super::super::*;
use crate::{LoadStrategy, NativeXlsxAdapter, SpreadsheetReader, Workbook, WorkbookConfig};
use formualizer_common::LiteralValue;

const CDATA_FORMULA_WORKBOOK: &[u8] = br#"<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Probe" sheetId="1" r:id="r1"/></sheets></workbook>"#;

fn cdata_formula_worksheet() -> Vec<u8> {
    format!(
        r#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>
  <row r="1">
    <c r="A1"><v>10</v></c>
    <c r="B1"><f><![CDATA[IF(A1<0,"neg",A1*2)]]></f></c>
    <c r="C1"><f><![CDATA[IF(A1<0,"{emdash}",A1*2)]]></f></c>
  </row>
</sheetData></worksheet>"#,
        emdash = "\u{2014}"
    )
    .into_bytes()
}

fn cdata_formula_fixture() -> Vec<u8> {
    super::names::fixture_with_sheet(CDATA_FORMULA_WORKBOOK, &cdata_formula_worksheet())
}

#[test]
fn cdata_formula_cells_recalculate_xlsx_bytes() {
    let bytes = cdata_formula_fixture();
    recalculate_xlsx_bytes(&bytes, XlsxRecalculateOptions::default()).unwrap();
}

#[test]
fn cdata_formula_cells_strict_ingestion_evaluates() {
    let bytes = cdata_formula_fixture();
    let options = XlsxRecalculateOptions::default();
    let admission = admit_source(&bytes, &options).expect("admit CDATA formulas");
    let mut ingested =
        ingest_source(admission, &options, &mut PhaseClock::from_env()).expect("ingest");
    evaluate(&mut ingested.engine, &options, clock_instant(&options)).expect("evaluate");
    assert_eq!(
        ingested.engine.get_cell_value("Probe", 1, 2),
        Some(LiteralValue::Number(20.0)),
        "B1"
    );
    assert_eq!(
        ingested.engine.get_cell_value("Probe", 1, 3),
        Some(LiteralValue::Number(20.0)),
        "C1"
    );
}

#[test]
fn cdata_formula_cells_native_adapter_load() {
    let bytes = cdata_formula_fixture();
    let adapter = NativeXlsxAdapter::open_bytes(bytes).unwrap();
    let mut wb =
        Workbook::from_reader(adapter, LoadStrategy::EagerAll, WorkbookConfig::ephemeral())
            .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.get_value("Probe", 1, 2),
        Some(LiteralValue::Number(20.0)),
        "B1"
    );
    assert_eq!(
        wb.get_value("Probe", 1, 3),
        Some(LiteralValue::Number(20.0)),
        "C1"
    );
}

fn current_cse() -> Vec<u8> {
    super::names::fixture_with_sheet(
        br#"<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Probe" sheetId="1" r:id="r1"/></sheets></workbook>"#,
        br#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1"><f t="array" ref="A1:B1">SEQUENCE(1,2)</f><v>1</v></c><c r="B1"><v>2</v></c></row></sheetData></worksheet>"#,
    )
}

#[test]
fn output_budget_is_enforced_at_publication_not_a_nonexistent_ingestion_zip() {
    let bytes = current_cse();
    let unchanged = recalculate_xlsx_bytes(&bytes, XlsxRecalculateOptions::default()).unwrap();
    assert_eq!(unchanged.cache_cells_changed, 0);
    assert_eq!(unchanged.bytes, bytes);
    let mut options = XlsxRecalculateOptions::default();
    options.limits.max_output_bytes = 0;
    let error = recalculate_xlsx_bytes(&bytes, options.clone())
        .err()
        .unwrap();
    assert!(
        matches!(error, IoError::Unsupported { feature, context } if feature == "output byte limit" && context == "XLSX package")
    );
    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("current-cse.xlsx");
    let output = directory.path().join("result.xlsx");
    std::fs::write(&input, &bytes).unwrap();
    assert!(
        matches!(recalculate_xlsx_file(&input, Some(&output), options.clone()), Err(IoError::Unsupported { feature, context }) if feature == "output byte limit" && context == "XLSX package")
    );
    assert!(!output.exists());
    assert_eq!(std::fs::read(&input).unwrap(), bytes);
    assert!(recalculate_xlsx_file(&input, None, options).is_err());
    assert_eq!(std::fs::read(&input).unwrap(), bytes);
}
