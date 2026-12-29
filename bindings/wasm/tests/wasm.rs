#![cfg(target_arch = "wasm32")]

use formualizer_wasm::{
    FormulaDialect, Parser, Reference, SheetPortSession, Tokenizer, Workbook,
    list_builtin_functions, parse, recalculate_xlsx_bytes, repair_formula, tokenize,
};
use js_sys::{Function, Object, Reflect, Uint8Array};
use std::io::{Cursor, Read, Write};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_test::*;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

fn js_get(obj: &js_sys::Object, key: &str) -> JsValue {
    js_sys::Reflect::get(obj, &JsValue::from_str(key)).unwrap()
}

fn js_get_string(obj: &js_sys::Object, key: &str) -> String {
    js_get(obj, key).as_string().unwrap()
}

fn js_get_f64(obj: &js_sys::Object, key: &str) -> f64 {
    js_get(obj, key).as_f64().unwrap()
}

fn js_get_bool(obj: &js_sys::Object, key: &str) -> bool {
    js_get(obj, key).as_bool().unwrap()
}

fn set_prop(obj: &Object, key: &str, value: JsValue) {
    Reflect::set(obj, &JsValue::from_str(key), &value).unwrap();
}

#[wasm_bindgen_test]
fn find_and_search_starts_cannot_wrap_to_the_first_position() {
    let wb = Workbook::new(None).unwrap();
    let sheet = wb.sheet("Search".to_string()).unwrap();
    for (index, name) in ["FIND", "FINDB", "SEARCH", "SEARCHB"].iter().enumerate() {
        let row = index as u32 + 1;
        sheet
            .set_formula(row, 1, format!(r#"{name}("a","a",4294967297)"#))
            .unwrap();
        assert_eq!(
            sheet.evaluate_cell(row, 1).unwrap().as_string().as_deref(),
            Some("#VALUE!"),
            "{name}"
        );
    }
}

#[wasm_bindgen_test]
fn builtin_numeric_overflow_serializes_as_catchable_error() {
    let wb = Workbook::new(None).unwrap();
    let sheet = wb.sheet("Overflow".to_string()).unwrap();
    for (index, formula) in ["POWER(1E200,2)", "EXP(1000)"].iter().enumerate() {
        let row = index as u32 + 1;
        sheet.set_formula(row, 1, formula.to_string()).unwrap();
        assert_eq!(
            sheet.evaluate_cell(row, 1).unwrap().as_string().as_deref(),
            Some("#NUM!")
        );
        assert_eq!(
            sheet.get_value(row, 1).unwrap().as_string().as_deref(),
            Some("#NUM!")
        );
        sheet
            .set_formula(row, 2, format!("IFERROR({formula},77)"))
            .unwrap();
        assert_eq!(sheet.evaluate_cell(row, 2).unwrap().as_f64(), Some(77.0));
    }
    sheet.set_formula(3, 1, "EXP(-1000)".to_string()).unwrap();
    assert_eq!(sheet.evaluate_cell(3, 1).unwrap().as_f64(), Some(0.0));
}

fn ordinary_load_options(key: &str, value: JsValue) -> JsValue {
    let limits = Object::new();
    set_prop(&limits, key, value);
    let options = Object::new();
    set_prop(&options, "loadLimits", limits.into());
    options.into()
}

#[wasm_bindgen_test]
fn ordinary_load_limits_reject_invalid_and_unknown_values() {
    for value in [
        JsValue::TRUE,
        JsValue::from_f64(-1.0),
        JsValue::from_f64(1.5),
        JsValue::from_f64(f64::NAN),
        JsValue::from_f64(f64::INFINITY),
        JsValue::from_str("100"),
        JsValue::NULL,
        JsValue::from_f64(9_007_199_254_740_992.0),
        JsValue::from_f64(2_147_483_648.0),
        JsValue::from_f64(4_294_967_296.0),
    ] {
        assert!(
            Workbook::from_xlsx_bytes_with_options(
                build_fixture_xlsx_bytes(),
                Some(ordinary_load_options("maxInputBytes", value)),
            )
            .is_err()
        );
    }
    assert!(
        Workbook::from_xlsx_bytes_with_options(
            build_fixture_xlsx_bytes(),
            Some(ordinary_load_options(
                "maxInp utBytes",
                JsValue::from_f64(100.0)
            )),
        )
        .is_err()
    );
}

#[wasm_bindgen_test]
fn ordinary_load_limits_zero_and_input_boundary() {
    let bytes = build_fixture_xlsx_bytes();
    for key in [
        "maxInputBytes",
        "maxEntries",
        "maxExpandedBytes",
        "maxPartBytes",
        "maxXmlDepth",
    ] {
        assert!(
            Workbook::from_xlsx_bytes_with_options(
                bytes.clone(),
                Some(ordinary_load_options(key, JsValue::from_f64(0.0))),
            )
            .is_err(),
            "zero {key} must be enforced"
        );
    }
    assert!(
        Workbook::from_xlsx_bytes_with_options(
            bytes.clone(),
            Some(ordinary_load_options(
                "maxInputBytes",
                JsValue::from_f64((bytes.len() - 1) as f64),
            ))
        )
        .is_err()
    );
    assert!(
        Workbook::from_xlsx_bytes_with_options(
            bytes.clone(),
            Some(ordinary_load_options(
                "maxInputBytes",
                JsValue::from_f64(bytes.len() as f64),
            ))
        )
        .is_ok()
    );
}

#[wasm_bindgen_test]
fn ordinary_load_limits_are_xlsx_only() {
    let options = ordinary_load_options("maxEntries", JsValue::from_f64(100.0));
    assert!(Workbook::new(Some(options.clone())).is_err());
    assert!(Workbook::from_json_with_options("{}".into(), Some(options)).is_err());
}

#[wasm_bindgen_test]
fn raw_xlsx_constructor_supports_jobs_and_sheetport_refusal() {
    let wb = Workbook::from_xlsx_bytes(build_fixture_xlsx_bytes()).unwrap();
    let job = wb.clone().begin_recalc(None).unwrap();
    job.step(None).unwrap();
    assert_eq!(
        wb.sheet("Sheet1".into())
            .unwrap()
            .get_value(1, 3)
            .unwrap()
            .as_f64(),
        Some(3.0)
    );

    let wb = build_sheetport_workbook();
    let mut session = SheetPortSession::from_manifest_yaml(SHEETPORT_MANIFEST.into(), &wb).unwrap();
    let job = wb.begin_recalc(None).unwrap();
    let error = session.evaluate_once(JsValue::UNDEFINED).unwrap_err();
    assert_eq!(
        Reflect::get(&error, &"code".into())
            .unwrap()
            .as_string()
            .as_deref(),
        Some("RECALC_JOB_ACTIVE")
    );
    assert!(job.active().unwrap());
    job.cancel().unwrap();
    session.evaluate_once(JsValue::UNDEFINED).unwrap();
}

fn build_fixture_xlsx_bytes() -> Vec<u8> {
    build_named_fixture_xlsx_bytes("Sheet1")
}

fn build_named_fixture_xlsx_bytes(sheet_name: &str) -> Vec<u8> {
    build_fixture_with_c1(
        sheet_name,
        r#"<c r="C1" t="str"><f>A1+B1</f><v>stale</v></c>"#,
    )
}

fn build_fixture_with_c1(sheet_name: &str, c1: &str) -> Vec<u8> {
    build_fixture_with_cells(sheet_name, c1, "A1:C1")
}

fn build_fixture_with_cells(sheet_name: &str, c1: &str, dimension: &str) -> Vec<u8> {
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);

    for (path, contents) in [
        (
            "[Content_Types].xml",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
</Types>
"#,
        ),
        (
            "_rels/.rels",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>
"#,
        ),
        (
            "xl/workbook.xml",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets>
    <sheet name="Sheet1" sheetId="1" r:id="rId1"/>
  </sheets>
</workbook>
"#,
        ),
        (
            "xl/_rels/workbook.xml.rels",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>
"#,
        ),
        (
            "xl/worksheets/sheet1.xml",
            r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <dimension ref="A1:C1"/>
  <sheetData>
    <row r="1">
      <c r="A1"><v>1</v></c>
      <c r="B1"><v>2</v></c>
      <c r="C1" t="str"><f>A1+B1</f><v>stale</v></c>
    </row>
  </sheetData>
</worksheet>
"#,
        ),
    ] {
        zip.start_file(path, options).unwrap();
        let contents = if path == "xl/workbook.xml" {
            contents.replace("name=\"Sheet1\"", &format!("name=\"{sheet_name}\""))
        } else if path == "xl/worksheets/sheet1.xml" {
            contents
                .replace(r#"<c r="C1" t="str"><f>A1+B1</f><v>stale</v></c>"#, c1)
                .replace("A1:C1", dimension)
        } else {
            contents.to_owned()
        };
        zip.write_all(contents.as_bytes()).unwrap();
    }

    zip.finish().unwrap().into_inner()
}

fn make_custom_fn_options(
    min_args: Option<f64>,
    max_args: Option<Option<f64>>,
    volatile: Option<bool>,
    thread_safe: Option<bool>,
    deterministic: Option<bool>,
    allow_override_builtin: Option<bool>,
) -> JsValue {
    let options = Object::new();

    if let Some(value) = min_args {
        set_prop(&options, "minArgs", JsValue::from_f64(value));
    }
    if let Some(value) = max_args {
        match value {
            Some(max) => set_prop(&options, "maxArgs", JsValue::from_f64(max)),
            None => set_prop(&options, "maxArgs", JsValue::NULL),
        }
    }
    if let Some(value) = volatile {
        set_prop(&options, "volatile", JsValue::from_bool(value));
    }
    if let Some(value) = thread_safe {
        set_prop(&options, "threadSafe", JsValue::from_bool(value));
    }
    if let Some(value) = deterministic {
        set_prop(&options, "deterministic", JsValue::from_bool(value));
    }
    if let Some(value) = allow_override_builtin {
        set_prop(&options, "allowOverrideBuiltin", JsValue::from_bool(value));
    }

    options.into()
}

#[allow(clippy::too_many_arguments)]
fn assert_ast_reference(
    node: &js_sys::Object,
    sheet: Option<&str>,
    row_start: u32,
    col_start: u32,
    row_end: u32,
    col_end: u32,
    row_abs_start: bool,
    col_abs_start: bool,
    row_abs_end: bool,
    col_abs_end: bool,
) {
    assert_eq!(js_get_string(node, "type"), "reference");

    let ref_obj: js_sys::Object = js_get(node, "reference").dyn_into().unwrap();

    let sheet_val = js_get(&ref_obj, "sheet");
    let got_sheet = sheet_val.as_string();
    assert_eq!(got_sheet.as_deref(), sheet);

    assert_eq!(js_get_f64(&ref_obj, "rowStart") as u32, row_start);
    assert_eq!(js_get_f64(&ref_obj, "colStart") as u32, col_start);
    assert_eq!(js_get_f64(&ref_obj, "rowEnd") as u32, row_end);
    assert_eq!(js_get_f64(&ref_obj, "colEnd") as u32, col_end);

    assert_eq!(js_get_bool(&ref_obj, "rowAbsStart"), row_abs_start);
    assert_eq!(js_get_bool(&ref_obj, "colAbsStart"), col_abs_start);
    assert_eq!(js_get_bool(&ref_obj, "rowAbsEnd"), row_abs_end);
    assert_eq!(js_get_bool(&ref_obj, "colAbsEnd"), col_abs_end);
}

#[wasm_bindgen_test]
fn test_tokenize() {
    let tokenizer = tokenize("=A1+B2", None).unwrap();
    assert!(tokenizer.length() > 0);
    let rendered = tokenizer.render();
    assert_eq!(rendered, "=A1+B2");
}

fn diagnostics_of(tokenizer: &Tokenizer) -> Vec<(usize, usize, String)> {
    let diagnostics: js_sys::Array = tokenizer.diagnostics().unwrap().unchecked_into();
    diagnostics
        .iter()
        .map(|d| {
            let d: Object = d.unchecked_into();
            (
                js_get_f64(&d, "start") as usize,
                js_get_f64(&d, "end") as usize,
                js_get_string(&d, "recovery"),
            )
        })
        .collect()
}

#[wasm_bindgen_test]
fn test_best_effort_tokenizer_reports_diagnostics() {
    let tokenizer = Tokenizer::best_effort("=SUM(Sheet2!A:A", None);
    let tokens: js_sys::Array = tokenizer.tokens().unwrap().unchecked_into();
    let values: Vec<String> = tokens
        .iter()
        .map(|t| js_get_string(&t.unchecked_into(), "value"))
        .collect();
    assert_eq!(values, ["SUM(", "Sheet2!A:A"]);
    assert_eq!(
        diagnostics_of(&tokenizer),
        [(1, 5, "unmatched_opener".to_string())]
    );

    let tokenizer = Tokenizer::best_effort("=\"abc", None);
    assert_eq!(
        diagnostics_of(&tokenizer),
        [(1, 5, "unterminated_string".to_string())]
    );

    // `Ü` and `ï` are two bytes each: offsets are UTF-8 bytes.
    let tokenizer = Tokenizer::best_effort("='Ünïcode'!A1+(", None);
    assert_eq!(
        diagnostics_of(&tokenizer),
        [(16, 17, "unmatched_opener".to_string())]
    );
}

#[wasm_bindgen_test]
fn test_best_effort_tokenizer_matches_strict_on_valid_formulas() {
    for formula in ["=SUM(A1:B2)", "=IF(A1>0,\"y\",\"n\")", "='My Sheet'!A1+1"] {
        let strict = Tokenizer::new(formula, None).unwrap();
        let best = Tokenizer::best_effort(formula, None);
        assert_eq!(
            js_sys::JSON::stringify(&strict.tokens().unwrap()).unwrap(),
            js_sys::JSON::stringify(&best.tokens().unwrap()).unwrap(),
            "{formula}"
        );
        assert!(diagnostics_of(&best).is_empty(), "{formula}");
        assert!(diagnostics_of(&strict).is_empty(), "{formula}");
    }
}

fn repair_of(formula: &str) -> Object {
    repair_formula(formula, None).unwrap().unchecked_into()
}

#[wasm_bindgen_test]
fn test_repair_formula_raw_byte_limit() {
    for dialect in [FormulaDialect::Excel, FormulaDialect::OpenFormula] {
        for space in [" ", "\u{2003}"] {
            let at_cap = format!("={}", space.repeat(65_535 / space.len()));
            assert_eq!(at_cap.len(), 65_536);
            let result: Object = repair_formula(&at_cap, Some(dialect))
                .unwrap()
                .unchecked_into();
            let parses = parse(&at_cap, Some(dialect)).is_ok();
            assert_eq!(parses, space == "\u{2003}");
            if parses {
                assert_eq!(js_get_string(&result, "kind"), "valid");
            } else {
                assert_eq!(js_get_string(&result, "kind"), "unrepairable");
                assert_eq!(js_get_string(&result, "reason"), "empty");
                assert!(js_get(&result, "span").is_null());
            }
            let over = format!("{at_cap} ");
            let result: Object = repair_formula(&over, Some(dialect))
                .unwrap()
                .unchecked_into();
            assert_eq!(js_get_string(&result, "kind"), "unrepairable");
            assert_eq!(js_get_string(&result, "reason"), "limit_exceeded");
            assert!(js_get(&result, "span").is_null());
            let best = Tokenizer::best_effort(&over, Some(dialect));
            assert_eq!(
                diagnostics_of(&best),
                [(0, 0, "resource_limit_exceeded".into())]
            );
            assert!(Tokenizer::new(&over, Some(dialect)).is_err());
        }
    }
}

#[wasm_bindgen_test]
fn test_repair_formula_outcomes() {
    assert_eq!(js_get_string(&repair_of("SUM(1)"), "kind"), "not_formula");
    assert_eq!(js_get_string(&repair_of("=LEN(\"(\")"), "kind"), "valid");

    let repaired = repair_of("=CONCAT(\"a\",\"b");
    assert_eq!(js_get_string(&repaired, "kind"), "repaired");
    assert_eq!(js_get_string(&repaired, "formula"), "=CONCAT(\"a\",\"b\")");
    assert_eq!(js_get_string(&repaired, "appended"), "\")");

    let refused = repair_of("='Ünïcode'!A1+");
    assert_eq!(js_get_string(&refused, "kind"), "unrepairable");
    assert_eq!(js_get_string(&refused, "reason"), "trailing_operator");
    let span: js_sys::Array = js_get(&refused, "span").unchecked_into();
    assert_eq!(
        (span.get(0).as_f64(), span.get(1).as_f64()),
        (Some(15.0), Some(16.0))
    );
    assert!(!js_get_string(&refused, "message").is_empty());

    let empty = repair_of("=");
    assert_eq!(js_get_string(&empty, "reason"), "empty");
    assert!(js_get(&empty, "span").is_null());

    let open_formula = repair_formula("=SUM(1;2", Some(FormulaDialect::OpenFormula)).unwrap();
    assert_eq!(
        js_get_string(&open_formula.unchecked_into(), "formula"),
        "=SUM(1;2)"
    );
}

#[wasm_bindgen_test]
fn test_parse() {
    let ast = parse("=SUM(A1:B2)", None).unwrap();
    let json = ast.to_json().unwrap();
    assert!(json.is_object());
}

#[wasm_bindgen_test]
fn test_ast_reference_a1() {
    let ast = parse("=A1", None).unwrap();
    let json = ast.to_json().unwrap();
    let node: js_sys::Object = json.dyn_into().unwrap();
    assert_ast_reference(&node, None, 1, 1, 1, 1, false, false, false, false);
}

#[wasm_bindgen_test]
fn test_ast_reference_range_a1_b2() {
    let ast = parse("=SUM(A1:B2)", None).unwrap();
    let json = ast.to_json().unwrap();
    let node: js_sys::Object = json.dyn_into().unwrap();
    assert_eq!(js_get_string(&node, "type"), "function");

    let args: js_sys::Array = js_get(&node, "args").dyn_into().unwrap();
    assert!(args.length() >= 1);
    let arg0: js_sys::Object = args.get(0).dyn_into().unwrap();
    assert_ast_reference(&arg0, None, 1, 1, 2, 2, false, false, false, false);
}

#[wasm_bindgen_test]
fn test_ast_reference_sheet_qualified() {
    let ast = parse("='My Sheet'!C3", None).unwrap();
    let json = ast.to_json().unwrap();
    let node: js_sys::Object = json.dyn_into().unwrap();
    assert_ast_reference(
        &node,
        Some("My Sheet"),
        3,
        3,
        3,
        3,
        false,
        false,
        false,
        false,
    );
}

#[wasm_bindgen_test]
fn test_ast_reference_absolute() {
    let ast = parse("=$A$1", None).unwrap();
    let json = ast.to_json().unwrap();
    let node: js_sys::Object = json.dyn_into().unwrap();
    assert_ast_reference(&node, None, 1, 1, 1, 1, true, true, true, true);
}

#[wasm_bindgen_test]
fn test_openformula_dialect() {
    let tokenizer = Tokenizer::new("=SUM([.A1];[.A2])", Some(FormulaDialect::OpenFormula)).unwrap();
    assert_eq!(tokenizer.render(), "=SUM([.A1];[.A2])");

    let ast = parse(
        "=SUM([Sheet One.A1:.B2])",
        Some(FormulaDialect::OpenFormula),
    )
    .unwrap();
    assert_eq!(ast.get_type(), "function");
}

#[wasm_bindgen_test]
fn test_tokenizer_methods() {
    let tokenizer = Tokenizer::new("=A1+B2*2", None).unwrap();

    // Test length
    assert_eq!(tokenizer.length(), 5); // A1, +, B2, *, 2

    // Test render
    let rendered = tokenizer.render();
    assert_eq!(rendered, "=A1+B2*2");

    // Test get_token
    let token = tokenizer.get_token(1).unwrap();
    assert!(token.is_object());

    // Test to_string
    let str_repr = tokenizer.to_string();
    assert!(str_repr.contains("Tokenizer"));
}

#[wasm_bindgen_test]
fn test_parser() {
    let mut parser = Parser::new("=A1+B2", None).unwrap();
    let ast = parser.parse().unwrap();
    let json = ast.to_json().unwrap();
    assert!(json.is_object());
}

#[wasm_bindgen_test]
fn test_reference() {
    let reference = Reference::new(
        Some("Sheet1".to_string()),
        1,
        1,
        2,
        2,
        false,
        false,
        false,
        false,
    );

    assert_eq!(reference.sheet(), Some("Sheet1".to_string()));
    assert_eq!(reference.row_start(), 1);
    assert_eq!(reference.col_start(), 1);
    assert_eq!(reference.row_end(), 2);
    assert_eq!(reference.col_end(), 2);
    assert!(!reference.is_single_cell());
    assert!(reference.is_range());

    let str_repr = reference.to_string();
    assert!(str_repr.contains("Sheet1"));
}

#[wasm_bindgen_test]
fn test_complex_formula() {
    let formula = "=IF(A1>0,SUM(B1:B10),AVERAGE(C1:C10))";
    let ast = parse(formula, None).unwrap();
    let ast_type = ast.get_type();
    assert_eq!(ast_type, "function");
}

#[wasm_bindgen_test]
fn test_error_handling() {
    // Test invalid formula
    let result = tokenize("=A1+", None);
    assert!(result.is_ok()); // Tokenizer should handle incomplete formulas

    // Parser might fail on incomplete formulas
    let _ = parse("=A1+", None);
    // This depends on how the parser handles incomplete formulas
    // It might succeed with an error node or fail
}

#[wasm_bindgen_test]
fn test_workbook_rejects_zero_based_coords() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();

    let err = wb
        .set_value("Sheet1".to_string(), 0, 1, JsValue::from_f64(1.0))
        .unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(error.message().as_string().unwrap().contains("1-based"));

    let targets = js_sys::Array::new();
    let target = js_sys::Array::new();
    target.push(&JsValue::from_str("Sheet1"));
    target.push(&JsValue::from_f64(0.0));
    target.push(&JsValue::from_f64(1.0));
    targets.push(&target);

    let err = wb.evaluate_cells(targets).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(error.message().as_string().unwrap().contains("1-based"));
}

#[wasm_bindgen_test]
fn test_sheet_rejects_zero_based_coords() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();
    let sheet = wb.sheet("Sheet1".to_string()).unwrap();

    let err = sheet.set_formula(0, 1, "=1".to_string()).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(error.message().as_string().unwrap().contains("1-based"));

    let err = sheet.get_value(1, 0).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(error.message().as_string().unwrap().contains("1-based"));

    let err = sheet.get_formula(0, 1).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(error.message().as_string().unwrap().contains("1-based"));
}

#[wasm_bindgen_test]
fn test_sheet_rejects_out_of_grid_coords_and_ranges() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();
    let sheet = wb.sheet("Sheet1".to_string()).unwrap();

    let err = sheet
        .set_value(u32::MAX, 1, JsValue::from_f64(1.0))
        .unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("maximum supported cell"),
        "unexpected: {:?}",
        error.message()
    );

    let payload = js_sys::Array::new();
    let row = js_sys::Array::new();
    row.push(&JsValue::from_f64(1.0));
    payload.push(&row);
    payload.push(&row);
    let err = sheet.set_values(1_048_576, 1, payload).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("exceeds maximum"),
        "unexpected: {:?}",
        error.message()
    );

    let err = sheet.read_range(1, 1, u32::MAX, 1).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("maximum supported cell"),
        "unexpected: {:?}",
        error.message()
    );
}

#[wasm_bindgen_test]
fn test_array_formula() {
    let formula = "={1,2;3,4}";
    let ast = parse(formula, None).unwrap();
    let ast_type = ast.get_type();
    assert_eq!(ast_type, "array");
}

#[wasm_bindgen_test]
fn test_get_eval_plan_builds_graph_by_default_for_deferred_workbooks() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();
    wb.set_value("Sheet1".to_string(), 1, 1, JsValue::from_f64(123.0))
        .unwrap();
    wb.set_formula("Sheet1".to_string(), 1, 2, "=A1".to_string())
        .unwrap();

    let targets = js_sys::Array::new();
    let target = js_sys::Array::new();
    target.push(&JsValue::from_str("Sheet1"));
    target.push(&JsValue::from_f64(1.0));
    target.push(&JsValue::from_f64(2.0));
    targets.push(&target);

    let plan = wb.get_eval_plan(targets.clone(), None).unwrap();
    let plan_obj: Object = plan.into();
    assert!(js_get_f64(&plan_obj, "total_vertices_to_evaluate") >= 1.0);

    let target_cells: js_sys::Array = js_get(&plan_obj, "target_cells").into();
    assert_eq!(target_cells.length(), 1);
    assert_eq!(target_cells.get(0).as_string().unwrap(), "Sheet1!B1");
}

#[wasm_bindgen_test]
fn test_get_eval_plan_can_disable_implicit_graph_build() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();
    wb.set_value("Sheet1".to_string(), 1, 1, JsValue::from_f64(123.0))
        .unwrap();
    wb.set_formula("Sheet1".to_string(), 1, 2, "=A1".to_string())
        .unwrap();

    let targets = js_sys::Array::new();
    let target = js_sys::Array::new();
    target.push(&JsValue::from_str("Sheet1"));
    target.push(&JsValue::from_f64(1.0));
    target.push(&JsValue::from_f64(2.0));
    targets.push(&target);

    let options = Object::new();
    set_prop(&options, "buildGraphIfNeeded", JsValue::from_bool(false));
    let err = wb.get_eval_plan(targets, Some(options.into())).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("deferred graph")
    );
}

#[wasm_bindgen_test]
fn test_workbook_sheet_eval() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Data".to_string()).unwrap();
    // Set values via workbook
    wb.set_value("Data".to_string(), 1, 1, JsValue::from_f64(1.0))
        .unwrap();
    wb.set_value("Data".to_string(), 1, 2, JsValue::from_f64(2.0))
        .unwrap();
    // Set formula
    wb.set_formula("Data".to_string(), 1, 3, "=A1+B1".to_string())
        .unwrap();

    // Workbook evaluation should work under wasm-pack test (Node).
    let v = wb.evaluate_cell("Data".to_string(), 1, 3).unwrap();
    assert_eq!(v.as_f64().unwrap(), 3.0);

    // Ensure sheet facade works
    wb.add_sheet("Sheet2".to_string()).unwrap();
    let sheet = wb.sheet("Sheet2".to_string()).unwrap();
    sheet.set_value(1, 1, JsValue::from_f64(10.0)).unwrap();
    sheet.set_formula(1, 2, "=A1*3".to_string()).unwrap();
    let formula = sheet.get_formula(1, 2).unwrap().unwrap();
    assert_eq!(formula, "=A1*3");

    let v2 = sheet.evaluate_cell(1, 2).unwrap();
    assert_eq!(v2.as_f64().unwrap(), 30.0);
}

/// FORM214: `A1#` and `_xlfn.ANCHORARRAY(A1)` evaluate to the anchor's
/// current spill range; no current spill is `#REF!`.
#[wasm_bindgen_test]
fn spill_references_both_spellings() {
    let wb = Workbook::new(None).unwrap();
    let sheet = wb.sheet("S".to_string()).unwrap();
    sheet.set_formula(1, 1, "=SEQUENCE(2)".to_string()).unwrap();
    sheet.set_formula(1, 2, "=SUM(A1#)".to_string()).unwrap();
    sheet
        .set_formula(1, 3, "=SUM(_xlfn.ANCHORARRAY(A1))".to_string())
        .unwrap();
    sheet.set_formula(1, 4, "=ROWS(A1#)".to_string()).unwrap();
    sheet.set_value(1, 5, JsValue::from_f64(5.0)).unwrap();
    sheet.set_formula(1, 6, "=SUM(E1#)".to_string()).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(sheet.get_value(1, 2).unwrap().as_f64(), Some(3.0));
    assert_eq!(sheet.get_value(1, 3).unwrap().as_f64(), Some(3.0));
    assert_eq!(sheet.get_value(1, 4).unwrap().as_f64(), Some(2.0));
    assert_eq!(
        sheet.get_value(1, 6).unwrap().as_string().as_deref(),
        Some("#REF!")
    );

    sheet.set_formula(1, 1, "=SEQUENCE(4)".to_string()).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(sheet.get_value(1, 2).unwrap().as_f64(), Some(10.0));
    assert_eq!(sheet.get_value(1, 3).unwrap().as_f64(), Some(10.0));
}

#[wasm_bindgen_test]
fn test_workbook_from_xlsx_bytes_evaluates_formula() {
    let bytes = build_fixture_xlsx_bytes();
    let wb = Workbook::from_xlsx_bytes(bytes).unwrap();

    let sheet_names = wb.sheet_names().unwrap();
    assert_eq!(sheet_names.length(), 1);
    assert_eq!(sheet_names.get(0).as_string().unwrap(), "Sheet1");

    let value = wb.evaluate_cell("Sheet1".to_string(), 1, 3).unwrap();
    assert_eq!(value.as_f64().unwrap(), 3.0);

    let sheet = wb.sheet("Sheet1".to_string()).unwrap();
    let formula = sheet
        .get_formula(1, 3)
        .unwrap()
        .expect("formula preserved from XLSX");
    assert_eq!(formula.replace(' ', ""), "=A1+B1");
}

#[wasm_bindgen_test]
fn test_workbook_xlsx_backend_option() {
    for backend in ["calamine", "native"] {
        let options = Object::new();
        Reflect::set(&options, &"backend".into(), &backend.into()).unwrap();
        Reflect::set(&options, &"spanEvaluation".into(), &JsValue::FALSE).unwrap();
        let wb = Workbook::from_xlsx_bytes_with_options(
            build_fixture_xlsx_bytes(),
            Some(options.into()),
        )
        .unwrap();
        assert_eq!(
            wb.evaluate_cell("Sheet1".into(), 1, 3).unwrap().as_f64(),
            Some(3.0)
        );
        assert_eq!(
            wb.sheet_names().unwrap().get(0).as_string().as_deref(),
            Some("Sheet1")
        );
    }
    let options = Object::new();
    Reflect::set(&options, &"backend".into(), &"unknown".into()).unwrap();
    assert!(
        Workbook::from_xlsx_bytes_with_options(build_fixture_xlsx_bytes(), Some(options.into()))
            .is_err()
    );
}

#[wasm_bindgen_test]
fn test_recalculate_xlsx_bytes_preserves_prototype_like_sheet_names() {
    let input = Uint8Array::from(build_named_fixture_xlsx_bytes("__proto__").as_slice());
    let result: Object = recalculate_xlsx_bytes(input, None, JsValue::UNDEFINED)
        .unwrap()
        .unchecked_into();
    let summary: Object = js_get(&result, "summary").unchecked_into();
    let sheets: Object = js_get(&summary, "sheets").unchecked_into();
    assert_eq!(
        Object::keys(&sheets).get(0).as_string().as_deref(),
        Some("__proto__")
    );
    let stats: Object = js_get(&sheets, "__proto__").unchecked_into();
    assert_eq!(js_get_f64(&stats, "evaluated"), 1.0);
    assert!(js_get(&Object::get_prototype_of(&sheets), "evaluated").is_undefined());
}

#[wasm_bindgen_test]
fn test_recalculate_xlsx_bytes_reports_error_reasons_and_unknown_functions() {
    let input = build_fixture_with_cells(
        "Sheet1",
        concat!(
            r#"<c r="C1"><f>_xll.EURO(A1)</f><v>1</v></c>"#,
            r#"<c r="D1"><f>C1+1</f><v>1</v></c>"#,
            r#"<c r="E1"><f>IFERROR(SPDVOL(1),7)</f><v>1</v></c>"#,
            r#"<c r="F1"><f>IF(TRUE,42,INACTIVE(1))</f><v>1</v></c>"#,
            r#"<c r="G1"><f>IFERROR(SPDVOL(2),NoSuchName)</f><v>1</v></c>"#,
            r#"<c r="H1"><f>IF(TRUE,NoSuchName,INACTIVE(2))</f><v>1</v></c>"#,
        ),
        "A1:H1",
    );
    let result: Object =
        recalculate_xlsx_bytes(Uint8Array::from(input.as_slice()), None, JsValue::UNDEFINED)
            .unwrap()
            .dyn_into()
            .unwrap();
    let summary: Object = js_get(&result, "summary").dyn_into().unwrap();
    let errors: Object = js_get(&summary, "error_summary").dyn_into().unwrap();
    let name: Object = js_get(&errors, "#NAME?").dyn_into().unwrap();
    let messages: js_sys::Array = js_get(&name, "messages").dyn_into().unwrap();
    let locations: js_sys::Array = js_get(&name, "locations").dyn_into().unwrap();
    assert_eq!(js_get_f64(&summary, "errors"), 4.0);
    assert_eq!(js_get_f64(&summary, "total_errors"), 4.0);
    assert_eq!(js_get_f64(&summary, "evaluated"), 6.0);
    assert_eq!(js_get_f64(&name, "count"), 4.0);
    assert_eq!(messages.length(), 4);
    let expected = [
        ("Sheet1!C1", Some("Unknown function: _xll.EURO")),
        ("Sheet1!D1", Some("Unknown function: _xll.EURO")),
        ("Sheet1!G1", Some("Undefined name: NoSuchName")),
        ("Sheet1!H1", Some("Undefined name: NoSuchName")),
    ];
    for (index, (location, reason)) in expected.into_iter().enumerate() {
        assert_eq!(
            locations.get(index as u32).as_string().as_deref(),
            Some(location)
        );
        let message = messages.get(index as u32);
        if location == "Sheet1!C1" {
            assert_eq!(message.as_string().as_deref(), reason);
        } else {
            assert!(message.is_null());
        }
    }
    let unknown: serde_json::Value =
        serde_wasm_bindgen::from_value(js_get(&summary, "unknown_functions")).unwrap();
    assert_eq!(
        unknown,
        serde_json::json!([
            {"name": "SPDVOL", "cells": 2}, {"name": "_xll.EURO", "cells": 1}
        ])
    );
    let diagnostics: serde_json::Value =
        serde_wasm_bindgen::from_value(js_get(&result, "operation_diagnostics")).unwrap();
    assert_eq!(diagnostics["logicalCellReasonCount"], 3);
    assert_eq!(diagnostics["logicalRootCellCount"], 3);
    assert_eq!(
        diagnostics["unavailableFunctions"],
        serde_json::json!({
            "SPDVOL": {"cellReasonCount": 2, "namedReasonCount": 0, "unlocatedReasonCount": 0},
            "_xll.EURO": {"cellReasonCount": 1, "namedReasonCount": 0, "unlocatedReasonCount": 0}
        })
    );
    let roots: std::collections::BTreeSet<_> = diagnostics["samples"]
        .as_array()
        .unwrap()
        .iter()
        .map(|sample| {
            assert_eq!(sample["operation"]["kind"], "unknown_function");
            (
                sample["location"].as_str().unwrap(),
                sample["operation"]["name"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        roots,
        [
            ("Sheet1!C1", "_xll.EURO"),
            ("Sheet1!E1", "SPDVOL"),
            ("Sheet1!G1", "SPDVOL")
        ]
        .into_iter()
        .collect()
    );
    let bytes: Uint8Array = js_get(&result, "bytes").dyn_into().unwrap();
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes.to_vec())).unwrap();
    let mut xml = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut xml)
        .unwrap();
    assert!(xml.contains("<c r=\"E1\"><f>IFERROR(SPDVOL(1),7)</f><v>7</v></c>"));
    assert!(xml.contains("<c r=\"F1\"><f>IF(TRUE,42,INACTIVE(1))</f><v>42</v></c>"));
}

#[wasm_bindgen_test]
fn test_recalculate_xlsx_bytes_returns_typed_array_and_counts() {
    let input = Uint8Array::from(build_fixture_xlsx_bytes().as_slice());
    let result: Object = recalculate_xlsx_bytes(input, None, JsValue::UNDEFINED)
        .unwrap()
        .dyn_into()
        .unwrap();
    let bytes: Uint8Array = js_get(&result, "bytes").dyn_into().unwrap();
    assert!(bytes.length() > 0);
    assert_eq!(js_get_f64(&result, "formula_cells"), 1.0);
    assert_eq!(js_get_f64(&result, "cache_cells_changed"), 1.0);
    assert_eq!(js_get_f64(&result, "worksheet_parts_changed"), 1.0);
    let output = bytes.to_vec();
    let mut archive = zip::ZipArchive::new(Cursor::new(&output)).unwrap();
    let mut xml = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut xml)
        .unwrap();
    assert!(xml.contains("<v>3</v>"));
    assert!(!xml.contains("t=\"str\""));
    let repeated: Object = recalculate_xlsx_bytes(bytes, None, JsValue::UNDEFINED)
        .unwrap()
        .unchecked_into();
    let repeated_bytes: Uint8Array = js_get(&repeated, "bytes").dyn_into().unwrap();
    assert_eq!(repeated_bytes.to_vec(), output);
    assert_eq!(js_get_f64(&repeated, "cache_cells_changed"), 0.0);
    let summary: Object = js_get(&result, "summary").dyn_into().unwrap();
    assert_eq!(js_get_string(&summary, "status"), "success");
}

#[wasm_bindgen_test]
fn test_blank_counts_keep_u64_extent_and_spill_members() {
    let wb = Workbook::new(None).unwrap();
    for sheet in ["Data", "Spill", "Results"] {
        wb.add_sheet(sheet.to_string()).unwrap();
    }
    wb.set_value("Data".to_string(), 5, 3, JsValue::from_f64(1.0))
        .unwrap();
    wb.set_formula("Spill".to_string(), 10, 3, "SEQUENCE(2,3)".to_string())
        .unwrap();
    for (row, formula) in [
        "COUNTBLANK(Data!A:XFD)",
        r#"COUNTIF(Data!1:1048576,"")"#,
        r#"COUNTIF(Spill!C:C,"")"#,
        "COUNTBLANK(Spill!10:10)",
    ]
    .into_iter()
    .enumerate()
    {
        wb.set_formula(
            "Results".to_string(),
            row as u32 + 1,
            1,
            formula.to_string(),
        )
        .unwrap();
    }
    wb.evaluate_all().unwrap();
    let results = wb.sheet("Results".to_string()).unwrap();
    for (row, expected) in [17_179_869_183.0, 17_179_869_183.0, 1_048_574.0, 16_381.0]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            results.get_value(row as u32 + 1, 1).unwrap().as_f64(),
            Some(expected)
        );
    }
}

#[wasm_bindgen_test]
fn test_register_simple_function_and_evaluate() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();

    let callback = Function::new_with_args("a, b", "return a + b;");
    wb.register_function(
        "js_add".to_string(),
        callback,
        Some(make_custom_fn_options(
            Some(2.0),
            Some(Some(2.0)),
            None,
            None,
            None,
            None,
        )),
    )
    .unwrap();

    wb.set_formula("Sheet1".to_string(), 1, 1, "=JS_ADD(2,3)".to_string())
        .unwrap();
    let value = wb.evaluate_cell("Sheet1".to_string(), 1, 1).unwrap();
    assert_eq!(value.as_f64().unwrap(), 5.0);
}

#[wasm_bindgen_test]
fn test_case_insensitive_name_lookup_and_unregistration() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();

    let callback = Function::new_with_args("x", "return x + 1;");
    wb.register_function(
        "MiXeD".to_string(),
        callback,
        Some(make_custom_fn_options(
            Some(1.0),
            Some(Some(1.0)),
            None,
            None,
            None,
            None,
        )),
    )
    .unwrap();

    wb.set_formula("Sheet1".to_string(), 1, 1, "=mixed(41)".to_string())
        .unwrap();
    let value = wb.evaluate_cell("Sheet1".to_string(), 1, 1).unwrap();
    assert_eq!(value.as_f64().unwrap(), 42.0);

    wb.unregister_function("mixed".to_string()).unwrap();
    wb.set_formula("Sheet1".to_string(), 1, 1, "=MIXED(1)".to_string())
        .unwrap();
    let value = wb.evaluate_cell("Sheet1".to_string(), 1, 1).unwrap();
    assert!(value.as_string().unwrap().contains("#NAME?"));
}

#[wasm_bindgen_test]
fn test_override_builtin_requires_explicit_opt_in() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();

    let blocked = wb.register_function(
        "sum".to_string(),
        Function::new_with_args("", "return 999;"),
        None,
    );
    let err = blocked.expect_err("builtin override should be blocked by default");
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("allow_override_builtin")
    );

    wb.register_function(
        "sum".to_string(),
        Function::new_with_args("", "return 999;"),
        Some(make_custom_fn_options(
            None,
            None,
            None,
            None,
            None,
            Some(true),
        )),
    )
    .unwrap();

    wb.set_formula("Sheet1".to_string(), 1, 1, "=SUM(1,2)".to_string())
        .unwrap();
    let value = wb.evaluate_cell("Sheet1".to_string(), 1, 1).unwrap();
    assert_eq!(value.as_f64().unwrap(), 999.0);
}

#[wasm_bindgen_test]
fn test_register_array_mapping_behavior() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();

    wb.set_value("Sheet1".to_string(), 1, 1, JsValue::from_f64(1.0))
        .unwrap();
    wb.set_value("Sheet1".to_string(), 1, 2, JsValue::from_f64(2.0))
        .unwrap();
    wb.set_value("Sheet1".to_string(), 2, 1, JsValue::from_f64(3.0))
        .unwrap();
    wb.set_value("Sheet1".to_string(), 2, 2, JsValue::from_f64(4.0))
        .unwrap();

    let callback = Function::new_with_args(
        "grid",
        "return grid.map((row, r) => row.map((value, c) => value + (r + 1) * 10 + (c + 1)));",
    );
    wb.register_function(
        "map_grid".to_string(),
        callback,
        Some(make_custom_fn_options(
            Some(1.0),
            Some(Some(1.0)),
            None,
            None,
            None,
            None,
        )),
    )
    .unwrap();

    wb.set_formula("Sheet1".to_string(), 1, 3, "=MAP_GRID(A1:B2)".to_string())
        .unwrap();
    wb.evaluate_all().unwrap();

    let sheet = wb.sheet("Sheet1".to_string()).unwrap();
    // Exercise the demand path as well so the JS-backed array result is
    // committed to the spill grid before reading the projected cells.
    wb.evaluate_cell("Sheet1".to_string(), 1, 3).unwrap();
    assert_eq!(sheet.get_value(1, 3).unwrap().as_f64().unwrap(), 12.0);
    assert_eq!(sheet.get_value(1, 4).unwrap().as_f64().unwrap(), 14.0);
    assert_eq!(sheet.get_value(2, 3).unwrap().as_f64().unwrap(), 24.0);
    assert_eq!(sheet.get_value(2, 4).unwrap().as_f64().unwrap(), 26.0);
}

#[wasm_bindgen_test]
fn test_register_function_js_throw_maps_to_excel_error() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();

    let callback = Function::new_with_args("x", "throw new Error('kaboom\\ninternal');");
    wb.register_function(
        "explode".to_string(),
        callback,
        Some(make_custom_fn_options(
            Some(1.0),
            Some(Some(1.0)),
            None,
            None,
            None,
            None,
        )),
    )
    .unwrap();

    wb.set_formula("Sheet1".to_string(), 1, 1, "=EXPLODE(1)".to_string())
        .unwrap();
    let value = wb.evaluate_cell("Sheet1".to_string(), 1, 1).unwrap();

    let text = value.as_string().unwrap();
    assert!(text.contains("#VALUE!"));
    if text.len() > "#VALUE!".len() {
        assert!(!text.contains('\n'));
        assert!(!text.contains('\r'));
    }
}

#[wasm_bindgen_test]
fn test_unregister_function_behavior() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();

    let callback = Function::new_with_args("", "return 7;");
    wb.register_function(
        "temp_fn".to_string(),
        callback,
        Some(make_custom_fn_options(
            Some(0.0),
            Some(Some(0.0)),
            None,
            None,
            None,
            None,
        )),
    )
    .unwrap();

    wb.unregister_function("temp_fn".to_string()).unwrap();

    wb.set_formula("Sheet1".to_string(), 1, 1, "=TEMP_FN()".to_string())
        .unwrap();
    let value = wb.evaluate_cell("Sheet1".to_string(), 1, 1).unwrap();
    assert!(value.as_string().unwrap().contains("#NAME?"));
}

#[wasm_bindgen_test]
fn test_list_builtin_functions_matches_the_rust_catalog() {
    let list: js_sys::Array = list_builtin_functions().unwrap().dyn_into().unwrap();
    let rust = formualizer::eval::builtins::catalog();
    assert_eq!(list.length() as usize, rust.len());
    assert_eq!(list.length(), 441);

    let entries = list
        .iter()
        .map(|entry| entry.dyn_into::<Object>().unwrap())
        .collect::<Vec<_>>();
    for (entry, info) in entries.iter().zip(rust) {
        assert_eq!(js_get_string(entry, "name"), info.name);
        assert_eq!(js_get_f64(entry, "minArgs"), info.min_args as f64);
        let args: js_sys::Array = js_get(entry, "args").dyn_into().unwrap();
        assert_eq!(args.length() as usize, info.args.len(), "{}", info.name);
    }

    let find = |name: &str| {
        entries
            .iter()
            .find(|entry| js_get_string(entry, "name") == name)
            .unwrap()
    };

    let stdev = find("STDEV.S");
    let aliases: js_sys::Array = js_get(stdev, "aliases").dyn_into().unwrap();
    assert_eq!(aliases.get(0).as_string().as_deref(), Some("STDEV"));
    assert_eq!(js_get_string(stdev, "docsPath"), "stats/stdev-s");
    assert!(!js_get_string(stdev, "description").is_empty());
    assert!(js_get(stdev, "maxArgs").is_null());

    let sumifs = find("SUMIFS");
    let repeat: Object = js_get(sumifs, "repeat").dyn_into().unwrap();
    assert_eq!(js_get_f64(&repeat, "start"), 3.0);
    assert_eq!(js_get_f64(&repeat, "len"), 2.0);
    let args: js_sys::Array = js_get(sumifs, "args").dyn_into().unwrap();
    let first: Object = args.get(0).dyn_into().unwrap();
    assert_eq!(js_get_string(&first, "name"), "sum_range");
    assert!(js_get_bool(&first, "required"));
    assert_eq!(
        js_sys::Object::keys(&first)
            .join(",")
            .as_string()
            .as_deref(),
        Some("name,required")
    );

    let if_fn = find("IF");
    assert_eq!(js_get_f64(if_fn, "maxArgs"), 3.0);
    assert!(js_get(if_fn, "repeat").is_null());
    assert!(!js_get_bool(if_fn, "volatile"));
    assert!(js_get_bool(find("NOW"), "volatile"));
}

#[wasm_bindgen_test]
fn test_list_functions_metadata_contents() {
    let wb = Workbook::new(None).unwrap();

    wb.register_function(
        "alpha".to_string(),
        Function::new_with_args("", "return 1;"),
        Some(make_custom_fn_options(
            Some(0.0),
            Some(Some(0.0)),
            Some(false),
            Some(true),
            Some(false),
            Some(false),
        )),
    )
    .unwrap();

    wb.register_function(
        "beta".to_string(),
        Function::new_with_args("x", "return x;"),
        Some(make_custom_fn_options(
            Some(1.0),
            Some(None),
            Some(true),
            Some(false),
            Some(true),
            Some(true),
        )),
    )
    .unwrap();

    let list = wb.list_functions().unwrap();
    assert_eq!(list.length(), 2);

    let alpha: Object = list.get(0).dyn_into().unwrap();
    assert_eq!(js_get_string(&alpha, "name"), "ALPHA");
    assert_eq!(js_get_f64(&alpha, "minArgs"), 0.0);
    assert_eq!(js_get_f64(&alpha, "maxArgs"), 0.0);
    assert!(!js_get_bool(&alpha, "volatile"));
    assert!(js_get_bool(&alpha, "threadSafe"));
    assert!(!js_get_bool(&alpha, "deterministic"));
    assert!(!js_get_bool(&alpha, "allowOverrideBuiltin"));

    let beta: Object = list.get(1).dyn_into().unwrap();
    assert_eq!(js_get_string(&beta, "name"), "BETA");
    assert_eq!(js_get_f64(&beta, "minArgs"), 1.0);
    assert!(js_get(&beta, "maxArgs").is_null());
    assert!(js_get_bool(&beta, "volatile"));
    assert!(!js_get_bool(&beta, "threadSafe"));
    assert!(js_get_bool(&beta, "deterministic"));
    assert!(js_get_bool(&beta, "allowOverrideBuiltin"));
}

#[wasm_bindgen_test]
fn test_changelog_undo_redo() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("S".to_string()).unwrap();
    wb.set_changelog_enabled(true).unwrap();
    wb.set_value("S".to_string(), 1, 1, JsValue::from_f64(10.0))
        .unwrap();
    // Change value in a second op (no explicit action needed)
    wb.set_value("S".to_string(), 1, 1, JsValue::from_f64(20.0))
        .unwrap();

    // Undo: back to 10
    wb.undo().unwrap();
    let sheet = wb.sheet("S".to_string()).unwrap();
    let v = sheet.get_value(1, 1).unwrap();
    assert_eq!(v.as_f64().unwrap(), 10.0);

    // Redo: back to 20
    wb.redo().unwrap();
    let v2 = sheet.get_value(1, 1).unwrap();
    assert_eq!(v2.as_f64().unwrap(), 20.0);
}

const SHEETPORT_MANIFEST: &str = r#"
spec: fio
spec_version: "0.3.0"
manifest:
  id: wasm-sheetport-tests
  name: WASM SheetPort Session Tests
  workbook:
    uri: memory://wasm-sheetport.xlsx
    locale: en-US
    date_system: 1900
ports:
  - id: demand
    dir: in
    shape: scalar
    location:
      a1: Inputs!A1
    schema:
      type: number
  - id: mix
    dir: in
    shape: record
    location:
      a1: Inputs!B1:C1
    schema:
      kind: record
      fields:
        qty:
          type: integer
          location:
            a1: Inputs!B1
          constraints:
            min: 0
        label:
          type: string
          location:
            a1: Inputs!C1
    default:
      qty: 1
      label: seed
  - id: plan_output
    dir: out
    shape: scalar
    location:
      a1: Outputs!A1
    schema:
      type: number
"#;

const NOW_TODAY_MANIFEST: &str = r#"
spec: fio
spec_version: "0.3.0"
manifest:
  id: wasm-deterministic-sheetport-tests
  name: WASM Deterministic SheetPort Tests
  workbook:
    uri: memory://wasm-deterministic-sheetport.xlsx
    locale: en-US
    date_system: 1900
ports:
  - id: now_value
    dir: out
    shape: scalar
    location:
      a1: Outputs!A1
    schema:
      type: number
  - id: today_value
    dir: out
    shape: scalar
    location:
      a1: Outputs!A2
    schema:
      type: number
"#;

fn build_sheetport_workbook() -> Workbook {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Inputs".to_string()).unwrap();
    wb.add_sheet("Outputs".to_string()).unwrap();

    wb.set_value("Inputs".to_string(), 1, 1, JsValue::from_f64(120.0))
        .unwrap();
    wb.set_value("Inputs".to_string(), 1, 2, JsValue::from_f64(3.0))
        .unwrap();
    wb.set_value("Inputs".to_string(), 1, 3, JsValue::from_str("seed"))
        .unwrap();
    wb.set_value("Outputs".to_string(), 1, 1, JsValue::from_f64(42.0))
        .unwrap();
    wb
}

fn build_now_today_workbook() -> Workbook {
    let wb = Workbook::new(None).unwrap();
    wb.set_temporal_egress("serial".to_string()).unwrap();
    wb.add_sheet("Outputs".to_string()).unwrap();
    wb.set_formula("Outputs".to_string(), 1, 1, "NOW()".to_string())
        .unwrap();
    wb.set_formula("Outputs".to_string(), 2, 1, "TODAY()".to_string())
        .unwrap();
    wb
}

#[wasm_bindgen_test]
fn test_sheetport_session_read_write_roundtrip() {
    let wb = build_sheetport_workbook();
    let mut session =
        SheetPortSession::from_manifest_yaml(SHEETPORT_MANIFEST.to_string(), &wb).unwrap();

    let inputs = session.read_inputs().unwrap();
    let inputs_obj: js_sys::Object = inputs.into();
    let demand = js_sys::Reflect::get(&inputs_obj, &JsValue::from_str("demand"))
        .unwrap()
        .as_f64()
        .unwrap();
    assert_eq!(demand, 120.0);

    let mix = js_sys::Reflect::get(&inputs_obj, &JsValue::from_str("mix"))
        .unwrap()
        .dyn_into::<js_sys::Object>()
        .unwrap();
    let qty = js_sys::Reflect::get(&mix, &JsValue::from_str("qty"))
        .unwrap()
        .as_f64()
        .unwrap();
    assert_eq!(qty, 3.0);
    let label = js_sys::Reflect::get(&mix, &JsValue::from_str("label"))
        .unwrap()
        .as_string()
        .unwrap();
    assert_eq!(label, "seed");

    let ports = session
        .describe_ports()
        .unwrap()
        .dyn_into::<js_sys::Array>()
        .unwrap();
    assert_eq!(ports.length(), 3);

    let updates = js_sys::Object::new();
    let _ = js_sys::Reflect::set(
        &updates,
        &JsValue::from_str("demand"),
        &JsValue::from_f64(250.5),
    );
    let mix_update = js_sys::Object::new();
    let _ = js_sys::Reflect::set(
        &mix_update,
        &JsValue::from_str("qty"),
        &JsValue::from_f64(7.0),
    );
    let _ = js_sys::Reflect::set(
        &updates,
        &JsValue::from_str("mix"),
        &JsValue::from(mix_update),
    );
    session.write_inputs(JsValue::from(updates)).unwrap();

    let refreshed = session
        .read_inputs()
        .unwrap()
        .dyn_into::<js_sys::Object>()
        .unwrap();
    let demand_after = js_sys::Reflect::get(&refreshed, &JsValue::from_str("demand"))
        .unwrap()
        .as_f64()
        .unwrap();
    assert_eq!(demand_after, 250.5);
    let mix_after = js_sys::Reflect::get(&refreshed, &JsValue::from_str("mix"))
        .unwrap()
        .dyn_into::<js_sys::Object>()
        .unwrap();
    let qty_after = js_sys::Reflect::get(&mix_after, &JsValue::from_str("qty"))
        .unwrap()
        .as_f64()
        .unwrap();
    assert_eq!(qty_after, 7.0);
    let label_after = js_sys::Reflect::get(&mix_after, &JsValue::from_str("label"))
        .unwrap()
        .as_string()
        .unwrap();
    assert_eq!(label_after, "seed");

    // Workbook reflects updates
    let sheet = wb.sheet("Inputs".to_string()).unwrap();
    let stored = sheet.get_value(1, 1).unwrap();
    assert_eq!(stored.as_f64().unwrap(), 250.5);

    let outputs = session.evaluate_once(JsValue::UNDEFINED).unwrap();
    let outputs_obj: js_sys::Object = outputs.into();
    let plan_output = js_sys::Reflect::get(&outputs_obj, &JsValue::from_str("plan_output"))
        .unwrap()
        .as_f64()
        .unwrap();
    assert_eq!(plan_output, 42.0);
}

#[wasm_bindgen_test]
fn test_sheetport_session_constraint_error() {
    let wb = build_sheetport_workbook();
    let mut session =
        SheetPortSession::from_manifest_yaml(SHEETPORT_MANIFEST.to_string(), &wb).unwrap();

    let updates = js_sys::Object::new();
    let mix_update = js_sys::Object::new();
    let _ = js_sys::Reflect::set(
        &mix_update,
        &JsValue::from_str("qty"),
        &JsValue::from_f64(-4.0),
    );
    let _ = js_sys::Reflect::set(
        &updates,
        &JsValue::from_str("mix"),
        &JsValue::from(mix_update),
    );

    let err = session.write_inputs(JsValue::from(updates)).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    let kind = js_sys::Reflect::get(error.as_ref(), &JsValue::from_str("kind"))
        .unwrap()
        .as_string()
        .unwrap();
    assert_eq!(kind, "ConstraintViolation");

    let violations = js_sys::Reflect::get(error.as_ref(), &JsValue::from_str("violations"))
        .unwrap()
        .dyn_into::<js_sys::Array>()
        .unwrap();
    assert!(violations.length() > 0);
}

#[wasm_bindgen_test]
fn test_sheetport_session_supports_deterministic_timestamp_and_timezone() {
    let wb = build_now_today_workbook();
    let mut session =
        SheetPortSession::from_manifest_yaml(NOW_TODAY_MANIFEST.to_string(), &wb).unwrap();

    let first_options = Object::new();
    set_prop(
        &first_options,
        "deterministicTimestampUtc",
        js_sys::Date::new(&JsValue::from_str("2025-01-15T10:00:00Z")).into(),
    );
    set_prop(
        &first_options,
        "deterministicTimezone",
        JsValue::from_str("utc"),
    );
    let first: Object = session
        .evaluate_once(first_options.into())
        .unwrap()
        .dyn_into()
        .unwrap();

    let second_options = Object::new();
    set_prop(
        &second_options,
        "deterministicTimestampUtc",
        JsValue::from_str("2025-01-15T10:00:00Z"),
    );
    set_prop(
        &second_options,
        "deterministicTimezone",
        JsValue::from_f64(0.0),
    );
    let second: Object = session
        .evaluate_once(second_options.into())
        .unwrap()
        .dyn_into()
        .unwrap();

    assert_eq!(
        js_get_f64(&first, "now_value"),
        js_get_f64(&second, "now_value")
    );
    assert_eq!(
        js_get_f64(&first, "today_value"),
        js_get_f64(&second, "today_value")
    );

    let different_options = Object::new();
    set_prop(
        &different_options,
        "deterministicTimestampUtc",
        JsValue::from_str("2025-01-16T10:00:00Z"),
    );
    set_prop(
        &different_options,
        "deterministicTimezone",
        JsValue::from_str("utc"),
    );
    let different: Object = session
        .evaluate_once(different_options.into())
        .unwrap()
        .dyn_into()
        .unwrap();

    assert_ne!(
        js_get_f64(&first, "now_value"),
        js_get_f64(&different, "now_value")
    );
    assert_ne!(
        js_get_f64(&first, "today_value"),
        js_get_f64(&different, "today_value")
    );
}

#[wasm_bindgen_test]
fn test_sheetport_session_rejects_timezone_without_timestamp() {
    let wb = build_now_today_workbook();
    let mut session =
        SheetPortSession::from_manifest_yaml(NOW_TODAY_MANIFEST.to_string(), &wb).unwrap();

    let options = Object::new();
    set_prop(&options, "deterministicTimezone", JsValue::from_str("utc"));
    let err = session.evaluate_once(options.into()).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("requires deterministicTimestampUtc")
    );
}

#[wasm_bindgen_test]
fn test_sheetport_session_rejects_non_integer_rng_seed() {
    let wb = build_sheetport_workbook();
    let mut session =
        SheetPortSession::from_manifest_yaml(SHEETPORT_MANIFEST.to_string(), &wb).unwrap();

    let options = Object::new();
    set_prop(&options, "rngSeed", JsValue::from_f64(1.5));
    let err = session.evaluate_once(options.into()).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("non-negative safe integer")
    );
}

const CYCLE_TELEMETRY_KEYS: [&str; 12] = [
    "staticSccs",
    "phantomSccs",
    "liveCyclesWitnessed",
    "circCellsStamped",
    "settlePassesTotal",
    "maxPassesSingleScc",
    "iteratedSccs",
    "convergedSccs",
    "cappedSccs",
    "maxAbsDeltaAtStop",
    "nanConverged",
    "elapsedMs",
];

#[wasm_bindgen_test]
fn test_constructor_without_options_constructs_and_evaluates() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();
    wb.set_value("Sheet1".to_string(), 1, 1, JsValue::from_f64(2.0))
        .unwrap();
    wb.set_formula("Sheet1".to_string(), 1, 2, "=A1*3".to_string())
        .unwrap();

    let value = wb.evaluate_cell("Sheet1".to_string(), 1, 2).unwrap();
    assert_eq!(value.as_f64().unwrap(), 6.0);
}

#[wasm_bindgen_test]
fn test_constructor_with_iterate_options_converges_and_reports_telemetry() {
    let options = Object::new();
    set_prop(&options, "cyclePolicy", JsValue::from_str("iterate"));
    set_prop(&options, "iterateMaxIterations", JsValue::from_f64(50.0));
    set_prop(&options, "iterateMaxChange", JsValue::from_f64(0.0001));

    let wb = Workbook::new(Some(options.into())).unwrap();
    wb.add_sheet("S".to_string()).unwrap();
    // Convergent circular pair: A1 = B1*0.5 + 1, B1 = A1*0.5 + 1 -> both 2.
    wb.set_formula("S".to_string(), 1, 1, "=B1*0.5+1".to_string())
        .unwrap();
    wb.set_formula("S".to_string(), 1, 2, "=A1*0.5+1".to_string())
        .unwrap();
    wb.evaluate_all().unwrap();

    let sheet = wb.sheet("S".to_string()).unwrap();
    let a1 = sheet.get_value(1, 1).unwrap().as_f64().unwrap();
    let b1 = sheet.get_value(1, 2).unwrap().as_f64().unwrap();
    assert!(
        (a1 - 2.0).abs() < 0.01,
        "A1 should converge near 2, got {a1}"
    );
    assert!(
        (b1 - 2.0).abs() < 0.01,
        "B1 should converge near 2, got {b1}"
    );

    let telemetry: Object = wb.last_cycle_telemetry().unwrap().dyn_into().unwrap();
    assert!(js_get_f64(&telemetry, "iteratedSccs") >= 1.0);
    assert!(js_get_f64(&telemetry, "convergedSccs") >= 1.0);
}

#[wasm_bindgen_test]
fn test_max_eval_time_ms_load_option_is_applied() {
    let options = Object::new();
    set_prop(&options, "maxEvalTimeMs", JsValue::from_f64(0.0));
    let wb = Workbook::new(Some(options.into())).unwrap();
    wb.add_sheet("S".to_string()).unwrap();
    wb.set_formula("S".to_string(), 1, 1, "=1+1".to_string())
        .unwrap();

    let error: js_sys::Error = wb.evaluate_all().unwrap_err().dyn_into().unwrap();
    assert_eq!(
        Reflect::get(error.as_ref(), &JsValue::from_str("resource_reason"))
            .unwrap()
            .as_string()
            .unwrap(),
        "deadline"
    );
}

#[wasm_bindgen_test]
fn test_evaluation_resource_error_preserves_wasm_detail() {
    let options = Object::new();
    set_prop(&options, "maxWorkUnits", JsValue::from_f64(0.0));
    let wb = Workbook::new(Some(options.into())).unwrap();
    wb.add_sheet("S".to_string()).unwrap();
    wb.set_formula("S".to_string(), 1, 1, "=1+1".to_string())
        .unwrap();

    let error: js_sys::Error = wb.evaluate_all().unwrap_err().dyn_into().unwrap();
    assert_eq!(
        Reflect::get(error.as_ref(), &JsValue::from_str("kind"))
            .unwrap()
            .as_string()
            .unwrap(),
        "Engine"
    );
    assert_eq!(
        Reflect::get(error.as_ref(), &JsValue::from_str("excel_kind"))
            .unwrap()
            .as_string()
            .unwrap(),
        "#N/IMPL!"
    );
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("evaluation resource exhausted")
    );
    assert_eq!(
        Reflect::get(error.as_ref(), &JsValue::from_str("resource_reason"))
            .unwrap()
            .as_string()
            .unwrap(),
        "work_units"
    );
    assert_eq!(
        Reflect::get(error.as_ref(), &JsValue::from_str("limit"))
            .unwrap()
            .as_string()
            .unwrap(),
        "0"
    );
    let observed = Reflect::get(error.as_ref(), &JsValue::from_str("observed"))
        .unwrap()
        .as_string()
        .unwrap();
    assert!(observed.parse::<u64>().unwrap() > 0);
    assert!(
        Reflect::get(error.as_ref(), &JsValue::from_str("request_id"))
            .unwrap()
            .as_string()
            .is_some()
    );

    let sheet = wb.sheet("S".to_string()).unwrap();
    let sheet_error: js_sys::Error = sheet.evaluate_cell(1, 1).unwrap_err().dyn_into().unwrap();
    assert_eq!(
        Reflect::get(sheet_error.as_ref(), &JsValue::from_str("kind"))
            .unwrap()
            .as_string()
            .unwrap(),
        "Engine"
    );
    assert_eq!(
        Reflect::get(sheet_error.as_ref(), &JsValue::from_str("excel_kind"))
            .unwrap()
            .as_string()
            .unwrap(),
        "#N/IMPL!"
    );

    let manifest = r#"
spec: fio
spec_version: "0.3.0"
manifest:
  id: wasm-resource-sheetport
  name: WASM Resource SheetPort
  workbook:
    uri: memory://wasm-resource-sheetport.xlsx
    locale: en-US
    date_system: 1900
ports:
  - id: result
    dir: out
    shape: scalar
    location:
      a1: S!A1
    schema:
      type: number
"#;
    let mut session = SheetPortSession::from_manifest_yaml(manifest.to_string(), &wb).unwrap();
    let sheetport_error: js_sys::Error = session
        .evaluate_once(JsValue::UNDEFINED)
        .unwrap_err()
        .dyn_into()
        .unwrap();
    assert_eq!(
        Reflect::get(sheetport_error.as_ref(), &JsValue::from_str("kind"))
            .unwrap()
            .as_string()
            .unwrap(),
        "Workbook"
    );
    assert_eq!(
        Reflect::get(
            sheetport_error.as_ref(),
            &JsValue::from_str("workbook_kind")
        )
        .unwrap()
        .as_string()
        .unwrap(),
        "Engine"
    );
    assert_eq!(
        Reflect::get(sheetport_error.as_ref(), &JsValue::from_str("excel_kind"))
            .unwrap()
            .as_string()
            .unwrap(),
        "#N/IMPL!"
    );
    assert!(
        sheetport_error
            .message()
            .as_string()
            .unwrap()
            .contains("evaluation resource exhausted")
    );
}

#[wasm_bindgen_test]
fn test_constructor_with_invalid_cycle_policy_throws() {
    let options = Object::new();
    set_prop(&options, "cyclePolicy", JsValue::from_str("bogus"));

    let err = Workbook::new(Some(options.into()))
        .err()
        .expect("constructor should reject bogus cyclePolicy");
    let error: js_sys::Error = err.dyn_into().unwrap();
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("invalid cyclePolicy")
    );
}

#[wasm_bindgen_test]
fn test_last_cycle_telemetry_without_cycles_is_all_zero() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Sheet1".to_string()).unwrap();
    wb.set_value("Sheet1".to_string(), 1, 1, JsValue::from_f64(1.0))
        .unwrap();
    wb.set_formula("Sheet1".to_string(), 1, 2, "=A1+1".to_string())
        .unwrap();
    wb.evaluate_all().unwrap();

    let telemetry: Object = wb.last_cycle_telemetry().unwrap().dyn_into().unwrap();
    for key in CYCLE_TELEMETRY_KEYS {
        assert!(
            Reflect::has(&telemetry, &JsValue::from_str(key)).unwrap(),
            "telemetry should expose key {key}"
        );
        assert_eq!(
            js_get_f64(&telemetry, key),
            0.0,
            "telemetry key {key} should be zero without cycles"
        );
    }
}

#[wasm_bindgen_test]
fn test_sheetport_session_surfaces_local_timezone_determinism_error() {
    let wb = build_now_today_workbook();
    let mut session =
        SheetPortSession::from_manifest_yaml(NOW_TODAY_MANIFEST.to_string(), &wb).unwrap();

    let options = Object::new();
    set_prop(
        &options,
        "deterministicTimestampUtc",
        JsValue::from_str("2025-01-15T10:00:00Z"),
    );
    set_prop(
        &options,
        "deterministicTimezone",
        JsValue::from_str("local"),
    );
    let err = session.evaluate_once(options.into()).unwrap_err();
    let error: js_sys::Error = err.dyn_into().unwrap();
    let kind = js_sys::Reflect::get(error.as_ref(), &JsValue::from_str("kind"))
        .unwrap()
        .as_string()
        .unwrap();
    assert_eq!(kind, "Engine");
    assert!(
        error
            .message()
            .as_string()
            .unwrap()
            .contains("Deterministic mode forbids `Local` timezone")
    );
}

#[wasm_bindgen_test]
fn test_computed_date_native_by_default_and_serial_opt_out() {
    let wb = Workbook::new(None).unwrap();
    let sheet = wb.sheet("Sheet1".to_string()).unwrap();
    sheet
        .set_formula(1, 1, "=DATE(2024,12,1)".to_string())
        .unwrap();
    wb.evaluate_all().unwrap();

    let native = sheet.get_value(1, 1).unwrap();
    assert!(native.is_instance_of::<js_sys::Date>());

    wb.set_temporal_egress("serial".to_string()).unwrap();
    assert_eq!(sheet.get_value(1, 1).unwrap().as_f64(), Some(45_627.0));
}

// Deliberately duplicated in the WASM test: fixed timestamps and stored inputs
// make native/WASM input drift detectable independently of compression.
#[wasm_bindgen_test]
fn test_recalculate_cse_retains_extent_without_metadata() {
    let input = Uint8Array::from(facade_array_fixture(false, true).as_slice());
    let result: Object = recalculate_xlsx_bytes(input, None, JsValue::UNDEFINED)
        .unwrap()
        .unchecked_into();
    let bytes: Uint8Array = js_get(&result, "bytes").dyn_into().unwrap();
    let output = bytes.to_vec();
    let mut archive = zip::ZipArchive::new(Cursor::new(&output)).unwrap();
    assert!(archive.by_name("xl/metadata.xml").is_err());
    let mut xml = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut xml)
        .unwrap();
    assert!(xml.contains("ref=\"C2:C4\""));
    assert!(!xml.contains(" cm="));
    assert!(xml.contains("#REF!"));
    let repeated: Object = recalculate_xlsx_bytes(bytes, None, JsValue::UNDEFINED)
        .unwrap()
        .unchecked_into();
    let bytes: Uint8Array = js_get(&repeated, "bytes").dyn_into().unwrap();
    assert_eq!(bytes.to_vec(), output);
}

fn facade_spill_fixture(grow: bool) -> Vec<u8> {
    facade_array_fixture(grow, false)
}

fn facade_array_fixture(grow: bool, cse: bool) -> Vec<u8> {
    let main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
    let office = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
    let rels = "http://schemas.openxmlformats.org/package/2006/relationships";
    let metadata_rel = if grow {
        format!(
            "<Relationship Id=\"rId2\" Type=\"{office}/sheetMetadata\" Target=\"metadata.xml\"/>"
        )
    } else {
        String::new()
    };
    let metadata_type = if grow {
        "<Override PartName=\"/xl/metadata.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheetMetadata+xml\"/>"
    } else {
        ""
    };
    let anchor = if grow { " cm=\"1\"" } else { "" };
    let array = if grow || cse {
        " t=\"array\" ref=\"C2:C4\""
    } else {
        ""
    };
    let children = if grow {
        "<row r=\"3\"><c r=\"C3\"><v>2</v></c></row><row r=\"4\"><c r=\"C4\"><v>3</v></c></row>"
    } else {
        ""
    };
    let mut parts = vec![
        (
            "[Content_Types].xml",
            format!(
                "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/><Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/>{metadata_type}</Types>"
            ),
        ),
        (
            "_rels/.rels",
            format!(
                "<Relationships xmlns=\"{rels}\"><Relationship Id=\"rId1\" Type=\"{office}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>"
            ),
        ),
        (
            "xl/workbook.xml",
            format!(
                "<workbook xmlns=\"{main}\" xmlns:r=\"{office}\"><sheets><sheet name=\"Sheet1\" sheetId=\"1\" r:id=\"rId1\"/></sheets></workbook>"
            ),
        ),
        (
            "xl/_rels/workbook.xml.rels",
            format!(
                "<Relationships xmlns=\"{rels}\"><Relationship Id=\"rId1\" Type=\"{office}/worksheet\" Target=\"worksheets/sheet1.xml\"/>{metadata_rel}</Relationships>"
            ),
        ),
        (
            "xl/worksheets/sheet1.xml",
            format!(
                "<worksheet xmlns=\"{main}\"><dimension ref=\"B1:C10\"/><sheetData><row r=\"1\"><c r=\"B1\"><v>{}</v></c></row><row r=\"2\"><c r=\"C2\"{anchor}><f{array}>_xlfn.SEQUENCE($B$1)</f><v>99</v></c></row>{children}<row r=\"9\"><c r=\"C9\"><f>SUM(C2#)</f><v>99</v></c></row><row r=\"10\"><c r=\"C10\"><f>SUM(_xlfn.ANCHORARRAY(C2))</f><v>99</v></c></row></sheetData></worksheet>",
                if grow { 5 } else { 3 }
            ),
        ),
    ];
    if grow {
        parts.push(("xl/metadata.xml", format!("<metadata xmlns=\"{main}\" xmlns:xda=\"http://schemas.microsoft.com/office/spreadsheetml/2017/dynamicarray\"><metadataTypes count=\"1\"><metadataType name=\"XLDAPR\" minSupportedVersion=\"120000\" cellMeta=\"1\"/></metadataTypes><futureMetadata name=\"XLDAPR\" count=\"1\"><bk><extLst><ext uri=\"{{bdbb8cdc-fa1e-496e-a857-3c3f30c029c3}}\"><xda:dynamicArrayProperties fDynamic=\"1\" fCollapsed=\"0\"/></ext></extLst></bk></futureMetadata><cellMetadata count=\"1\"><bk><rc t=\"1\" v=\"0\"/></bk></cellMetadata></metadata>")));
    }
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Stored)
        .last_modified_time(zip::DateTime::from_date_and_time(2020, 1, 2, 3, 4, 6).unwrap())
        // zip otherwise records the host OS (DOS on Windows, Unix elsewhere)
        // in "version made by", which would change the digests per platform.
        .system(zip::System::Unix);
    for (name, body) in parts {
        zip.start_file(name, options).unwrap();
        std::io::Write::write_all(&mut zip, body.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

fn facade_digest(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}

// The native workbook test pins these same input/output length and FNV digests.
// This compares package bytes across targets without adding hash dependencies.
#[wasm_bindgen_test]
fn test_source_spill_new_and_grow_match_native_bytes() {
    for (grow, input_len, input_hash, output_len, output_hash) in [
        (false, 2120, 0x294121765944cf03, 3004, 0xe616d27aa207a8ea),
        (true, 3140, 0x3ce6d5315a538805, 3217, 0x2ab4247034ff1dcf),
    ] {
        let input = facade_spill_fixture(grow);
        assert_eq!(
            (input.len(), facade_digest(&input)),
            (input_len, input_hash)
        );
        let result: Object =
            recalculate_xlsx_bytes(Uint8Array::from(input.as_slice()), None, JsValue::UNDEFINED)
                .unwrap()
                .dyn_into()
                .unwrap();
        let bytes: Uint8Array = js_get(&result, "bytes").dyn_into().unwrap();
        let output = bytes.to_vec();
        assert_eq!(
            (output.len(), facade_digest(&output)),
            (output_len, output_hash)
        );
        assert_eq!(js_get_f64(&result, "formula_cells"), 3.0);
        assert_eq!(js_get_f64(&result, "cache_cells_changed"), 5.0);
        assert_eq!(js_get_f64(&result, "worksheet_parts_changed"), 1.0);
        let summary: Object = js_get(&result, "summary").dyn_into().unwrap();
        assert_eq!(js_get_f64(&summary, "evaluated"), 3.0);
        assert_eq!(js_get_string(&summary, "status"), "success");
        let repeated: Object = recalculate_xlsx_bytes(bytes, None, JsValue::UNDEFINED)
            .unwrap()
            .dyn_into()
            .unwrap();
        let repeated_bytes: Uint8Array = js_get(&repeated, "bytes").dyn_into().unwrap();
        assert_eq!(repeated_bytes.to_vec(), output);
        assert_eq!(js_get_f64(&repeated, "cache_cells_changed"), 0.0);
    }
}

#[wasm_bindgen_test]
fn test_source_table_hydrates_before_formula_ingestion() {
    use std::io::{Cursor, Read, Write};
    let input = facade_spill_fixture(false);
    let mut archive = zip::ZipArchive::new(Cursor::new(input)).unwrap();
    let mut parts = std::collections::BTreeMap::new();
    for i in 0..archive.len() {
        let mut file = archive.by_index(i).unwrap();
        let mut body = String::new();
        file.read_to_string(&mut body).unwrap();
        parts.insert(
            file.name().expect("fixture ZIP entry name").into_owned(),
            body,
        );
    }
    let sheet = parts.get_mut("xl/worksheets/sheet1.xml").unwrap();
    *sheet = sheet.replace("_xlfn.SEQUENCE($B$1)", "SUM(Table1[Qty])")
        .replace("<row r=\"2\">", "<row r=\"2\"><c r=\"B2\"><v>2</v></c>")
        .replace("</sheetData>", "</sheetData><tableParts count=\"1\"><tablePart xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\" r:id=\"rId1\"/></tableParts>");
    let types = parts.get_mut("[Content_Types].xml").unwrap();
    *types = types.replace("</Types>", "<Override PartName=\"/xl/tables/table1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.table+xml\"/></Types>");
    parts.insert("xl/worksheets/_rels/sheet1.xml.rels".into(), "<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\"><Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/table\" Target=\"../tables/table1.xml\"/></Relationships>".into());
    let table = "<table xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" id=\"1\" name=\"Table1\" displayName=\"Table1\" ref=\"B1:B3\" headerRowCount=\"0\"><tableColumns count=\"1\"><tableColumn id=\"1\" name=\"Qty\"/></tableColumns></table>";
    parts.insert("xl/tables/table1.xml".into(), table.into());
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, body) in parts {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(body.as_bytes()).unwrap();
    }
    let input = zip.finish().unwrap().into_inner();
    let result: Object =
        recalculate_xlsx_bytes(Uint8Array::from(input.as_slice()), None, JsValue::UNDEFINED)
            .unwrap()
            .dyn_into()
            .unwrap();
    let bytes: Uint8Array = js_get(&result, "bytes").dyn_into().unwrap();
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes.to_vec())).unwrap();
    let mut sheet = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut sheet)
        .unwrap();
    assert!(sheet.contains("SUM(Table1[Qty])</f><v>5</v>"), "{sheet}");
    let mut preserved = String::new();
    archive
        .by_name("xl/tables/table1.xml")
        .unwrap()
        .read_to_string(&mut preserved)
        .unwrap();
    assert_eq!(preserved, table);
    let repeated: Object = recalculate_xlsx_bytes(bytes.clone(), None, JsValue::UNDEFINED)
        .unwrap()
        .dyn_into()
        .unwrap();
    let repeated_bytes: Uint8Array = js_get(&repeated, "bytes").dyn_into().unwrap();
    assert_eq!(repeated_bytes.to_vec(), bytes.to_vec());
}

/// The default fixture with its worksheet replaced by TODAY/NOW/RAND formulas.
fn volatile_fixture_xlsx_bytes() -> Vec<u8> {
    let source = build_fixture_xlsx_bytes();
    let mut archive = zip::ZipArchive::new(Cursor::new(&source)).unwrap();
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    for i in 0..archive.len() {
        let mut file = archive.by_index(i).unwrap();
        let name = file.name().expect("fixture ZIP entry name").into_owned();
        let mut contents = String::new();
        file.read_to_string(&mut contents).unwrap();
        if name == "xl/worksheets/sheet1.xml" {
            contents = r#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><dimension ref="A1:A3"/><sheetData><row r="1"><c r="A1"><f>TODAY()</f><v>0</v></c></row><row r="2"><c r="A2"><f>NOW()</f><v>0</v></c></row><row r="3"><c r="A3"><f>RAND()</f><v>0</v></c></row></sheetData></worksheet>"#.to_owned();
        }
        zip.start_file(name, SimpleFileOptions::default()).unwrap();
        zip.write_all(contents.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

fn cached_value(bytes: &Uint8Array, cell: &str) -> f64 {
    let output = bytes.to_vec();
    let mut archive = zip::ZipArchive::new(Cursor::new(&output)).unwrap();
    let mut xml = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut xml)
        .unwrap();
    let start = xml.find(&format!("<c r=\"{cell}\"")).unwrap();
    let cell = &xml[start..start + xml[start..].find("</c>").unwrap()];
    let value = &cell[cell.find("<v>").unwrap() + 3..];
    value[..value.find("</v>").unwrap()].parse().unwrap()
}

#[wasm_bindgen_test]
fn test_recalculate_xlsx_bytes_reproducibility_options_and_echo() {
    let options = Object::new();
    Reflect::set(
        &options,
        &JsValue::from_str("deterministicTimestampUtc"),
        &JsValue::from_str("2026-03-01T23:30:00Z"),
    )
    .unwrap();
    Reflect::set(
        &options,
        &JsValue::from_str("deterministicTimezone"),
        &JsValue::from_str("+01:00"),
    )
    .unwrap();
    Reflect::set(
        &options,
        &JsValue::from_str("rngSeed"),
        &JsValue::from_f64(42.0),
    )
    .unwrap();
    let run = |options: &JsValue| -> Object {
        recalculate_xlsx_bytes(
            Uint8Array::from(volatile_fixture_xlsx_bytes().as_slice()),
            None,
            options.clone(),
        )
        .unwrap()
        .unchecked_into()
    };
    let first = run(&options.clone().into());
    let second = run(&options.clone().into());
    let bytes = |result: &Object| -> Uint8Array { js_get(result, "bytes").unchecked_into() };
    assert_eq!(bytes(&first).to_vec(), bytes(&second).to_vec());
    // 2026-03-02 00:30 at +01:00: serial 46083 + 0.5/24.
    assert_eq!(cached_value(&bytes(&first), "A1"), 46083.0);
    assert!((cached_value(&bytes(&first), "A2") - (46083.0 + 0.5 / 24.0)).abs() < 1e-9);
    let clock: Object = js_get(&first, "clock").unchecked_into();
    assert_eq!(js_get_string(&clock, "now"), "2026-03-02T00:30:00+01:00");
    assert_eq!(js_get_string(&clock, "timezone"), "+01:00");
    assert_eq!(js_get(&clock, "fixed").as_bool(), Some(true));
    let seed = js_get(&first, "seed");
    assert!(seed.is_bigint());
    assert_eq!(js_sys::BigInt::from(seed).to_string(10).unwrap(), "42");
    // A different seed changes RAND; the echoed default seed (a bigint beyond
    // Number.MAX_SAFE_INTEGER) reproduces a default run.
    Reflect::set(
        &options,
        &JsValue::from_str("rngSeed"),
        &JsValue::from_f64(43.0),
    )
    .unwrap();
    let other = run(&options.clone().into());
    assert_ne!(
        cached_value(&bytes(&first), "A3"),
        cached_value(&bytes(&other), "A3")
    );
    let default = run(&JsValue::UNDEFINED);
    let default_clock: Object = js_get(&default, "clock").unchecked_into();
    assert_eq!(js_get(&default_clock, "fixed").as_bool(), Some(false));
    assert_eq!(js_get_string(&default_clock, "timezone"), "Local");
    let now = js_get_string(&default_clock, "now");
    let replay = Object::new();
    Reflect::set(
        &replay,
        &JsValue::from_str("rngSeed"),
        &js_get(&default, "seed"),
    )
    .unwrap();
    Reflect::set(
        &replay,
        &JsValue::from_str("deterministicTimestampUtc"),
        &JsValue::from_str(&now),
    )
    .unwrap();
    let offset_seconds = chrono::DateTime::parse_from_rfc3339(&now)
        .unwrap()
        .offset()
        .local_minus_utc();
    Reflect::set(
        &replay,
        &JsValue::from_str("deterministicTimezone"),
        &JsValue::from_f64(offset_seconds.into()),
    )
    .unwrap();
    let replayed = run(&replay.into());
    assert_eq!(bytes(&default).to_vec(), bytes(&replayed).to_vec());
    // Invalid options are rejected before any work.
    for (key, value) in [
        ("rngSeed", JsValue::from_f64(-1.0)),
        ("deterministicTimezone", JsValue::from_str("utc")),
        (
            "deterministicTimestampUtc",
            JsValue::from_str("2026-03-01T23:30:00"),
        ),
    ] {
        let bad = Object::new();
        Reflect::set(&bad, &JsValue::from_str(key), &value).unwrap();
        assert!(
            recalculate_xlsx_bytes(
                Uint8Array::from(volatile_fixture_xlsx_bytes().as_slice()),
                None,
                bad.into(),
            )
            .is_err(),
            "{key}"
        );
    }
}

/// `C1 = [1]Prices!B2*2`, with Excel's cached value 21 for the linked cell.
fn external_link_fixture_xlsx_bytes() -> Vec<u8> {
    external_link_fixture_with(r#"<c r="C1"><f>[1]Prices!B2*2</f><v>0</v></c>"#)
}

/// The same linked workbook with `c1` as its C1 cell.
fn external_link_fixture_with(c1: &str) -> Vec<u8> {
    const OFFICE: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
    let base = build_fixture_with_c1("Sheet1", c1);
    let mut source = zip::ZipArchive::new(Cursor::new(base)).unwrap();
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    for i in 0..source.len() {
        let mut entry = source.by_index(i).unwrap();
        let name = entry.name().expect("fixture ZIP entry name").into_owned();
        let mut xml = String::new();
        entry.read_to_string(&mut xml).unwrap();
        let xml = match name.as_str() {
            "xl/workbook.xml" => xml.replace(
                "</sheets>",
                r#"</sheets><externalReferences><externalReference r:id="rIdLink1"/></externalReferences>"#,
            ),
            "xl/_rels/workbook.xml.rels" => xml.replace(
                "</Relationships>",
                &format!(r#"<Relationship Id="rIdLink1" Type="{OFFICE}/externalLink" Target="externalLinks/externalLink1.xml"/></Relationships>"#),
            ),
            "[Content_Types].xml" => xml.replace(
                "</Types>",
                r#"<Override PartName="/xl/externalLinks/externalLink1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.externalLink+xml"/></Types>"#,
            ),
            _ => xml,
        };
        zip.start_file(name, options).unwrap();
        zip.write_all(xml.as_bytes()).unwrap();
    }
    zip.start_file("xl/externalLinks/externalLink1.xml", options)
        .unwrap();
    zip.write_all(
        format!(
            r#"<externalLink xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><externalBook xmlns:r="{OFFICE}" r:id="rId1"><sheetNames><sheetName val="Prices"/></sheetNames><sheetDataSet><sheetData sheetId="0"><row r="2"><cell r="B2"><v>21</v></cell></row></sheetData></sheetDataSet></externalBook></externalLink>"#
        )
        .as_bytes(),
    )
    .unwrap();
    zip.start_file("xl/externalLinks/_rels/externalLink1.xml.rels", options)
        .unwrap();
    zip.write_all(
        format!(
            r#"<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="{OFFICE}/externalLinkPath" Target="file:///C:/Data/Source.xlsx" TargetMode="External"/></Relationships>"#
        )
        .as_bytes(),
    )
    .unwrap();
    zip.finish().unwrap().into_inner()
}

#[wasm_bindgen_test]
fn test_recalculate_xlsx_bytes_reads_cached_external_link_values() {
    let input = Uint8Array::from(external_link_fixture_xlsx_bytes().as_slice());
    let result: Object = recalculate_xlsx_bytes(input, None, JsValue::UNDEFINED)
        .unwrap()
        .dyn_into()
        .unwrap();
    let links: Object = js_get(&result, "external_links").dyn_into().unwrap();
    assert_eq!(js_get_f64(&links, "links_used"), 1.0);
    assert_eq!(js_get(&links, "refreshed"), JsValue::FALSE);
    assert_eq!(js_get_string(&links, "policy"), "cached");
    let bytes: Uint8Array = js_get(&result, "bytes").dyn_into().unwrap();
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes.to_vec())).unwrap();
    let mut xml = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut xml)
        .unwrap();
    assert!(xml.contains("<v>42</v>"), "{xml}");

    let plain = Uint8Array::from(build_fixture_xlsx_bytes().as_slice());
    let plain: Object = recalculate_xlsx_bytes(plain, None, JsValue::UNDEFINED)
        .unwrap()
        .unchecked_into();
    assert!(js_get(&plain, "external_links").is_undefined());
}

#[wasm_bindgen_test]
fn test_recalculate_xlsx_bytes_external_links_option() {
    let linked = external_link_fixture_xlsx_bytes();
    let run = |bytes: &[u8], policy: JsValue| {
        let options = Object::new();
        set_prop(&options, "externalLinks", policy);
        recalculate_xlsx_bytes(Uint8Array::from(bytes), None, options.into())
    };
    let message = |error: JsValue| -> String {
        error
            .dyn_into::<js_sys::Error>()
            .unwrap()
            .message()
            .as_string()
            .unwrap()
    };
    let cached: Object = run(&linked, JsValue::from_str("cached"))
        .unwrap()
        .dyn_into()
        .unwrap();
    let links: Object = js_get(&cached, "external_links").dyn_into().unwrap();
    assert_eq!(js_get_string(&links, "policy"), "cached");
    let refused = message(run(&linked, JsValue::from_str("refuse")).unwrap_err());
    assert!(refused.contains("external link values"), "{refused}");
    // Links that nothing reads do not refuse.
    let unused = external_link_fixture_with(r#"<c r="C1"><f>1+2</f><v>0</v></c>"#);
    let result: Object = run(&unused, JsValue::from_str("refuse"))
        .unwrap()
        .dyn_into()
        .unwrap();
    assert!(js_get(&result, "external_links").is_undefined());
    for invalid in [JsValue::from_str("refresh"), JsValue::from_f64(1.0)] {
        let error = message(run(&linked, invalid).unwrap_err());
        assert!(error.contains("'cached' or 'refuse'"), "{error}");
    }
}

#[wasm_bindgen_test]
fn test_issue_626_error_objects_date_neg_zero_and_invalid_values() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("S".to_string()).unwrap();
    let sheet = wb.sheet("S".to_string()).unwrap();

    // 1. JSON-style error object { type: "Error", value: "#CIRC!" } via setValues + ERROR.TYPE
    let err_obj = Object::new();
    set_prop(&err_obj, "type", JsValue::from_str("Error"));
    set_prop(&err_obj, "value", JsValue::from_str("#CIRC!"));
    let row = js_sys::Array::new();
    row.push(&err_obj);
    let data = js_sys::Array::new();
    data.push(&row);
    sheet.set_values(1, 1, data).unwrap();
    sheet
        .set_formula(1, 2, "=ERROR.TYPE(A1)".to_string())
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(
        sheet.get_value(1, 1).unwrap().as_string().unwrap(),
        "#CIRC!"
    );
    assert_eq!(sheet.get_value(1, 2).unwrap().as_string().unwrap(), "#N/A");

    // 2. inspectCell-style error object { kind: "error", code: "#N/A" } via setValue
    let trace_err = Object::new();
    set_prop(&trace_err, "kind", JsValue::from_str("error"));
    set_prop(&trace_err, "code", JsValue::from_str("#N/A"));
    sheet.set_value(2, 1, trace_err.into()).unwrap();
    sheet
        .set_formula(2, 2, "=ERROR.TYPE(A2)".to_string())
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(sheet.get_value(2, 1).unwrap().as_string().unwrap(), "#N/A");
    assert_eq!(sheet.get_value(2, 2).unwrap().as_f64().unwrap(), 7.0);

    // 3. Unknown error string MUST throw TypeError (never silently store as text)
    let bad_err = Object::new();
    set_prop(&bad_err, "type", JsValue::from_str("Error"));
    set_prop(&bad_err, "value", JsValue::from_str("#NOPE!"));
    let thrown = sheet.set_value(3, 1, bad_err.into()).unwrap_err();
    assert!(thrown.is_instance_of::<js_sys::TypeError>());

    // 4. Plain unrecognized object and nested arrays are rejected with TypeError
    let plain = Object::new();
    set_prop(&plain, "foo", JsValue::from_str("bar"));
    let thrown = sheet.set_value(3, 1, plain.into()).unwrap_err();
    assert!(thrown.is_instance_of::<js_sys::TypeError>());

    let nested = js_sys::Array::new();
    nested.push(&JsValue::from_f64(1.0));
    let thrown = sheet.set_value(3, 1, nested.into()).unwrap_err();
    assert!(thrown.is_instance_of::<js_sys::TypeError>());

    // 5. JS Date: UTC midnight -> Date, non-midnight -> DateTime, invalid Date -> #NUM!
    let midnight = js_sys::Date::new(&JsValue::from_str("2024-01-15T00:00:00.000Z"));
    sheet.set_value(4, 1, midnight.into()).unwrap();
    let got_midnight = sheet.get_value(4, 1).unwrap();
    let got_midnight_date: js_sys::Date = got_midnight.dyn_into().unwrap();
    assert_eq!(
        got_midnight_date.to_iso_string().as_string().unwrap(),
        "2024-01-15T00:00:00.000Z"
    );

    let dt = js_sys::Date::new(&JsValue::from_str("2024-01-15T12:30:00.000Z"));
    sheet.set_value(5, 1, dt.into()).unwrap();
    let got_dt = sheet.get_value(5, 1).unwrap();
    let got_dt_date: js_sys::Date = got_dt.dyn_into().unwrap();
    assert_eq!(
        got_dt_date.to_iso_string().as_string().unwrap(),
        "2024-01-15T12:30:00.000Z"
    );

    let invalid_date = js_sys::Date::new(&JsValue::from_f64(f64::NAN));
    sheet.set_value(6, 1, invalid_date.into()).unwrap();
    assert_eq!(sheet.get_value(6, 1).unwrap().as_string().unwrap(), "#NUM!");

    // 6. -0.0 preserves its negative sign bit instead of coercing to Int(0)
    sheet.set_value(7, 1, JsValue::from_f64(-0.0)).unwrap();
    let neg_zero = sheet.get_value(7, 1).unwrap().as_f64().unwrap();
    assert_eq!(neg_zero, 0.0);
    assert!(neg_zero.is_sign_negative(), "expected -0.0 sign preserved");
}

#[wasm_bindgen_test]
fn test_issue_626_from_json_preserves_sheet_insertion_order() {
    let raw = r#"{
        "version": 1,
        "sheets": {
            "Zeta":   { "cells": [{ "row": 1, "col": 1, "formula": "=SHEET()" }] },
            "Alpha":  { "cells": [{ "row": 1, "col": 1, "formula": "=SHEET()" }] },
            "Middle": { "cells": [{ "row": 1, "col": 1, "formula": "=SHEET()" }] }
        }
    }"#;
    let wb = Workbook::from_json(raw.to_string()).unwrap();
    let names: Vec<String> = wb
        .sheet_names()
        .unwrap()
        .iter()
        .map(|v| v.as_string().unwrap())
        .collect();
    assert_eq!(names, vec!["Zeta", "Alpha", "Middle"]);
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.sheet("Zeta".into())
            .unwrap()
            .get_value(1, 1)
            .unwrap()
            .as_f64()
            .unwrap(),
        1.0
    );
    assert_eq!(
        wb.sheet("Alpha".into())
            .unwrap()
            .get_value(1, 1)
            .unwrap()
            .as_f64()
            .unwrap(),
        2.0
    );
    assert_eq!(
        wb.sheet("Middle".into())
            .unwrap()
            .get_value(1, 1)
            .unwrap()
            .as_f64()
            .unwrap(),
        3.0
    );
}

#[wasm_bindgen_test]
fn test_changelog_options_and_inspection_methods() {
    let default_wb = Workbook::new(None).unwrap();
    assert!(!default_wb.changelog_enabled().unwrap());
    assert!(!default_wb.can_undo().unwrap());
    assert!(!default_wb.can_redo().unwrap());

    // beginAction / endAction are no-ops when disabled, and undo/redo return structured HISTORY_DISABLED errors.
    default_wb.begin_action("noop".into()).unwrap();
    default_wb.end_action().unwrap();
    let undo_err = default_wb.undo().unwrap_err();
    assert_eq!(
        Reflect::get(&undo_err, &"code".into())
            .unwrap()
            .as_string()
            .as_deref(),
        Some("HISTORY_DISABLED")
    );
    assert_eq!(
        Reflect::get(&undo_err, &"kind".into())
            .unwrap()
            .as_string()
            .as_deref(),
        Some("HistoryDisabled")
    );
    let redo_err = default_wb.redo().unwrap_err();
    assert_eq!(
        Reflect::get(&redo_err, &"code".into())
            .unwrap()
            .as_string()
            .as_deref(),
        Some("HISTORY_DISABLED")
    );

    let opts = Object::new();
    set_prop(&opts, "enableChangelog", JsValue::TRUE);
    let enabled_wb = Workbook::new(Some(opts.into())).unwrap();
    assert!(enabled_wb.changelog_enabled().unwrap());
    assert!(!enabled_wb.can_undo().unwrap());
    assert!(!enabled_wb.can_redo().unwrap());

    enabled_wb.add_sheet("S".into()).unwrap();
    enabled_wb
        .set_value("S".into(), 1, 1, JsValue::from_f64(10.0))
        .unwrap();
    assert!(enabled_wb.can_undo().unwrap());
    assert!(!enabled_wb.can_redo().unwrap());

    enabled_wb.undo().unwrap();
    assert!(!enabled_wb.can_undo().unwrap());
    assert!(enabled_wb.can_redo().unwrap());

    enabled_wb.redo().unwrap();
    assert!(enabled_wb.can_undo().unwrap());
    assert!(!enabled_wb.can_redo().unwrap());

    let json_opts = Object::new();
    set_prop(&json_opts, "enableChangelog", JsValue::TRUE);
    let json_wb = Workbook::from_json_with_options(
        r#"{"version":1,"sheets":{"S":{"cells":[]}}}"#.to_string(),
        Some(json_opts.into()),
    )
    .unwrap();
    assert!(json_wb.changelog_enabled().unwrap());

    let default_json_wb = Workbook::from_json_with_options(
        r#"{"version":1,"sheets":{"S":{"cells":[]}}}"#.to_string(),
        None,
    )
    .unwrap();
    assert!(!default_json_wb.changelog_enabled().unwrap());
}

#[wasm_bindgen_test]
fn test_set_packed_block_dense_ragged_sparse_and_bigint_rules() {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("Bulk".to_string()).unwrap();
    let sheet = wb.sheet("Bulk".to_string()).unwrap();

    // 1. Dense column-major (mode = 1): pure number col, null col, mixed col (text/bool/error/date/neg-zero)
    let str_bytes = b"alpha".to_vec();
    let str_offsets = vec![0u32, 5u32];
    // 3 rows x 3 cols (col-major):
    // col 0: [10.0, -0.0, 30.0] (all Number -> Float64 fast path)
    // col 1: [Empty, Empty, Empty] (all Empty -> Null zero-chunk path)
    // col 2: ["alpha", true, #DIV/0!]
    let tags = vec![1, 1, 1, 0, 0, 0, 3, 2, 4];
    let nums = vec![10.0, -0.0, 30.0, 0.0, 0.0, 0.0, 0.0, 1.0, 5.0];
    let report: Object = sheet
        .set_packed_block(
            1,
            1,
            1,
            3,
            3,
            &tags,
            &nums,
            &str_bytes,
            &str_offsets,
            &[],
            &[],
        )
        .unwrap()
        .dyn_into()
        .unwrap();
    assert_eq!(js_get(&report, "startRow").as_f64(), Some(1.0));
    assert_eq!(js_get(&report, "startCol").as_f64(), Some(1.0));
    assert_eq!(js_get(&report, "endRow").as_f64(), Some(3.0));
    assert_eq!(js_get(&report, "endCol").as_f64(), Some(3.0));
    assert_eq!(js_get(&report, "historyCleared").as_bool(), Some(false));

    assert_eq!(sheet.get_value(1, 1).unwrap().as_f64(), Some(10.0));
    let neg_zero = sheet.get_value(2, 1).unwrap().as_f64().unwrap();
    assert_eq!(neg_zero, 0.0);
    assert!(neg_zero.is_sign_negative());
    assert!(sheet.get_value(1, 2).unwrap().is_null());
    assert_eq!(
        sheet.get_value(1, 3).unwrap().as_string().as_deref(),
        Some("alpha")
    );
    assert_eq!(sheet.get_value(2, 3).unwrap().as_bool(), Some(true));
    assert_eq!(
        sheet.get_value(3, 3).unwrap().as_string().as_deref(),
        Some("#DIV/0!")
    );

    // 2. Dense row-major with Skip = 255 (ragged rows) leaves trailing existing cell untouched
    sheet.set_value(5, 2, JsValue::from_f64(777.0)).unwrap();
    let ragged_tags = vec![1, 1, 1, 255];
    let ragged_nums = vec![1.0, 2.0, 3.0, 0.0];
    let ragged_report: Object = sheet
        .set_packed_block(
            0,
            4,
            1,
            2,
            2,
            &ragged_tags,
            &ragged_nums,
            &[],
            &[],
            &[],
            &[],
        )
        .unwrap()
        .dyn_into()
        .unwrap();
    assert_eq!(js_get(&ragged_report, "startRow").as_f64(), Some(4.0));
    assert_eq!(js_get(&ragged_report, "endRow").as_f64(), Some(5.0));
    assert_eq!(js_get(&ragged_report, "endCol").as_f64(), Some(2.0));
    assert_eq!(sheet.get_value(4, 1).unwrap().as_f64(), Some(1.0));
    assert_eq!(sheet.get_value(4, 2).unwrap().as_f64(), Some(2.0));
    assert_eq!(sheet.get_value(5, 1).unwrap().as_f64(), Some(3.0));
    assert_eq!(sheet.get_value(5, 2).unwrap().as_f64(), Some(777.0));

    // 3. Sparse mode (mode = 2) with duplicate coordinate last-write-wins & atomic invalid-tag rejection
    let sp_rows = vec![10, 10, 12];
    let sp_cols = vec![1, 1, 4];
    let sp_tags = vec![1, 1, 3];
    let sp_nums = vec![100.0, 200.0, 0.0];
    let sp_report: Object = sheet
        .set_packed_block(
            2,
            0,
            0,
            0,
            0,
            &sp_tags,
            &sp_nums,
            &str_bytes,
            &str_offsets,
            &sp_rows,
            &sp_cols,
        )
        .unwrap()
        .dyn_into()
        .unwrap();
    assert_eq!(js_get(&sp_report, "startRow").as_f64(), Some(10.0));
    assert_eq!(js_get(&sp_report, "endRow").as_f64(), Some(12.0));
    assert_eq!(js_get(&sp_report, "endCol").as_f64(), Some(4.0));
    assert_eq!(sheet.get_value(10, 1).unwrap().as_f64(), Some(200.0));
    assert_eq!(
        sheet.get_value(12, 4).unwrap().as_string().as_deref(),
        Some("alpha")
    );

    // Date tag (7) and Time tag (8) succeed; unknown tag (9) and Skip tag (255) rejected atomically
    sheet
        .set_packed_block(
            2,
            0,
            0,
            0,
            0,
            &[7, 8],
            &[45306.0, 0.5],
            &[],
            &[],
            &[19, 19],
            &[1, 2],
        )
        .unwrap();
    let date_val = sheet.get_value(19, 1).unwrap();
    assert!(date_val.is_instance_of::<js_sys::Date>());
    assert_eq!(
        js_sys::Date::from(date_val)
            .to_iso_string()
            .as_string()
            .as_deref(),
        Some("2024-01-15T00:00:00.000Z")
    );
    assert_eq!(
        sheet.get_value(19, 2).unwrap().as_string().as_deref(),
        Some("12:00:00")
    );

    assert!(
        sheet
            .set_packed_block(
                2,
                0,
                0,
                0,
                0,
                &[1, 9],
                &[99.0, 0.0],
                &[],
                &[],
                &[20, 21],
                &[1, 1]
            )
            .is_err()
    );
    assert!(sheet.get_value(20, 1).unwrap().is_null());
    assert!(
        sheet
            .set_packed_block(2, 0, 0, 0, 0, &[255], &[0.0], &[], &[], &[20], &[1])
            .is_err()
    );

    // _dateSystem reports "1900" by default and "1904" on a 1904 workbook
    assert_eq!(wb.date_system().unwrap(), "1900");
    assert_eq!(sheet.date_system().unwrap(), "1900");
    let wb_1904 =
        Workbook::from_json(r#"{"sheets":{"S":{"cells":[],"date_system_1904":true}}}"#.to_string())
            .unwrap();
    assert_eq!(wb_1904.date_system().unwrap(), "1904");
    assert_eq!(
        wb_1904
            .sheet("S".to_string())
            .unwrap()
            .date_system()
            .unwrap(),
        "1904"
    );

    // 4. BigInt scalar validation: safe within ±2^53 succeeds, beyond ±2^53 throws TypeError
    let safe_bi = js_sys::BigInt::from(9_007_199_254_740_992_i64);
    sheet.set_value(30, 1, safe_bi.into()).unwrap();
    assert_eq!(
        sheet.get_value(30, 1).unwrap().as_f64(),
        Some(9_007_199_254_740_992.0)
    );

    let unsafe_bi = js_sys::BigInt::from(9_007_199_254_740_993_i64);
    let err = sheet.set_value(30, 2, unsafe_bi.into()).unwrap_err();
    assert!(err.is_instance_of::<js_sys::TypeError>());

    // 5. Raw Sheet::setValues returns WriteRangeReport
    let row = js_sys::Array::new();
    row.push(&JsValue::from_f64(55.0));
    let grid = js_sys::Array::new();
    grid.push(&row);
    let sv_report: Object = sheet.set_values(31, 1, grid).unwrap().dyn_into().unwrap();
    assert_eq!(js_get(&sv_report, "startRow").as_f64(), Some(31.0));
    assert_eq!(js_get(&sv_report, "endRow").as_f64(), Some(31.0));
    assert_eq!(js_get(&sv_report, "historyCleared").as_bool(), Some(false));
}
