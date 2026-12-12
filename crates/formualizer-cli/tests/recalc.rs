use formualizer_cli::{CancelToken, run};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{Cursor, Read, Write},
    path::Path,
};
const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const RELS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
const OFFICE: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
// Minimal source-XML package, adapted from workbook/tests/support/source_xlsx.rs.
fn fixture(rows: &str, tail: &str) -> Vec<u8> {
    fixture_named("Sheet1", rows, tail)
}
/// [`fixture`] with the sheet's `name` attribute value (XML-escaped by the
/// caller).
fn fixture_named(sheet: &str, rows: &str, tail: &str) -> Vec<u8> {
    let parts: BTreeMap<_, _> = [
        ("[Content_Types].xml", "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Default Extension=\"xml\" ContentType=\"application/xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/><Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/></Types>".to_owned()),
        ("_rels/.rels", format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>")),
        ("xl/workbook.xml", format!("<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets><sheet name=\"{sheet}\" sheetId=\"1\" r:id=\"rId1\"/></sheets></workbook>")),
        ("xl/_rels/workbook.xml.rels", format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/></Relationships>")),
        ("xl/worksheets/sheet1.xml", format!("<worksheet xmlns=\"{MAIN}\"><dimension ref=\"A1:B5\"/><sheetData>{rows}</sheetData>{tail}</worksheet>")),
    ].into_iter().collect();
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, value) in parts {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(value.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}
fn simple(cache: usize) -> Vec<u8> {
    fixture(
        &format!("<row r=\"1\"><c r=\"A1\"><f>1+1</f><v>{cache}</v></c></row>"),
        "",
    )
}
fn invoke(args: &[&str], cancel: Option<CancelToken>) -> (i32, String, String) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(
        std::iter::once("formualizer").chain(args.iter().copied()),
        &mut out,
        &mut err,
        cancel,
    );
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}
fn json(path: &Path, extra: &[&str]) -> (i32, Value) {
    let mut args = vec!["recalc", path.to_str().unwrap(), "--json"];
    args.extend(extra);
    let (code, out, err) = invoke(&args, None);
    assert!(err.is_empty(), "{err}");
    assert_eq!(out.lines().count(), 1);
    (code, serde_json::from_str(&out).unwrap())
}
#[test]
fn fixed_cse_recalculates_with_exit_zero_and_no_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cse.xlsx");
    std::fs::write(&path, fixture("<row r=\"1\"><c r=\"A1\"><f t=\"array\" ref=\"A1:A3\">SEQUENCE(2)</f><v>99</v></c><c r=\"B1\"><f>SUM(A1:A3)</f><v>99</v></c></row>", "")).unwrap();
    let (code, report) = json(&path, &[]);
    assert_eq!(code, 0);
    assert_eq!(report["status"], "written");
    let output = std::fs::read(&path).unwrap();
    let mut archive = zip::ZipArchive::new(Cursor::new(&output)).unwrap();
    assert!(archive.by_name("xl/metadata.xml").is_err());
    let mut xml = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut xml)
        .unwrap();
    assert!(xml.contains("ref=\"A1:A3\""));
    assert!(xml.contains("#N/A"));
    assert!(!xml.contains(" cm="));
    assert_eq!(json(&path, &[]).0, 0);
    assert_eq!(std::fs::read(&path).unwrap(), output);
}

#[test]
fn written_and_unchanged_preserve_bytes_and_mtime() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("book.xlsx");
    std::fs::write(&path, simple(99)).unwrap();
    let (code, report) = json(&path, &[]);
    assert_eq!(code, 0);
    assert_eq!(report["status"], "written");
    assert_eq!(report["written"], true);
    let bytes = std::fs::read(&path).unwrap();
    let time = std::fs::metadata(&path).unwrap().modified().unwrap();
    let (code, report) = json(&path, &[]);
    assert_eq!(code, 0);
    assert_eq!(report["status"], "unchanged");
    assert_eq!(report["written"], false);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), time);
}
#[test]
fn explicit_output_always_written_input_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.xlsx");
    let output = dir.path().join("out.xlsx");
    for cache in [99, 2] {
        let bytes = simple(cache);
        std::fs::write(&input, &bytes).unwrap();
        let time = std::fs::metadata(&input).unwrap().modified().unwrap();
        let (code, report) = json(&input, &["-o", output.to_str().unwrap()]);
        assert_eq!(code, 0);
        assert_eq!(report["status"], "written");
        assert_eq!(std::fs::read(&input).unwrap(), bytes);
        assert_eq!(std::fs::metadata(&input).unwrap().modified().unwrap(), time);
        assert!(output.exists());
    }
}
#[test]
fn check_current_and_stale_never_write_even_with_output() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    let out = dir.path().join("out.xlsx");
    for (cache, code, status) in [(2, 0, "current"), (99, 3, "stale")] {
        let bytes = simple(cache);
        std::fs::write(&path, &bytes).unwrap();
        let time = std::fs::metadata(&path).unwrap().modified().unwrap();
        let (actual, report) = json(&path, &["--check", "-o", out.to_str().unwrap()]);
        assert_eq!(actual, code);
        assert_eq!(report["status"], status);
        assert_eq!(report["output"], Value::Null);
        assert_eq!(report["written"], false);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), time);
        assert!(!out.exists());
    }
}
#[test]
fn refusals_are_structured_and_do_not_publish() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    for bytes in [
        fixture(
            "<row r=\"1\"><c r=\"A1\"><f>1+1</f><v>99</v></c></row>",
            "<tableParts count=\"1\"/>",
        ),
        fixture(
            "<row r=\"1\"><c r=\"A1\"><f t=\"dataTable\" ref=\"A1:A2\">1+1</f><v>99</v></c></row>",
            "",
        ),
    ] {
        std::fs::write(&path, &bytes).unwrap();
        let (code, report) = json(&path, &[]);
        assert_eq!(code, 2, "{report}");
        assert_eq!(report["status"], "refused");
        assert!(report["refusal"]["feature"].is_string());
        assert!(report["refusal"]["context"].is_string());
        assert_eq!(report["written"], false);
        assert_eq!(report["clock"], Value::Null);
        assert_eq!(report["seed"], Value::Null);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}
#[test]
fn unparseable_formula_is_a_refusal_not_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    let bytes = fixture(
        "<row r=\"1\"><c r=\"A1\"><f>1+1</f><v>2</v></c><c r=\"B1\"><f>SUM((A1</f><v>2</v></c></row>",
        "",
    );
    std::fs::write(&path, &bytes).unwrap();
    for extra in [vec![], vec!["--check"]] {
        let (code, report) = json(&path, &extra);
        assert_eq!(code, 2, "{report}");
        assert_eq!(report["status"], "refused");
        assert_eq!(report["refusal"]["feature"], "unparseable formula");
        let context = report["refusal"]["context"].as_str().unwrap();
        assert!(context.starts_with("Sheet1!B1: "), "{context}");
        assert!(context.contains("parenthesis"), "{context}");
        assert_eq!(report["written"], false);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}
#[test]
fn invalid_and_usage_errors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    std::fs::write(&path, "not a zip").unwrap();
    for extra in [vec![], vec!["--check"]] {
        let (code, report) = json(&path, &extra);
        assert_eq!(code, 1);
        assert_eq!(report["status"], "error");
        assert_eq!(report["refusal"], Value::Null);
    }
    for args in [
        vec!["recalc"],
        vec!["recalc", "--json"],
        vec!["recalc", "x", "--max-errors", "-1", "--json"],
        vec!["recalc", "x", "--wat", "--json"],
    ] {
        let (code, out, err) = invoke(&args, None);
        assert_eq!(code, 64);
        if args.contains(&"--json") {
            let report: Value = serde_json::from_str(&out).unwrap();
            assert_eq!(report["status"], "error");
            assert!(err.is_empty());
        } else {
            assert!(out.is_empty());
            assert!(err.contains("\nUsage:"));
            assert!(err.contains("\n\nFor more information"));
        }
    }
}
#[test]
fn workbook_text_cannot_forge_human_output_lines() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("named.xlsx");
    // A line feed, a carriage return, a C1 control sequence introducer and a
    // right-to-left override: all valid XML characters in a sheet name.
    let name = "S&#10;book.xlsx: recalculated 9 formulas&#13;&#x9b;2K&#x202e;";
    std::fs::write(
        &path,
        fixture_named(
            name,
            "<row r=\"1\"><c r=\"A1\"><f>1/0</f><v>0</v></c></row>",
            "",
        ),
    )
    .unwrap();
    let (code, out, err) = invoke(&["recalc", path.to_str().unwrap()], None);
    assert_eq!(code, 0, "{err}");
    assert_eq!(out.lines().count(), 1, "{out:?}");
    let line = out.strip_suffix('\n').unwrap();
    assert!(
        !line.chars().any(|c| c.is_control() || c == '\u{202e}'),
        "{line:?}"
    );
    assert!(
        line.contains(
            "S\\u{a}book.xlsx: recalculated 9 formulas\\u{d}\\u{9b}2K\\u{202e}!A1 #DIV/0!"
        ),
        "{line:?}"
    );
    // The JSON report keeps the name itself, escaped by the serializer.
    let (code, report) = json(&path, &[]);
    assert_eq!(code, 0);
    assert_eq!(
        report["errors"][0]["sheet"],
        "S\nbook.xlsx: recalculated 9 formulas\r\u{9b}2K\u{202e}"
    );
}

#[test]
fn errors_listed_and_globally_truncated() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    std::fs::write(&path, fixture("<row r=\"1\"><c r=\"A1\"><f>1/0</f><v>99</v></c><c r=\"B1\"><f>NA()</f><v>99</v></c></row>", "")).unwrap();
    for limit in ["20", "1", "0"] {
        let (code, report) = json(&path, &["--check", "--max-errors", limit]);
        assert_eq!(code, 3);
        assert_eq!(report["error_cells"], 2);
        let errors = report["errors"].as_array().unwrap();
        assert_eq!(errors.len(), limit.parse::<usize>().unwrap().min(2));
        assert_eq!(report["errors_truncated"], errors.len() < 2);
        for error in errors {
            assert_eq!(error["sheet"], "Sheet1");
            assert!(["A1", "B1"].contains(&error["cell"].as_str().unwrap()));
            assert!(["#DIV/0!", "#N/A"].contains(&error["error"].as_str().unwrap()));
        }
    }
}
#[test]
fn error_reasons_and_unknown_function_summary() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    std::fs::write(&path, fixture(concat!(
        "<row r=\"1\"><c r=\"A1\"><f>SPDVOL(1)</f><v>1</v></c><c r=\"B1\"><f>_xll.EURO(2)</f><v>2</v></c></row>",
        "<row r=\"2\"><c r=\"A2\"><f>SPDVOL(2)</f><v>1</v></c><c r=\"B2\"><f>1/0</f><v>1</v></c></row>",
    ), "")).unwrap();
    let unknown =
        serde_json::json!([{"name": "SPDVOL", "cells": 2}, {"name": "_xll.EURO", "cells": 1}]);
    for limit in ["20", "1"] {
        let (code, report) = json(&path, &["--check", "--max-errors", limit]);
        assert_eq!(code, 3);
        assert_eq!(report["error_cells"], 4);
        // Complete even when the list is truncated.
        assert_eq!(report["unknown_functions"], unknown);
        let errors = report["errors"].as_array().unwrap();
        for error in errors {
            let expected = match error["cell"].as_str().unwrap() {
                "A1" | "A2" => Value::from("Unknown function: SPDVOL"),
                "B1" => Value::from("Unknown function: _xll.EURO"),
                _ => Value::Null,
            };
            assert_eq!(error["message"], expected, "{error}");
        }
    }
    let (code, report) = json(&path, &["--check"]);
    assert_eq!(code, 3);
    assert_eq!(report["errors"].as_array().unwrap().len(), 4);
    let (code, out, _) = invoke(&["recalc", path.to_str().unwrap(), "--check"], None);
    assert_eq!(code, 3);
    assert!(
        out.contains("Sheet1!A1 #NAME? (Unknown function: SPDVOL)"),
        "{out}"
    );
    assert!(
        out.contains("Sheet1!B2 #DIV/0!,") || out.contains("Sheet1!B2 #DIV/0!)"),
        "{out}"
    );
    assert!(
        out.contains(
            "unknown functions (cells produce #NAME?): SPDVOL (2 cells), _xll.EURO (1 cell)"
        ),
        "{out}"
    );
    // Refusals carry no summary.
    std::fs::write(&path, b"PK\x03\x04 not a zip").unwrap();
    let (_, report) = json(&path, &["--check"]);
    assert_eq!(report["unknown_functions"], Value::Null);
}
#[test]
fn dynamic_spill_written_and_then_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    std::fs::write(&path, fixture("<row r=\"1\"><c r=\"A1\"><f>_xlfn.SEQUENCE(3)</f><v>99</v></c><c r=\"B1\"><f>SUM(A1#)</f><v>99</v></c></row>", "")).unwrap();
    let (code, report) = json(&path, &[]);
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["formula_cells"], 2);
    assert_eq!(report["cache_cells_changed"], 4);
    let bytes = std::fs::read(&path).unwrap();
    let mut zip = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
    let mut sheet = String::new();
    zip.by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut sheet)
        .unwrap();
    assert!(sheet.contains("ref=\"A1:A3\""));
    assert!(sheet.contains("<v>6</v>"));
    assert!(zip.by_name("xl/metadata.xml").is_ok());
    assert_eq!(json(&path, &[]).1["status"], "unchanged");
}
/// The worksheet XML of the package at `path`.
fn sheet_xml(path: &Path) -> String {
    let mut zip = zip::ZipArchive::new(Cursor::new(std::fs::read(path).unwrap())).unwrap();
    let mut sheet = String::new();
    zip.by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut sheet)
        .unwrap();
    sheet
}
/// The `<c r="cell" ...>...</c>` element of `cell` in `sheet`.
fn cell_xml<'a>(sheet: &'a str, cell: &str) -> &'a str {
    let start = sheet.find(&format!("<c r=\"{cell}\"")).expect(cell);
    let end = start + sheet[start..].find("</c>").expect(cell) + 4;
    &sheet[start..end]
}
#[test]
fn spill_blocked_by_a_formula_or_another_spill_is_written_as_spill_error() {
    let dir = tempfile::tempdir().unwrap();
    let by_value = dir.path().join("value.xlsx");
    std::fs::write(&by_value, fixture("<row r=\"1\"><c r=\"A1\"><f>_xlfn.SEQUENCE(3)</f><v>99</v></c></row><row r=\"3\"><c r=\"A3\"><v>99</v></c></row>", "")).unwrap();
    let (code, report) = json(&by_value, &[]);
    assert_eq!(code, 0, "{report}");
    let value_sheet = sheet_xml(&by_value);
    for (name, blocker, blocker_cache) in [
        (
            "formula",
            "<row r=\"3\"><c r=\"A3\"><f>1+1</f><v>0</v></c></row>",
            ("A3", "<v>2</v>"),
        ),
        (
            "spill",
            "<row r=\"2\"><c r=\"A2\"><f>_xlfn.SEQUENCE(2)</f><v>0</v></c></row>",
            ("A3", "<v>2</v>"),
        ),
    ] {
        let path = dir.path().join(format!("{name}.xlsx"));
        std::fs::write(&path, fixture(&format!("<row r=\"1\"><c r=\"A1\"><f>_xlfn.SEQUENCE(3)</f><v>99</v></c><c r=\"B1\"><f>A1+0</f><v>99</v></c></row>{blocker}"), "")).unwrap();
        // The binary passes a cancellation token, which takes the
        // cancellable evaluation path.
        let args = ["recalc", path.to_str().unwrap(), "--json"];
        let (code, out, err) = invoke(&args, Some(CancelToken::new()));
        assert!(err.is_empty(), "{name}: {err}");
        let report: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(code, 0, "{name}: {report}");
        assert_eq!(report["status"], "written", "{name}");
        let errors = report["errors"].as_array().unwrap();
        assert!(
            errors
                .iter()
                .any(|e| e["cell"] == "A1" && e["error"] == "#SPILL!"),
            "{name}: {report}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e["cell"] == "B1" && e["error"] == "#SPILL!"),
            "{name}: dependent sees #SPILL!: {report}"
        );
        let sheet = sheet_xml(&path);
        assert_eq!(
            cell_xml(&sheet, "A1"),
            cell_xml(&value_sheet, "A1"),
            "{name}: encoding"
        );
        assert!(
            cell_xml(&sheet, blocker_cache.0).contains(blocker_cache.1),
            "{name}: {sheet}"
        );
        assert_eq!(json(&path, &[]).1["status"], "unchanged", "{name}");
    }
}
#[test]
fn schema_field_set_pinned_for_success_and_usage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    std::fs::write(&path, simple(2)).unwrap();
    let (_, usage, _) = invoke(&["recalc", "--json"], None);
    for report in [json(&path, &[]).1, serde_json::from_str(&usage).unwrap()] {
        let mut keys: Vec<_> = report
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        let mut expected = vec![
            "schema",
            "status",
            "input",
            "output",
            "written",
            "formula_cells",
            "cache_cells_changed",
            "worksheet_parts_changed",
            "error_cells",
            "errors",
            "errors_truncated",
            "unknown_functions",
            "refusal",
            "clock",
            "seed",
            "message",
        ];
        expected.sort_unstable();
        assert_eq!(keys, expected);
        assert_eq!(report["schema"], "formualizer.recalc/1");
    }
}
#[test]
fn pre_cancelled_is_interrupted_and_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    let bytes = simple(99);
    std::fs::write(&path, &bytes).unwrap();
    let token = CancelToken::new();
    token.cancel();
    let (code, out, err) = invoke(&["recalc", path.to_str().unwrap(), "--json"], Some(token));
    assert_eq!(code, 130);
    assert!(err.is_empty());
    let report: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(report["status"], "interrupted");
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
}
#[cfg(unix)]
#[test]
fn symlink_destination_refused_and_permissions_preserved() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    let target = dir.path().join("target.xlsx");
    let link = dir.path().join("link.xlsx");
    let bytes = simple(99);
    std::fs::write(&path, &bytes).unwrap();
    std::fs::write(&target, b"sentinel").unwrap();
    symlink(&target, &link).unwrap();
    assert_eq!(json(&path, &["-o", link.to_str().unwrap()]).0, 2);
    assert_eq!(std::fs::read(&target).unwrap(), b"sentinel");
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    assert_eq!(json(&path, &[]).0, 0);
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o640
    );
    for cache in [99, 2] {
        let bytes = simple(cache);
        std::fs::write(&target, &bytes).unwrap();
        let (code, report) = json(&link, &[]);
        assert_eq!(code, 2);
        assert_eq!(report["refusal"]["feature"], "symlink destination");
        assert_eq!(std::fs::read(&target).unwrap(), bytes);
    }
}
#[test]
fn json_flag_leaves_help_and_version_as_plain_text() {
    for args in [
        vec!["recalc", "--json", "--help"],
        vec!["--version", "--json"],
    ] {
        let (code, out, err) = invoke(&args, None);
        assert_eq!(code, 0);
        assert!(err.is_empty());
        assert!(!out.starts_with('{'));
        assert!(!out.is_empty());
    }
}
#[cfg(feature = "signals")]
#[test]
fn built_binary_version_help_recalc_and_usage() {
    use std::process::Command;

    let bin = env!("CARGO_BIN_EXE_formualizer");
    let version = Command::new(bin).arg("--version").output().unwrap();
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8(version.stdout).unwrap(),
        format!("formualizer {}\n", env!("CARGO_PKG_VERSION"))
    );
    assert!(
        Command::new(bin)
            .args(["help", "recalc"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let usage = Command::new(bin)
        .args(["recalc", "--json"])
        .output()
        .unwrap();
    assert_eq!(usage.status.code(), Some(64));
    assert!(serde_json::from_slice::<Value>(&usage.stdout).is_ok());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    std::fs::write(&path, simple(99)).unwrap();
    let recalc = Command::new(bin)
        .args(["recalc", path.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert_eq!(recalc.status.code(), Some(0));
    assert_eq!(
        serde_json::from_slice::<Value>(&recalc.stdout).unwrap()["status"],
        "written"
    );
}
/// A one-sheet workbook whose A1 reads `[1]Data!A1` from one external link
/// that cached `Data!A1 = 41`.
fn linked_fixture() -> Vec<u8> {
    linked_fixture_with("[1]Data!A1+1")
}
/// The same linked workbook with `formula` in A1.
fn linked_fixture_with(formula: &str) -> Vec<u8> {
    const LINK: &str =
        "application/vnd.openxmlformats-officedocument.spreadsheetml.externalLink+xml";
    let parts: BTreeMap<_, _> = [
        ("[Content_Types].xml", format!("<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Default Extension=\"xml\" ContentType=\"application/xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/><Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/><Override PartName=\"/xl/externalLinks/externalLink1.xml\" ContentType=\"{LINK}\"/></Types>")),
        ("_rels/.rels", format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>")),
        ("xl/workbook.xml", format!("<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets><sheet name=\"Sheet1\" sheetId=\"1\" r:id=\"rId1\"/></sheets><externalReferences><externalReference r:id=\"rId2\"/></externalReferences></workbook>")),
        ("xl/_rels/workbook.xml.rels", format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/><Relationship Id=\"rId2\" Type=\"{OFFICE}/externalLink\" Target=\"externalLinks/externalLink1.xml\"/></Relationships>")),
        ("xl/externalLinks/externalLink1.xml", format!("<externalLink xmlns=\"{MAIN}\"><externalBook xmlns:r=\"{OFFICE}\" r:id=\"rId1\"><sheetNames><sheetName val=\"Data\"/></sheetNames><sheetDataSet><sheetData sheetId=\"0\"><row r=\"1\"><cell r=\"A1\"><v>41</v></cell></row></sheetData></sheetDataSet></externalBook></externalLink>")),
        ("xl/externalLinks/_rels/externalLink1.xml.rels", format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{OFFICE}/externalLinkPath\" Target=\"Source.xlsx\" TargetMode=\"External\"/></Relationships>")),
        ("xl/worksheets/sheet1.xml", format!("<worksheet xmlns=\"{MAIN}\"><sheetData><row r=\"1\"><c r=\"A1\"><f>{formula}</f><v>0</v></c></row></sheetData></worksheet>")),
    ].into_iter().collect();
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, value) in parts {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(value.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}
#[test]
fn external_link_cache_use_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("linked.xlsx");
    std::fs::write(&path, linked_fixture()).unwrap();
    let (code, report) = json(&path, &["--check"]);
    assert_eq!(code, 3);
    assert_eq!(report["status"], "stale");
    assert_eq!(
        report["external_links"],
        serde_json::json!({"links_used": 1, "refreshed": false, "policy": "cached"})
    );
    let message = report["message"].as_str().unwrap();
    assert!(
        message.ends_with(
            "\nexternal links: used the values cached in the workbook for 1 link (not refreshed)"
        ),
        "{message}"
    );
    // Without external reads the key is absent (see the pinned field set).
    let plain = dir.path().join("plain.xlsx");
    std::fs::write(&plain, simple(2)).unwrap();
    let (_, report) = json(&plain, &["--check"]);
    assert!(report.get("external_links").is_none());
    // Written output: 42, and the link part is untouched.
    let (code, report) = json(&path, &[]);
    assert_eq!(code, 0);
    assert_eq!(report["status"], "written");
    let output = std::fs::read(&path).unwrap();
    let mut archive = zip::ZipArchive::new(Cursor::new(&output)).unwrap();
    let mut xml = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut xml)
        .unwrap();
    assert!(xml.contains("<v>42</v>"), "{xml}");
}
#[test]
fn external_links_policy_flag() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("linked.xlsx");
    let bytes = linked_fixture();
    std::fs::write(&path, &bytes).unwrap();
    // `cached` is the default and reports the policy it applied.
    let (code, report) = json(&path, &["--check", "--external-links", "cached"]);
    assert_eq!(code, 3);
    assert_eq!(report["external_links"]["policy"], "cached");
    // `refuse`: exit 2, a structured refusal, nothing written.
    for extra in [vec![], vec!["--check"]] {
        let mut args = extra.clone();
        args.extend(["--external-links", "refuse"]);
        let (code, report) = json(&path, &args);
        assert_eq!(code, 2, "{report}");
        assert_eq!(report["status"], "refused");
        assert_eq!(report["refusal"]["feature"], "external link values");
        let context = report["refusal"]["context"].as_str().unwrap();
        assert!(context.starts_with("Sheet1!A1: [1]Data!A1 ("), "{context}");
        assert!(report.get("external_links").is_none());
        assert_eq!(report["written"], false);
        let message = report["message"].as_str().unwrap();
        assert!(
            message.ends_with(
                "Nothing was written. Pass --external-links cached to recalculate with them."
            ),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
    let path_arg = path.to_str().unwrap();
    let (code, out, err) = invoke(&["recalc", path_arg, "--external-links", "refuse"], None);
    assert_eq!(code, 2);
    assert!(out.is_empty());
    assert!(err.contains("external link values"), "{err}");
    assert!(err.contains("--external-links cached"), "{err}");
    // The human message names the cached values on every computed path.
    let (code, out, _) = invoke(&["recalc", path_arg], None);
    assert_eq!(code, 0);
    assert!(
        out.contains(
            "\nexternal links: used the values cached in the workbook for 1 link (not refreshed)"
        ),
        "{out}"
    );
    // Links that nothing reads do not refuse.
    let unused = dir.path().join("unused.xlsx");
    std::fs::write(&unused, linked_fixture_with("1+1")).unwrap();
    let (code, report) = json(&unused, &["--external-links", "refuse"]);
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["status"], "written");
    assert!(report.get("external_links").is_none());
    // Invalid values are usage errors.
    let (code, out, _) = invoke(
        &["recalc", path_arg, "--external-links", "refresh", "--json"],
        None,
    );
    assert_eq!(code, 64);
    let report: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(report["status"], "error");
    let message = report["message"].as_str().unwrap();
    assert!(
        message.contains("cached") && message.contains("refuse"),
        "{message}"
    );
    let (code, out, _) = invoke(&["recalc", "--help"], None);
    assert_eq!(code, 0);
    assert!(out.contains("--external-links <POLICY>"), "{out}");
}

#[test]
fn autofilter_absolute_and_mixed_refs_work_through_check_and_recalc() {
    let dir = tempfile::tempdir().unwrap();
    for (idx, reference) in ["$A$1:$K$13", "$A1:K$13", "A$1:$K13", "$A$1"]
        .iter()
        .enumerate()
    {
        let path = dir.path().join(format!("filter_{idx}.xlsx"));
        let tag = format!("<autoFilter ref=\"{reference}\"/>");
        let input = fixture(
            "<row r=\"1\"><c r=\"A1\"><f>1+1</f><v>99</v></c></row>",
            &tag,
        );
        std::fs::write(&path, &input).unwrap();

        let (code, report) = json(&path, &["--check"]);
        assert_eq!(code, 3, "{reference}: {report}");
        assert_eq!(report["status"], "stale");
        assert_eq!(report["written"], false);
        assert_eq!(std::fs::read(&path).unwrap(), input);

        let (code, report) = json(&path, &[]);
        assert_eq!(code, 0, "{reference}: {report}");
        assert_eq!(report["status"], "written");
        assert_eq!(report["written"], true);

        let output = std::fs::read(&path).unwrap();
        let mut archive = zip::ZipArchive::new(Cursor::new(&output)).unwrap();
        let mut xml = String::new();
        archive
            .by_name("xl/worksheets/sheet1.xml")
            .unwrap()
            .read_to_string(&mut xml)
            .unwrap();
        assert!(xml.contains("<v>2</v>"), "{reference}: {xml}");
        assert!(xml.contains(&tag), "{reference}: {xml}");

        let (code, report) = json(&path, &["--check"]);
        assert_eq!(code, 0, "{reference}: {report}");
        assert_eq!(report["status"], "current");
        assert_eq!(report["written"], false);
    }
}

#[test]
fn autofilter_invalid_refs_and_other_absolute_strict_refs_refuse_in_check_and_recalc() {
    let dir = tempfile::tempdir().unwrap();
    let bad_autofilters = [
        "$$A$1:$K$13",
        "$A$$1:$K$13",
        "$A$1$:$K$13",
        "$A$0:$K$13",
        "$A$1:$XFE$13",
        "$A$1:$K$1048577",
        "$K$13:$A$1",
    ];
    for (idx, bad) in bad_autofilters.iter().enumerate() {
        let path = dir.path().join(format!("bad_filter_{idx}.xlsx"));
        let bytes = fixture(
            "<row r=\"1\"><c r=\"A1\"><f>1+1</f><v>99</v></c></row>",
            &format!("<autoFilter ref=\"{bad}\"/>"),
        );
        std::fs::write(&path, &bytes).unwrap();
        for extra in [vec!["--check"], vec![]] {
            let (code, report) = json(&path, &extra);
            assert_eq!(code, 2, "{bad} ({extra:?}): {report}");
            assert_eq!(report["status"], "refused");
            assert_eq!(report["written"], false);
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
        }
    }

    // Raw cell coordinates remain strictly relative.
    let raw_cell_path = dir.path().join("abs_cell.xlsx");
    let raw_cell_bytes = fixture(
        "<row r=\"1\"><c r=\"$A$1\"><f>1+1</f><v>99</v></c></row>",
        "",
    );
    std::fs::write(&raw_cell_path, &raw_cell_bytes).unwrap();
    for extra in [vec!["--check"], vec![]] {
        let (code, report) = json(&raw_cell_path, &extra);
        assert_eq!(code, 2, "raw cell ({extra:?}): {report}");
        assert_eq!(report["status"], "refused");
        assert_eq!(report["written"], false);
        assert_eq!(std::fs::read(&raw_cell_path).unwrap(), raw_cell_bytes);
    }
}
