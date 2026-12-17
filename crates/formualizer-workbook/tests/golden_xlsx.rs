#![cfg(feature = "xlsx-recalc")]
//! Golden XLSX workbooks: every `tests/fixtures/golden/*.xlsx` is loaded, fully recalculated
//! and compared, formula cell by formula cell, with the value stored in the file.
//!
//! The stored values are not trusted as results: in the bytes the engine loads, every
//! formula result is replaced by a stale `-999`, so each formula is computed from scratch.
//! (Array-formula output cells other than the anchor keep their values.) The stored values
//! come from `generate.py`, which
//! derives them independently of the engine (and, where a fixture documents Excel behaviour,
//! from values observed in Excel).
//!
//! A fixture may add `<name>.steps.json`, a list of edits applied after that check:
//!
//! ```json
//! {"steps": [{"set":  [{"sheet": "Inputs", "cell": "B1", "value": 5}],
//!             "eval": ["Out!C3"],
//!             "expect": [{"sheet": "Out", "cell": "C3", "value": 12.5}]}]}
//! ```
//!
//! `set` edits constants (number, string or bool). `eval` is optional: without it the whole
//! workbook is recalculated (a warm `evaluate_all`); with it only those cells are demanded.
//! `expect` values are numbers (dates as serial numbers), strings, bools, `null` for an empty
//! cell, or error codes such as `"#N/A"`.
#[path = "support/cached_reader.rs"]
mod cached_reader;
use cached_reader::{CellErrorType, Data, Xlsx};
use formualizer_workbook::{
    LiteralValue, LoadStrategy, NativeXlsxAdapter, SpreadsheetReader, Workbook, WorkbookConfig,
};
use std::{
    collections::BTreeMap,
    io::{Cursor, Read, Write},
    path::PathBuf,
};
use zip::{ZipArchive, ZipWriter};

fn golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/golden")
}

/// The workbook with every cached formula result removed.
fn without_cached_results(bytes: &[u8]) -> Vec<u8> {
    let mut zip = ZipArchive::new(Cursor::new(bytes)).unwrap();
    let mut out = ZipWriter::new(Cursor::new(Vec::new()));
    for i in 0..zip.len() {
        let mut file = zip.by_index(i).unwrap();
        let name = file.name().expect("zip entry name").into_owned();
        let mut body = Vec::new();
        file.read_to_end(&mut body).unwrap();
        if name.starts_with("xl/worksheets/sheet") {
            body = strip_cached(&String::from_utf8(body).unwrap()).into_bytes();
        }
        out.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        out.write_all(&body).unwrap();
    }
    out.finish().unwrap().into_inner()
}

/// Replaces `<v>…</v>` after a formula element with a stale number, and drops the
/// then-meaningless `t` attribute. A stale value (rather than none) keeps the cell
/// spelled the way spreadsheet tools write it, so the reader's fast paths still apply.
fn strip_cached(xml: &str) -> String {
    let mut out = String::with_capacity(xml.len());
    let mut rest = xml;
    while let Some(at) = rest.find("<c ") {
        let (head, tail) = rest.split_at(at);
        out.push_str(head);
        let open_end = tail.find('>').map_or(tail.len(), |e| e + 1);
        let end = if tail[..open_end].ends_with("/>") {
            open_end
        } else {
            tail.find("</c>").map_or(tail.len(), |e| e + 4)
        };
        let cell = &tail[..end];
        rest = &tail[end..];
        if cell.contains("<f") {
            let open_end = cell.find('>').unwrap();
            let mut open = cell[..open_end].to_owned();
            if let Some(t) = open.find(" t=\"") {
                let close = open[t + 4..].find('"').unwrap() + t + 5;
                open.replace_range(t..close, "");
            }
            let body = &cell[open_end..];
            let v = body.find("<v>").unwrap_or(body.len());
            let v_end = body.find("</v>").map_or(v, |e| e + 4);
            out.push_str(&open);
            out.push_str(&body[..v]);
            if v_end > v {
                out.push_str("<v>-999</v>");
            }
            out.push_str(&body[v_end..]);
        } else {
            out.push_str(cell);
        }
    }
    out.push_str(rest);
    out
}

fn same(expected: &Data, got: &LiteralValue) -> bool {
    match (expected, got) {
        (Data::Float(e), LiteralValue::Number(g)) => close(*e, *g),
        (Data::Float(e), LiteralValue::Int(g)) => close(*e, *g as f64),
        // A date-formatted result is compared as its serial number.
        (Data::Float(e), LiteralValue::Date(_) | LiteralValue::DateTime(_)) => {
            close(*e, got.as_serial_number().unwrap())
        }
        (Data::Bool(e), LiteralValue::Boolean(g)) => e == g,
        (Data::String(e), LiteralValue::Text(g)) => e == g,
        (Data::Empty, LiteralValue::Empty) => true,
        (Data::Error(e), LiteralValue::Error(g)) => {
            let code = match e {
                CellErrorType::NA => "#N/A",
                CellErrorType::Div0 => "#DIV/0!",
                CellErrorType::Value => "#VALUE!",
                CellErrorType::Ref => "#REF!",
                CellErrorType::Num => "#NUM!",
                CellErrorType::Null => "#NULL!",
                CellErrorType::Name => "#NAME?",
                CellErrorType::Circ => "#CIRC!",
            };
            g.kind.to_string() == code
        }
        _ => false,
    }
}

/// Relative tolerance, like Excel's own 15 significant digits.
fn close(a: f64, b: f64) -> bool {
    a == b || (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
}

fn cell_name(row: u32, col: u32) -> String {
    let (mut c, mut name) = (col + 1, String::new());
    while c > 0 {
        name.insert(0, (b'A' + ((c - 1) % 26) as u8) as char);
        c = (c - 1) / 26;
    }
    format!("{name}{}", row + 1)
}

fn check(path: &std::path::Path) -> (usize, Vec<String>) {
    let bytes = std::fs::read(path).unwrap();
    let mut cached = Xlsx::new(Cursor::new(&bytes[..])).unwrap();
    let mut wb = Workbook::from_reader(
        NativeXlsxAdapter::open_bytes(without_cached_results(&bytes)).unwrap(),
        LoadStrategy::EagerAll,
        WorkbookConfig::ephemeral(),
    )
    .unwrap();
    wb.evaluate_all().unwrap();
    let (mut checked, mut formula_cells, mut wrong) = (0, 0, Vec::new());
    for sheet in cached.sheet_names() {
        // Shared-formula followers carry no text, so every stored cell is compared,
        // not just the ones the reader reports a formula for.
        let formulas: BTreeMap<_, _> = cached
            .worksheet_formula(&sheet)
            .unwrap()
            .cells()
            .map(|(at, f)| (*at, f.clone()))
            .collect();
        formula_cells += formulas.len();
        let values = cached.worksheet_range(&sheet).unwrap();
        for (&(row, col), expected) in values.cells() {
            checked += 1;
            // The cached reader is 0-based (like calamine); the workbook API is 1-based.
            let got = wb
                .get_value(&sheet, row + 1, col + 1)
                .unwrap_or(LiteralValue::Empty);
            if !same(expected, &got) {
                let formula = formulas.get(&(row, col)).map_or("(shared)", |f| f.as_str());
                wrong.push(format!(
                    "{sheet}!{} `{formula}`: expected {expected:?}, got {got:?}",
                    cell_name(row, col)
                ));
            }
        }
    }
    assert!(formula_cells > 0, "{}: no formulas", path.display());
    wrong.extend(run_steps(path, &mut wb));
    (checked, wrong)
}

fn a1(cell: &str) -> (u32, u32) {
    let split = cell.find(|c: char| c.is_ascii_digit()).unwrap();
    let col = cell[..split]
        .bytes()
        .fold(0, |acc, b| acc * 26 + u32::from(b - b'A' + 1));
    (cell[split..].parse().unwrap(), col)
}

fn json_to_literal(v: &serde_json::Value) -> LiteralValue {
    match v {
        serde_json::Value::Number(n) => LiteralValue::Number(n.as_f64().unwrap()),
        serde_json::Value::String(s) => LiteralValue::Text(s.clone()),
        serde_json::Value::Bool(b) => LiteralValue::Boolean(*b),
        other => panic!("unsupported step value {other}"),
    }
}

fn step_matches(expected: &serde_json::Value, got: &LiteralValue) -> bool {
    match (expected, got) {
        (serde_json::Value::Number(e), LiteralValue::Number(g)) => close(e.as_f64().unwrap(), *g),
        (serde_json::Value::Number(e), LiteralValue::Int(g)) => {
            close(e.as_f64().unwrap(), *g as f64)
        }
        (serde_json::Value::Number(e), LiteralValue::Date(_) | LiteralValue::DateTime(_)) => {
            close(e.as_f64().unwrap(), got.as_serial_number().unwrap())
        }
        (serde_json::Value::Bool(e), LiteralValue::Boolean(g)) => e == g,
        (serde_json::Value::String(e), LiteralValue::Error(g)) if e.starts_with('#') => {
            g.kind.to_string() == *e
        }
        (serde_json::Value::String(e), LiteralValue::Text(g)) => e == g,
        (serde_json::Value::Null, LiteralValue::Empty) => true,
        _ => false,
    }
}

/// Applies `<name>.steps.json` (if present) to the already recalculated workbook.
fn run_steps(path: &std::path::Path, wb: &mut Workbook) -> Vec<String> {
    let Ok(text) = std::fs::read_to_string(path.with_extension("steps.json")) else {
        return Vec::new();
    };
    let doc: serde_json::Value = serde_json::from_str(&text).unwrap();
    let mut wrong = Vec::new();
    for (n, step) in doc["steps"].as_array().unwrap().iter().enumerate() {
        for edit in step["set"].as_array().into_iter().flatten() {
            let (row, col) = a1(edit["cell"].as_str().unwrap());
            wb.set_value(
                edit["sheet"].as_str().unwrap(),
                row,
                col,
                json_to_literal(&edit["value"]),
            )
            .unwrap();
        }
        match step["eval"].as_array() {
            Some(cells) => {
                for target in cells {
                    let (sheet, cell) = target.as_str().unwrap().split_once('!').unwrap();
                    let (row, col) = a1(cell);
                    wb.evaluate_cell(sheet, row, col).unwrap();
                }
            }
            None => {
                wb.evaluate_all().unwrap();
            }
        }
        for want in step["expect"].as_array().into_iter().flatten() {
            let sheet = want["sheet"].as_str().unwrap();
            let cell = want["cell"].as_str().unwrap();
            let (row, col) = a1(cell);
            let got = wb.get_value(sheet, row, col).unwrap_or(LiteralValue::Empty);
            if !step_matches(&want["value"], &got) {
                wrong.push(format!(
                    "step {n}: {sheet}!{cell}: expected {}, got {got:?}",
                    want["value"]
                ));
            }
        }
    }
    wrong
}

#[test]
fn golden_workbooks_recalculate_to_their_stored_values() {
    let mut paths: Vec<_> = std::fs::read_dir(golden_dir())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "xlsx"))
        .collect();
    paths.sort();
    assert!(!paths.is_empty(), "no golden workbooks found");
    let mut failures = Vec::new();
    for path in paths {
        let (checked, wrong) = check(&path);
        assert!(checked > 0, "{}: no formula cells checked", path.display());
        if !wrong.is_empty() {
            failures.push(format!(
                "{}: {} of {checked} stored cells differ, first: {:#?}",
                path.file_name().unwrap().to_string_lossy(),
                wrong.len(),
                &wrong[..wrong.len().min(8)]
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
