//! Results measured in Excel 16.0 (build 20625) for the functions that have a fast path here: `NOT`,
//! `PRODUCT`, `DATE`, `COUNTA`, `IFS` and the conditional sums. The fixture grid and the formulas are in
//! `data/excel_parity_in.json`, Excel's answers in `data/excel_parity.json`
//! (`docs/research/excel-parity/scripts` of the design-system repo regenerate both).

use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;
use serde_json::Value;

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;

const INPUT: &str = include_str!("data/excel_parity_in.json");
const MEASURED: &str = include_str!("data/excel_parity.json");

/// The error an integer code of a cell's `Value2` stands for.
fn error_of_code(code: i64) -> Option<&'static str> {
    Some(match code {
        -2146826288 => "#NULL!",
        -2146826281 => "#DIV/0!",
        -2146826273 => "#VALUE!",
        -2146826265 => "#REF!",
        -2146826259 => "#NAME?",
        -2146826252 => "#NUM!",
        -2146826246 => "#N/A",
        _ => return None,
    })
}

/// A cell of the fixture or of Excel's answer.
fn decode(value: &Value) -> LiteralValue {
    match value {
        Value::Null => LiteralValue::Empty,
        Value::Bool(flag) => LiteralValue::Boolean(*flag),
        Value::Number(number) => {
            let number = number.as_f64().unwrap();
            match error_of_code(number as i64).filter(|_| number.fract() == 0.0) {
                Some(kind) => error(kind),
                None => LiteralValue::Number(number),
            }
        }
        Value::Object(object) => {
            if let Some(text) = object.get("t") {
                LiteralValue::Text(text.as_str().unwrap().to_string())
            } else if let Some(flag) = object.get("b") {
                LiteralValue::Boolean(flag.as_bool().unwrap())
            } else {
                error(object["e"].as_str().unwrap())
            }
        }
        other => panic!("unexpected {other}"),
    }
}

fn error(kind: &str) -> LiteralValue {
    let kind = match kind {
        "#DIV/0!" => formualizer_common::ExcelErrorKind::Div,
        "#VALUE!" => formualizer_common::ExcelErrorKind::Value,
        "#N/A" => formualizer_common::ExcelErrorKind::Na,
        "#NUM!" => formualizer_common::ExcelErrorKind::Num,
        "#REF!" => formualizer_common::ExcelErrorKind::Ref,
        "#NAME?" => formualizer_common::ExcelErrorKind::Name,
        "#NULL!" => formualizer_common::ExcelErrorKind::Null,
        other => panic!("unknown error {other}"),
    };
    LiteralValue::Error(formualizer_common::ExcelError::new(kind))
}

/// The rows of a measured answer, whatever shape PowerShell's JSON gave a one-cell array.
fn rows_of(value: &Value) -> Vec<Vec<LiteralValue>> {
    match value {
        Value::Array(rows) => rows
            .iter()
            .map(|row| match row {
                Value::Array(cells) => cells.iter().map(decode).collect(),
                cell => vec![decode(cell)],
            })
            .collect(),
        cell => vec![vec![decode(cell)]],
    }
}

fn agree(excel: &LiteralValue, ours: &LiteralValue) -> bool {
    let number = |value: &LiteralValue| match value {
        LiteralValue::Number(number) => Some(*number),
        LiteralValue::Int(integer) => Some(*integer as f64),
        // Excel has no date type: a date is its serial number.
        LiteralValue::Date(_) | LiteralValue::DateTime(_) | LiteralValue::Time(_) => {
            value.as_serial_number()
        }
        _ => None,
    };
    match (excel, ours) {
        // Serial 60 is Excel's fictitious 1900-02-29. A date literal cannot hold it, so a cell with the
        // DATE format reads back as 1900-02-28; the stored serial is 60 (`DATE(1900,2,29)*1` and `-` agree).
        (LiteralValue::Number(serial), LiteralValue::Date(date))
            if *serial == 60.0 && date.to_string() == "1900-02-28" =>
        {
            true
        }
        (LiteralValue::Error(a), LiteralValue::Error(b)) => a.kind == b.kind,
        (LiteralValue::Text(a), LiteralValue::Text(b)) => a == b,
        (LiteralValue::Boolean(a), LiteralValue::Boolean(b)) => a == b,
        // A formula never gives a blank: Excel shows 0.
        (LiteralValue::Empty, LiteralValue::Empty) => true,
        _ => match (number(excel), number(ours)) {
            (Some(a), Some(b)) => a == b || (a - b).abs() <= 1e-12 * a.abs().max(b.abs()),
            _ => false,
        },
    }
}

#[test]
fn fast_path_functions_match_excel() {
    let input: Value = serde_json::from_str(INPUT).unwrap();
    let measured: Value = serde_json::from_str(MEASURED).unwrap();
    let mut mismatches = Vec::new();
    let mut compared = 0;
    for case in measured.as_array().unwrap() {
        if case.get("rejected").is_some() {
            continue;
        }
        let formula = case["formula"].as_str().unwrap();
        let excel = rows_of(&case["rows"]);
        let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
        for (row, cells) in input["grid"].as_array().unwrap().iter().enumerate() {
            for (column, cell) in cells.as_array().unwrap().iter().enumerate() {
                match decode(cell) {
                    LiteralValue::Empty => {}
                    value => engine
                        .set_cell_value("Sheet1", row as u32 + 1, column as u32 + 1, value)
                        .unwrap(),
                }
            }
        }
        engine
            .set_cell_formula("Sheet1", 1, 8, parse(formula).unwrap())
            .unwrap();
        engine.evaluate_all().unwrap();
        compared += 1;
        let mut differs = false;
        let mut ours_rows = Vec::new();
        for (row, cells) in excel.iter().enumerate() {
            let mut ours_row = Vec::new();
            for (column, expected) in cells.iter().enumerate() {
                let actual = engine
                    .get_cell_value("Sheet1", row as u32 + 1, column as u32 + 8)
                    .unwrap_or(LiteralValue::Empty);
                // A blank cell a formula points at is 0 in Excel.
                let actual = match actual {
                    LiteralValue::Empty => LiteralValue::Number(0.0),
                    other => other,
                };
                if !agree(expected, &actual) {
                    differs = true;
                }
                ours_row.push(actual);
            }
            ours_rows.push(ours_row);
        }
        if differs {
            mismatches.push(format!("{formula}: Excel {excel:?}, ours {ours_rows:?}"));
        }
    }
    assert!(
        mismatches.is_empty(),
        "{} of {compared} differ from Excel:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}
