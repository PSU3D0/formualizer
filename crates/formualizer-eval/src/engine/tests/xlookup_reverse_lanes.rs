//! `XLOOKUP`/`XMATCH` searching last-to-first over long columns: the answer is
//! the last matching row whatever the column's types, edits or chunking.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

const ROWS: u32 = 500;

fn text(s: &str) -> LiteralValue {
    LiteralValue::Text(s.into())
}

/// Column A holds each key twice, at rows `k` and `200 + k`, above a long
/// filler; column B holds the row number.
fn engine(chunk_rows: usize) -> Engine<TestWorkbook> {
    let keys = [
        text("Apple"),
        LiteralValue::Number(42.0),
        LiteralValue::Boolean(true),
        text("42"),
        LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
        text("a*b"),
        LiteralValue::Number(0.0),
        LiteralValue::Empty,
        text("ИВАН"),
    ];
    let config = EvalConfig {
        arrow_storage_enabled: true,
        delta_overlay_enabled: true,
        write_formula_overlay_enabled: true,
        ..Default::default()
    };
    let mut engine = Engine::new(TestWorkbook::new(), config);
    let mut ingest = engine.begin_bulk_ingest_arrow();
    ingest.add_sheet("Sheet1", 2, chunk_rows);
    for row in 1..=ROWS {
        let key = match row {
            1..=9 => keys[row as usize - 1].clone(),
            201..=209 => keys[row as usize - 201].clone(),
            _ if row % 2 == 0 => LiteralValue::Number(7.0),
            _ => text("filler"),
        };
        ingest
            .append_row("Sheet1", &[key, LiteralValue::Number(row as f64)])
            .unwrap();
    }
    ingest.finish().unwrap();
    engine
}

/// The result of `XLOOKUP` and `XMATCH` last-to-first, which must agree.
fn last_row(engine: &mut Engine<TestWorkbook>, needle: &str, match_mode: u8) -> Option<f64> {
    let range = format!("A1:A{ROWS}");
    for (col, formula) in [
        (
            5,
            format!("=XLOOKUP({needle},{range},B1:B{ROWS},-1,{match_mode},-1)"),
        ),
        (
            6,
            format!("=IFNA(XMATCH({needle},{range},{match_mode},-1),-1)"),
        ),
    ] {
        engine
            .set_cell_formula("Sheet1", 1, col, parse(&formula).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    let read = |col| match engine.get_cell_value("Sheet1", 1, col) {
        Some(LiteralValue::Number(n)) => n,
        Some(LiteralValue::Int(i)) => i as f64,
        other => panic!("{needle}: {other:?}"),
    };
    assert_eq!(read(5), read(6), "{needle}");
    (read(5) > 0.0).then_some(read(5))
}

#[test]
fn reverse_lookup_finds_the_last_match_of_the_needles_type() {
    for chunk_rows in [16, 100, 4096] {
        let mut engine = engine(chunk_rows);
        for (needle, match_mode, expected) in [
            ("\"APPLE\"", 0, Some(201.0)),
            ("42", 0, Some(202.0)),
            ("TRUE", 0, Some(203.0)),
            ("\"42\"", 0, Some(204.0)),
            ("0", 0, Some(207.0)),
            ("\"иван\"", 0, Some(209.0)),
            ("\"a*\"", 0, None),
            ("\"a*\"", 2, Some(206.0)),
            ("\"a~*b\"", 2, Some(206.0)),
            ("\"?ppl?\"", 2, Some(201.0)),
            ("FALSE", 0, None),
            ("1", 0, None),
            ("\"missing\"", 0, None),
        ] {
            assert_eq!(
                last_row(&mut engine, needle, match_mode),
                expected,
                "{needle} (match mode {match_mode}, chunks of {chunk_rows})"
            );
        }
    }
}

#[test]
fn reverse_lookup_sees_edits() {
    for chunk_rows in [16, 100, 4096] {
        let mut engine = engine(chunk_rows);
        // The last match is cleared, retyped, or superseded by a later one.
        for (row, value) in [
            (201, LiteralValue::Empty),
            (202, text("42")),
            (300, LiteralValue::Boolean(true)),
            (301, text("Axb")),
        ] {
            engine.set_cell_value("Sheet1", row, 1, value).unwrap();
        }
        for (needle, match_mode, expected) in [
            ("\"apple\"", 0, Some(1.0)),
            ("42", 0, Some(2.0)),
            ("\"42\"", 0, Some(204.0)),
            ("TRUE", 0, Some(300.0)),
            ("\"a?b\"", 2, Some(301.0)),
        ] {
            assert_eq!(
                last_row(&mut engine, needle, match_mode),
                expected,
                "{needle} (chunks of {chunk_rows})"
            );
        }
    }
}
