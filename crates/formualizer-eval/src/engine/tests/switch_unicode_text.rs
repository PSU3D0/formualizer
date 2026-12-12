//! SWITCH performs Unicode case-insensitive literal text equality (including
//! sharp S folding to SS), without wildcard or criteria-operator parsing, while
//! preserving blank/zero, type, error, and lazy selection semantics.
//!
//! Expected results for `SWITCH("É","é",1,2)` (= 1) and
//! `SWITCH("Strasse","Straße",1,2)` (= 1) match the Excel measurements for
//! issue #723.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

enum Expected {
    Number(f64),
    Error(ExcelErrorKind),
}

use Expected::{Error, Number};

// Grid setup:
//   A1 = "É"
//   A2 = "é"
//   A3 = "Strasse"
//   A4 = "Straße"
//   B1 = 0
//   Z1 = blank
const CASES: &[(&str, Expected)] = &[
    // Measured Excel cases (#723): Unicode case folding and sharp S <-> SS.
    ("=SWITCH(\"É\",\"é\",1,2)", Number(1.0)),
    ("=SWITCH(\"é\",\"É\",1,2)", Number(1.0)),
    ("=SWITCH(\"Strasse\",\"Straße\",1,2)", Number(1.0)),
    ("=SWITCH(\"Straße\",\"Strasse\",1,2)", Number(1.0)),
    ("=SWITCH(\"STRASSE\",\"straße\",1,2)", Number(1.0)),
    ("=SWITCH(\"ẞ\",\"ss\",1,2)", Number(1.0)),
    ("=SWITCH(\"ß\",\"SS\",1,2)", Number(1.0)),
    // Same cases through cell references.
    ("=SWITCH(A1,\"é\",1,2)", Number(1.0)),
    ("=SWITCH(\"é\",A1,1,2)", Number(1.0)),
    ("=SWITCH(A1,A2,1,2)", Number(1.0)),
    ("=SWITCH(A3,A4,1,2)", Number(1.0)),
    ("=SWITCH(A4,A3,1,2)", Number(1.0)),
    // Additional Unicode case-insensitive matches and accent-preserving non-matches.
    ("=SWITCH(\"CAFÉ\",\"café\",1,2)", Number(1.0)),
    ("=SWITCH(\"ÜBER\",\"über\",1,2)", Number(1.0)),
    ("=SWITCH(\"Ω\",\"ω\",1,2)", Number(1.0)),
    ("=SWITCH(\"ΟΣ\",\"ος\",1,2)", Number(1.0)),
    ("=SWITCH(\"É\",\"e\",1,2)", Number(2.0)),
    ("=SWITCH(\"café\",\"cafe\",1,2)", Number(2.0)),
    ("=SWITCH(\"É\",\"é\",1,\"É\",2,3)", Number(1.0)),
    ("=SWITCH(\"É\",\"x\",1)", Error(ExcelErrorKind::Na)),
    // ASCII fast-path controls.
    ("=SWITCH(\"abc\",\"ABC\",1,2)", Number(1.0)),
    ("=SWITCH(\"ABC\",\"abc\",1,2)", Number(1.0)),
    ("=SWITCH(\"abc\",\"abd\",1,2)", Number(2.0)),
    ("=SWITCH(\"\",\"\",1,2)", Number(1.0)),
    // Literal text only: no wildcards, tilde escapes, or criteria operators.
    ("=SWITCH(\"a\",\"*\",1,2)", Number(2.0)),
    ("=SWITCH(\"*\",\"a\",1,2)", Number(2.0)),
    ("=SWITCH(\"*\",\"*\",1,2)", Number(1.0)),
    ("=SWITCH(\"café\",\"caf?\",1,2)", Number(2.0)),
    ("=SWITCH(\"caf?\",\"CAF?\",1,2)", Number(1.0)),
    ("=SWITCH(\"a*b\",\"a~*b\",1,2)", Number(2.0)),
    ("=SWITCH(\"a~*b\",\"A~*B\",1,2)", Number(1.0)),
    ("=SWITCH(\"é\",\"=é\",1,2)", Number(2.0)),
    ("=SWITCH(\"é\",\"<>x\",1,2)", Number(2.0)),
    ("=SWITCH(\"5\",\">4\",1,2)", Number(2.0)),
    // Blank, zero, and strict type semantics remain preserved.
    ("=SWITCH(Z1,0,1,2)", Number(1.0)),
    ("=SWITCH(0,Z1,1,2)", Number(1.0)),
    ("=SWITCH(Z1,B1,1,2)", Number(1.0)),
    ("=SWITCH(Z1,\"\",1,2)", Number(2.0)),
    ("=SWITCH(Z1,FALSE,1,2)", Number(2.0)),
    ("=SWITCH(Z1,\"0\",1,2)", Number(2.0)),
    ("=SWITCH(\"1\",1,10,20)", Number(20.0)),
    ("=SWITCH(1,\"1\",10,20)", Number(20.0)),
    ("=SWITCH(\"TRUE\",TRUE,10,20)", Number(20.0)),
    ("=SWITCH(TRUE,\"TRUE\",10,20)", Number(20.0)),
    ("=SWITCH(0,FALSE,10,20)", Number(20.0)),
    // Selector error propagation.
    ("=SWITCH(1/0,\"é\",1,2)", Error(ExcelErrorKind::Div)),
    ("=SWITCH(NA(),\"é\",1,2)", Error(ExcelErrorKind::Na)),
    // Lazy selection: untaken results, defaults, and trailing cases are not evaluated.
    ("=SWITCH(\"É\",\"é\",1,1/0)", Number(1.0)),
    ("=SWITCH(\"É\",\"x\",1/0,\"é\",1,1/0)", Number(1.0)),
    ("=SWITCH(\"Strasse\",\"Straße\",1,1/0)", Number(1.0)),
    ("=SWITCH(\"É\",\"é\",1,1/0,9,2)", Number(1.0)),
    ("=SWITCH(\"é\",\"x\",1/0,2)", Number(2.0)),
    ("=SWITCH(\"É\",\"é\",1/0,2)", Error(ExcelErrorKind::Div)),
];

#[test]
fn switch_unicode_text_equality_and_controls() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Text("É".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Text("é".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 1, LiteralValue::Text("Strasse".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 4, 1, LiteralValue::Text("Straße".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(0.0))
        .unwrap();

    for (index, (formula, _)) in CASES.iter().enumerate() {
        engine
            .set_cell_formula("Sheet1", index as u32 + 1, 10, parse(formula).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();

    for (index, (formula, expected)) in CASES.iter().enumerate() {
        let actual = engine
            .get_cell_value("Sheet1", index as u32 + 1, 10)
            .unwrap_or(LiteralValue::Empty);
        match expected {
            Number(n) => assert_eq!(actual, LiteralValue::Number(*n), "{formula}"),
            Error(kind) => match actual {
                LiteralValue::Error(error) => assert_eq!(error.kind, *kind, "{formula}"),
                other => panic!("{formula}: expected {kind:?}, got {other:?}"),
            },
        }
    }
}
