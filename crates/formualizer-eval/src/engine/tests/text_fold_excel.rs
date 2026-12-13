//! Exact text lookups and text equality fold the way Excel does: `m2` finds `m²`, a ligature does not
//! equal its letters in MATCH but does in COUNTIF (observed in Excel for Mac 16.115).

use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;

fn text(s: &str) -> LiteralValue {
    LiteralValue::Text(s.into())
}

fn eval(cells: &[(u32, u32, &str)], formulas: &[&str]) -> Vec<LiteralValue> {
    let mut e = Engine::new(TestWorkbook::default(), EvalConfig::default());
    for &(row, col, value) in cells {
        e.set_cell_value("Sheet1", row, col, text(value)).unwrap();
    }
    for (i, f) in formulas.iter().enumerate() {
        e.set_cell_formula("Sheet1", 100 + i as u32, 1, parse(f).unwrap())
            .unwrap();
    }
    e.evaluate_all().unwrap();
    (0..formulas.len())
        .map(|i| e.get_cell_value("Sheet1", 100 + i as u32, 1).unwrap())
        .collect()
}

#[test]
fn exact_lookups_over_a_column_and_a_row_fold_single_code_point_forms() {
    // column J (10) holds the haystack; row 1 (columns A..D) holds the same headers
    let cells = [
        (10, 10, "x"),
        (11, 10, "Resi space (m\u{b2})"),
        (12, 10, "caf\u{e9}"),
        (1, 1, "Asset name"),
        (1, 2, "Resi space (m\u{b2})"),
        (1, 3, "\u{fb01}x"),
    ];
    let got = eval(
        &cells,
        &[
            "=MATCH(\"Resi space (m2)\",J10:J12,0)",
            "=VLOOKUP(\"Resi space (m2)\",J10:J12,1,FALSE)",
            "=MATCH(\"RESI SPACE (M2)\",A1:C1,0)",
            "=MATCH(\"fix\",A1:C1,0)", // multi-code-point expansion: not folded by lookups
            "=MATCH(\"CAF\u{c9}\",J10:J12,0)",
            "=MATCH(\"cafe\",J10:J12,0)", // accents stay significant
            "=COUNTIF(J10:J12,\"resi space (m2)\")",
            "=COUNTIF(A1:C1,\"fix\")", // COUNTIF uses the wide comparison: the ligature folds
        ],
    );
    assert_eq!(got[0], LiteralValue::Number(2.0));
    assert_eq!(got[1], text("Resi space (m\u{b2})"));
    assert_eq!(got[2], LiteralValue::Number(2.0));
    assert!(matches!(&got[3], LiteralValue::Error(_)), "{:?}", got[3]);
    assert_eq!(got[4], LiteralValue::Number(3.0));
    assert!(matches!(&got[5], LiteralValue::Error(_)), "{:?}", got[5]);
    assert_eq!(got[6], LiteralValue::Number(1.0));
    assert_eq!(got[7], LiteralValue::Number(1.0));
}

#[test]
fn countif_prepared_and_indexed_criteria_agree_with_scalar_equality() {
    use crate::args::CriteriaPredicate;
    use crate::builtins::utils::{CriteriaMatcher, EqualityCounts, criteria_match};
    use crate::engine::DateSystem;

    let system = DateSystem::Excel1900;
    let cells = ["a\u{7f}b", "ab", "\u{200b}", "\u{ad}", ""].map(text);
    let mut counts = EqualityCounts::new(system);
    for cell in &cells {
        counts.add(cell);
    }
    let counts = counts.sorted();
    for target in &cells {
        let pred = CriteriaPredicate::Eq(target.clone());
        let matcher = CriteriaMatcher::new(&pred, system);
        let expected = cells.iter().filter(|v| criteria_match(&pred, v)).count();
        assert_eq!(counts.count(&pred), Some(expected as u64), "{target:?}");
        for cell in &cells {
            assert_eq!(
                matcher.matches(cell),
                criteria_match(&pred, cell),
                "{cell:?} vs {target:?}"
            );
        }
    }
}

#[test]
fn folded_wildcard_symbols_match_literal_data() {
    let cells = [(1, 1, "x"), (2, 1, "*"), (3, 1, "＊"), (4, 1, "x*")];
    let got = eval(
        &cells,
        &[
            "=MATCH(\"＊\",A1:A4,0)",
            "=VLOOKUP(\"＊\",A1:A4,1,FALSE)",
            "=MATCH(\"~*\",A3:A3,0)",
            "=MATCH(\"?＊\",A1:A4,0)",
            "=MATCH(\"＊\",{\"x\";\"*\"},0)",
            "=COUNTIF(A1:A4,\"*＊\")",
            "=COUNTIF(A1:A4,\"~*\")",
            "=SEARCH(\"＊\",A4)",
            "=SEARCH(\"？\",\"x?\")",
            "=SEARCH(\"～*\",\"x~abc\")",
        ],
    );
    assert_eq!(
        got,
        [
            LiteralValue::Number(2.0),
            text("*"),
            LiteralValue::Number(1.0),
            LiteralValue::Number(4.0),
            LiteralValue::Number(2.0),
            LiteralValue::Number(3.0),
            LiteralValue::Number(2.0),
            LiteralValue::Number(2.0),
            LiteralValue::Number(2.0),
            LiteralValue::Number(2.0),
        ]
    );
}

#[test]
fn operators_criteria_and_approximate_lookups_share_excel_text_order() {
    // The invariant order keeps superscript two after letters; this range is sorted.
    let cells = [(1, 1, "a?"), (2, 1, "a~*"), (3, 1, "abc"), (4, 1, "a²")];
    let got = eval(
        &cells,
        &[
            "=A1<A3",
            "=A2<A4",
            "=\"e\u{301}\"<\"e\u{300}\"",
            "=COUNTIF(A1:A4,\"<a2\")",
            "=MATCH(\"a1\",A1:A4,1)",
            "=MATCH(\"a1\",{\"a?\";\"a~*\";\"abc\";\"a²\"},1)",
        ],
    );
    assert_eq!(got[..3], vec![LiteralValue::Boolean(true); 3]);
    assert_eq!(got[3..], vec![LiteralValue::Number(2.0); 3]);
}

#[test]
fn operators_keep_upstream_order_equality_separate_from_wide_criteria() {
    let got = eval(
        &[],
        &[
            "=\"\u{fb01}x\"=\"FIX\"",
            "=\"stra\u{df}e\"=\"STRASSE\"",
            "=\"a\u{200b}b\"=\"ab\"",
            "=\"e\u{301}\"=\"\u{e9}\"",
            "=\"\u{131}\"=\"I\"",
            "=EXACT(\"\u{b2}\",\"2\")",
            "=\"Ａ\"=\"A\"",
            "=\"Ａ\"<>\"A\"",
            "=\"Ａ\"<=\"A\"",
            "=\"Ａ\">\"A\"",
            "=COUNTIF({\"Ａ\"},\"A\")=1",
            "=\"æ\"=\"ae\"",
            "=COUNTIF({\"æ\"},\"ae\")=0",
        ],
    );
    let want = [
        true, true, false, true, false, false, false, true, false, true, true, true, true,
    ];
    for (g, w) in got.iter().zip(want) {
        assert_eq!(*g, LiteralValue::Boolean(w), "{got:?}");
    }
}

/// The same lookups over base data in Arrow storage (what the xlsx loader produces).
#[test]
fn exact_lookups_over_arrow_base_data_fold_single_code_point_forms() {
    for mode in [
        crate::engine::FormulaPlaneMode::Off,
        crate::engine::FormulaPlaneMode::AuthoritativeExperimental,
    ] {
        arrow_base_data_lookups(mode);
    }
}

fn arrow_base_data_lookups(mode: crate::engine::FormulaPlaneMode) {
    let mut e = Engine::new(
        TestWorkbook::default(),
        super::common::arrow_eval_config().with_formula_plane_mode(mode),
    );
    {
        let mut ab = e.begin_bulk_ingest_arrow();
        ab.add_sheet("Sheet1", 1, 64);
        for value in ["x", "Resi space (m\u{b2})", "caf\u{e9}"] {
            ab.append_row("Sheet1", &[text(value)]).unwrap();
        }
        ab.finish().unwrap();
    }
    for (i, f) in [
        "=MATCH(\"Resi space (m2)\",A1:A3,0)",
        "=VLOOKUP(\"Resi space (m2)\",A1:A3,1,FALSE)",
        "=MATCH(\"CAF\u{c9}\",A1:A3,0)",
        "=COUNTIF(A1:A3,\"resi space (m2)\")",
    ]
    .iter()
    .enumerate()
    {
        e.set_cell_formula("Sheet1", 10 + i as u32, 3, parse(f).unwrap())
            .unwrap();
    }
    e.evaluate_all().unwrap();
    let got = |i: u32| e.get_cell_value("Sheet1", 10 + i, 3).unwrap();
    assert_eq!(got(0), LiteralValue::Number(2.0));
    assert_eq!(got(1), text("Resi space (m\u{b2})"));
    assert_eq!(got(2), LiteralValue::Number(3.0));
    assert_eq!(got(3), LiteralValue::Number(1.0));
}
