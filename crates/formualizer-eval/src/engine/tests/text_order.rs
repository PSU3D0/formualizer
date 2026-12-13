//! Excel text ordering (#592): probe pairs, operators, SORT/SORTBY, criteria
//! (`COUNTIF`/`COUNTIFS`/`DCOUNTA`/`MAXIFS`), `LOOKUP`, `XMATCH("its",{"it's"},-1)`,
//! spills, open ranges, edits, and controls.

use std::cmp::Ordering;

use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;

/// The 100 pairs from `text-order-592-probe_computed.xlsx` (sheet `Pairs`,
/// recalculated by Excel 16.0 on Windows, en-GB).
const PROBE_PAIRS: &[(usize, &str, &str, &str, Ordering)] = &[
    (1, "Hyphen", "a-b", "aa", Ordering::Greater),
    (2, "Hyphen", "a-b", "ab", Ordering::Greater),
    (3, "Hyphen", "a-b", "ac", Ordering::Less),
    (4, "Hyphen", "a-bc", "ab-c", Ordering::Greater),
    (5, "Hyphen", "a--b", "a-b", Ordering::Greater),
    (6, "Hyphen", "-ab", "ab-", Ordering::Greater),
    (7, "Hyphen", "co-op", "coop", Ordering::Greater),
    (8, "Hyphen", "co-op", "COOP", Ordering::Greater),
    (9, "Hyphen", "a-c", "ab", Ordering::Greater),
    (10, "Hyphen", "-", "a", Ordering::Less),
    (11, "Hyphen", "a\u{2010}b", "ab", Ordering::Greater),
    (12, "Hyphen", "a\u{2013}b", "ab", Ordering::Greater),
    (13, "Hyphen", "a\u{2013}b", "a-b", Ordering::Greater),
    (14, "Hyphen", "a\u{ad}b", "ab", Ordering::Equal),
    (15, "Apostrophe", "it's", "its", Ordering::Greater),
    (16, "Apostrophe", "it's", "itr", Ordering::Greater),
    (17, "Apostrophe", "it's", "itt", Ordering::Less),
    (18, "Apostrophe", "a'b", "a-b", Ordering::Less),
    (19, "Apostrophe", "ab'", "ab-", Ordering::Less),
    (20, "Apostrophe", "a'bc", "ab'c", Ordering::Greater),
    (21, "Apostrophe", "a-b'c", "a'b-c", Ordering::Greater),
    (22, "Apostrophe", "a\u{2019}b", "ab", Ordering::Less),
    (23, "Apostrophe", "a\u{2019}b", "a'b", Ordering::Less),
    (24, "Symbols", "a_b", "a1b", Ordering::Less),
    (25, "Symbols", "a_b", "aab", Ordering::Less),
    (26, "Symbols", "a b", "ab", Ordering::Less),
    (27, "Symbols", "a b", "a_b", Ordering::Less),
    (28, "Symbols", "a_b", "a!b", Ordering::Greater),
    (29, "Symbols", "a{b", "aab", Ordering::Less),
    (30, "Symbols", "a~b", "aab", Ordering::Less),
    (31, "Symbols", "a[b", "aab", Ordering::Less),
    (32, "Symbols", "a:b", "a1b", Ordering::Less),
    (33, "Symbols", "a<b", "a1b", Ordering::Less),
    (34, "Symbols", "a+b", "a1b", Ordering::Less),
    (35, "Symbols", "a+b", "a~b", Ordering::Greater),
    (36, "Symbols", "a$b", "a1b", Ordering::Less),
    (37, "Symbols", "a.b", "a,b", Ordering::Greater),
    (38, "Symbols", "a/b", "a.b", Ordering::Greater),
    (39, "Symbols", "a#b", "a1b", Ordering::Less),
    (40, "Symbols", "a€b", "a1b", Ordering::Less),
    (41, "Symbols", "a\u{a0}b", "a b", Ordering::Greater),
    (42, "Case", "a", "A", Ordering::Equal),
    (43, "Case", "ab", "AC", Ordering::Less),
    (44, "Case", "é", "É", Ordering::Equal),
    (45, "Case", "σ", "ς", Ordering::Equal),
    (46, "Case", "k", "K", Ordering::Equal),
    (47, "Accents", "é", "e", Ordering::Greater),
    (48, "Accents", "é", "f", Ordering::Less),
    (49, "Accents", "éa", "eb", Ordering::Less),
    (50, "Accents", "ea", "éa", Ordering::Less),
    (51, "Accents", "coté", "côte", Ordering::Less),
    (52, "Accents", "é-a", "éa", Ordering::Greater),
    (53, "Accents", "e-a", "éa", Ordering::Less),
    (54, "Accents", "e-z", "éz", Ordering::Less),
    (55, "Accents", "e\u{301}", "é", Ordering::Equal),
    (56, "Accents", "ñ", "n", Ordering::Greater),
    (57, "Accents", "ñ", "o", Ordering::Less),
    (58, "Accents", "ü", "u", Ordering::Greater),
    (59, "Accents", "ü", "v", Ordering::Less),
    (60, "Accents", "ç", "d", Ordering::Less),
    (61, "Accents", "è", "é", Ordering::Greater),
    (62, "Special letters", "ß", "ss", Ordering::Equal),
    (63, "Special letters", "ß", "st", Ordering::Less),
    (64, "Special letters", "straße", "strasse", Ordering::Equal),
    (65, "Special letters", "æ", "ae", Ordering::Equal),
    (66, "Special letters", "æ", "af", Ordering::Less),
    (67, "Special letters", "æ", "b", Ordering::Less),
    (68, "Special letters", "œ", "oe", Ordering::Equal),
    (69, "Special letters", "ø", "o", Ordering::Greater),
    (70, "Special letters", "ø", "p", Ordering::Less),
    (71, "Special letters", "ł", "l", Ordering::Greater),
    (72, "Special letters", "ł", "m", Ordering::Less),
    (73, "Special letters", "đ", "d", Ordering::Greater),
    (74, "Special letters", "đ", "e", Ordering::Less),
    (75, "Special letters", "ð", "d", Ordering::Greater),
    (76, "Special letters", "þ", "th", Ordering::Equal),
    (77, "Special letters", "ı", "i", Ordering::Greater),
    (78, "Special letters", "ı", "j", Ordering::Less),
    (79, "Special letters", "\u{fb01}", "fi", Ordering::Equal),
    (80, "Locale-sensitive", "å", "z", Ordering::Less),
    (81, "Locale-sensitive", "ä", "z", Ordering::Less),
    (82, "Locale-sensitive", "ö", "z", Ordering::Less),
    (83, "Locale-sensitive", "ø", "z", Ordering::Less),
    (84, "Locale-sensitive", "č", "d", Ordering::Less),
    (85, "Locale-sensitive", "ch", "d", Ordering::Less),
    (86, "Locale-sensitive", "ch", "i", Ordering::Less),
    (87, "Locale-sensitive", "ll", "lz", Ordering::Less),
    (88, "Scripts", "α", "z", Ordering::Greater),
    (89, "Scripts", "ά", "β", Ordering::Less),
    (90, "Scripts", "я", "z", Ordering::Greater),
    (91, "Scripts", "α", "я", Ordering::Less),
    (92, "Scripts", "ё", "ж", Ordering::Less),
    (93, "Scripts", "א", "я", Ordering::Greater),
    (94, "Scripts", "日", "z", Ordering::Greater),
    (95, "Scripts", "\u{ff41}", "a", Ordering::Greater),
    (96, "Scripts", "ア", "あ", Ordering::Less),
    (97, "Digits as text", "a10", "a9", Ordering::Less),
    (98, "Digits as text", "10x", "9x", Ordering::Less),
    (99, "Digits as text", "1a", "a1", Ordering::Less),
    (100, "Digits as text", "a²", "a2", Ordering::Greater),
];

fn new_engine() -> Engine<TestWorkbook> {
    Engine::new(
        TestWorkbook::default(),
        EvalConfig {
            enable_parallel: false,
            ..super::common::arrow_eval_config()
        },
    )
}

fn eval_formula(engine: &mut Engine<TestWorkbook>, row: u32, col: u32, formula: &str) {
    engine
        .set_cell_formula("Sheet1", row, col, parse(formula).unwrap())
        .unwrap();
}

#[test]
fn probe_pairs_order_operators_match_excel() {
    let mut e = new_engine();
    for &(num, _group, left, right, _expected) in PROBE_PAIRS {
        let r = num as u32;
        e.set_cell_value("Sheet1", r, 1, LiteralValue::Text(left.into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 2, LiteralValue::Text(right.into()))
            .unwrap();
        eval_formula(&mut e, r, 3, &format!("=A{r}<B{r}"));
        eval_formula(&mut e, r, 4, &format!("=A{r}<=B{r}"));
        eval_formula(&mut e, r, 5, &format!("=A{r}>B{r}"));
        eval_formula(&mut e, r, 6, &format!("=A{r}>=B{r}"));
    }
    e.evaluate_all().unwrap();

    for &(num, group, left, right, excel) in PROBE_PAIRS {
        let r = num as u32;
        let expected = if num == 96 {
            // Known difference: katakana ア (U+30A2) vs hiragana あ (U+3042)
            // keeps UTF-8 code-point order (Greater); Excel puts ア < あ.
            Ordering::Greater
        } else {
            excel
        };
        let lt = e.get_cell_value("Sheet1", r, 3);
        let le = e.get_cell_value("Sheet1", r, 4);
        let gt = e.get_cell_value("Sheet1", r, 5);
        let ge = e.get_cell_value("Sheet1", r, 6);
        assert_eq!(
            lt,
            Some(LiteralValue::Boolean(expected == Ordering::Less)),
            "pair #{num} ({group}): {left:?} < {right:?}"
        );
        assert_eq!(
            le,
            Some(LiteralValue::Boolean(expected != Ordering::Greater)),
            "pair #{num} ({group}): {left:?} <= {right:?}"
        );
        assert_eq!(
            gt,
            Some(LiteralValue::Boolean(expected == Ordering::Greater)),
            "pair #{num} ({group}): {left:?} > {right:?}"
        );
        assert_eq!(
            ge,
            Some(LiteralValue::Boolean(expected != Ordering::Less)),
            "pair #{num} ({group}): {left:?} >= {right:?}"
        );
    }
}

#[test]
fn probe_pairs_sort_and_sortby_match_excel() {
    let mut e = new_engine();
    for &(num, _group, left, right, _excel) in PROBE_PAIRS {
        let r = num as u32;
        // Put [left, right] in cols 1..=2 and companion tags [1, 2] in cols 3..=4
        e.set_cell_value("Sheet1", r, 1, LiteralValue::Text(left.into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 2, LiteralValue::Text(right.into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 3, LiteralValue::Number(1.0))
            .unwrap();
        e.set_cell_value("Sheet1", r, 4, LiteralValue::Number(2.0))
            .unwrap();
        // SORT ascending & descending over 2-element row (by_col = TRUE)
        eval_formula(&mut e, r, 5, &format!("=INDEX(SORT(A{r}:B{r},1,1,TRUE),1)"));
        eval_formula(
            &mut e,
            r,
            6,
            &format!("=INDEX(SORT(A{r}:B{r},1,-1,TRUE),1)"),
        );
        // SORTBY ascending & descending (returns companion tag 1 or 2)
        eval_formula(
            &mut e,
            r,
            7,
            &format!("=INDEX(SORTBY(C{r}:D{r},A{r}:B{r},1),1)"),
        );
        eval_formula(
            &mut e,
            r,
            8,
            &format!("=INDEX(SORTBY(C{r}:D{r},A{r}:B{r},-1),1)"),
        );
    }
    e.evaluate_all().unwrap();

    for &(num, group, left, right, excel) in PROBE_PAIRS {
        let r = num as u32;
        let expected = if num == 96 { Ordering::Greater } else { excel };
        // Stable sort: on Equal, first element (left, tag 1) stays first in both asc and desc.
        let (want_asc_val, want_asc_tag) = match expected {
            Ordering::Less | Ordering::Equal => (left, 1.0),
            Ordering::Greater => (right, 2.0),
        };
        let (want_desc_val, want_desc_tag) = match expected {
            Ordering::Greater | Ordering::Equal => (left, 1.0),
            Ordering::Less => (right, 2.0),
        };
        assert_eq!(
            e.get_cell_value("Sheet1", r, 5),
            Some(LiteralValue::Text(want_asc_val.into())),
            "SORT asc pair #{num} ({group}): {left:?} vs {right:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 6),
            Some(LiteralValue::Text(want_desc_val.into())),
            "SORT desc pair #{num} ({group}): {left:?} vs {right:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 7),
            Some(LiteralValue::Number(want_asc_tag)),
            "SORTBY asc pair #{num} ({group}): {left:?} vs {right:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 8),
            Some(LiteralValue::Number(want_desc_tag)),
            "SORTBY desc pair #{num} ({group}): {left:?} vs {right:?}"
        );
    }
}

#[test]
fn probe_pairs_criteria_order_and_lookup_match_excel() {
    let mut e = new_engine();
    for &(num, _group, left, right, _excel) in PROBE_PAIRS {
        let r = num as u32;
        e.set_cell_value("Sheet1", r, 1, LiteralValue::Text(left.into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 2, LiteralValue::Text(right.into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 3, LiteralValue::Number(10.0))
            .unwrap();
        e.set_cell_value("Sheet1", r, 4, LiteralValue::Number(20.0))
            .unwrap();
        // COUNTIF / COUNTIFS with `<` and `>`
        eval_formula(&mut e, r, 5, &format!("=COUNTIF(A{r},\"<\"&B{r})"));
        eval_formula(&mut e, r, 6, &format!("=COUNTIF(A{r},\">\"&B{r})"));
        eval_formula(
            &mut e,
            r,
            7,
            &format!("=COUNTIFS(A{r},\"<\"&B{r},C{r},\">0\")"),
        );
        // MAXIFS with `<=` on {A, B}
        eval_formula(
            &mut e,
            r,
            8,
            &format!("=MAXIFS(C{r}:D{r},A{r}:B{r},\"<=\"&B{r})"),
        );
        // LOOKUP in both directions:
        // LOOKUP(right, {left}, {1}) -> 1 iff left <= right, else #N/A
        // LOOKUP(left, {right}, {1}) -> 1 iff right <= left, else #N/A
        eval_formula(&mut e, r, 9, &format!("=LOOKUP(B{r},A{r},C{r})"));
        eval_formula(&mut e, r, 10, &format!("=LOOKUP(A{r},B{r},D{r})"));
    }

    // DCOUNTA over a small database with `<` and `>` text criteria
    e.set_cell_value("Db", 1, 1, LiteralValue::Text("Key".into()))
        .unwrap();
    e.set_cell_value("Db", 2, 1, LiteralValue::Text("a_1".into()))
        .unwrap();
    e.set_cell_value("Db", 3, 1, LiteralValue::Text("a1".into()))
        .unwrap();
    e.set_cell_value("Db", 4, 1, LiteralValue::Text("b".into()))
        .unwrap();
    e.set_cell_value("Db", 1, 3, LiteralValue::Text("Key".into()))
        .unwrap();
    e.set_cell_value("Db", 2, 3, LiteralValue::Text("<a1".into()))
        .unwrap();
    e.set_cell_value("Db", 1, 4, LiteralValue::Text("Key".into()))
        .unwrap();
    e.set_cell_value("Db", 2, 4, LiteralValue::Text(">a_1".into()))
        .unwrap();
    e.set_cell_formula("Db", 5, 1, parse("=DCOUNTA(A1:A4,\"Key\",C1:C2)").unwrap())
        .unwrap();
    e.set_cell_formula("Db", 5, 2, parse("=DCOUNTA(A1:A4,\"Key\",D1:D2)").unwrap())
        .unwrap();

    // XMATCH("its", {"it's"}, -1) -> #N/A (since its < it's)
    eval_formula(&mut e, 105, 1, "=XMATCH(\"its\",{\"it's\"},-1)");
    // COUNTIF(H1:H2, "<=ae") over æ, ae -> 2
    e.set_cell_value("Sheet1", 106, 1, LiteralValue::Text("æ".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 107, 1, LiteralValue::Text("ae".into()))
        .unwrap();
    eval_formula(&mut e, 106, 2, "=COUNTIF(A106:A107,\"<=ae\")");

    e.evaluate_all().unwrap();

    for &(num, group, left, right, excel) in PROBE_PAIRS {
        let r = num as u32;
        let expected = if num == 96 { Ordering::Greater } else { excel };
        let want_lt = if expected == Ordering::Less { 1.0 } else { 0.0 };
        let want_gt = if expected == Ordering::Greater {
            1.0
        } else {
            0.0
        };
        assert_eq!(
            e.get_cell_value("Sheet1", r, 5),
            Some(LiteralValue::Number(want_lt)),
            "COUNTIF < pair #{num} ({group}): {left:?} vs {right:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 6),
            Some(LiteralValue::Number(want_gt)),
            "COUNTIF > pair #{num} ({group}): {left:?} vs {right:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 7),
            Some(LiteralValue::Number(want_lt)),
            "COUNTIFS < pair #{num} ({group}): {left:?} vs {right:?}"
        );
        // right <= right is always true so max is always 20.0
        assert_eq!(
            e.get_cell_value("Sheet1", r, 8),
            Some(LiteralValue::Number(20.0)),
            "MAXIFS <= pair #{num} ({group})"
        );
        let want_lk_fwd = if expected != Ordering::Greater {
            LiteralValue::Number(10.0)
        } else {
            LiteralValue::Error(ExcelErrorKind::Na.into())
        };
        let want_lk_rev = if expected != Ordering::Less {
            LiteralValue::Number(20.0)
        } else {
            LiteralValue::Error(ExcelErrorKind::Na.into())
        };
        assert_eq!(
            e.get_cell_value("Sheet1", r, 9),
            Some(want_lk_fwd),
            "LOOKUP fwd pair #{num} ({group}): {left:?} vs {right:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 10),
            Some(want_lk_rev),
            "LOOKUP rev pair #{num} ({group}): {left:?} vs {right:?}"
        );
    }

    assert_eq!(
        e.get_cell_value("Db", 5, 1),
        Some(LiteralValue::Number(1.0))
    );
    assert_eq!(
        e.get_cell_value("Db", 5, 2),
        Some(LiteralValue::Number(2.0))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 105, 1),
        Some(LiteralValue::Error(ExcelErrorKind::Na.into()))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 106, 2),
        Some(LiteralValue::Number(2.0))
    );
}

#[test]
fn operators_spill_open_range_and_edit() {
    let mut e = new_engine();
    // Spill: ={"a_1";"b"}<"a1" -> [TRUE; FALSE]
    eval_formula(&mut e, 1, 3, "={\"a_1\";\"b\"}<\"a1\"");

    // Padded open range: A1="a_1", A2="a1", A3="z" -> =INDEX(A:A<"m", 1..=3) and SUMPRODUCT
    e.set_cell_value("Sheet1", 1, 1, LiteralValue::Text("a_1".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 2, 1, LiteralValue::Text("a1".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 3, 1, LiteralValue::Text("z".into()))
        .unwrap();
    eval_formula(&mut e, 1, 4, "=INDEX(A:A<\"a1\",1)");
    eval_formula(&mut e, 2, 4, "=INDEX(A:A<\"a1\",2)");
    eval_formula(&mut e, 3, 4, "=INDEX(A:A<\"m\",3)");
    // Direct scalar comparison that we will edit
    eval_formula(&mut e, 5, 4, "=A1<A2");

    e.evaluate_all().unwrap();

    assert_eq!(
        e.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Boolean(true))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 2, 3),
        Some(LiteralValue::Boolean(false))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 1, 4),
        Some(LiteralValue::Boolean(true))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 2, 4),
        Some(LiteralValue::Boolean(false))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 3, 4),
        Some(LiteralValue::Boolean(false))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 5, 4),
        Some(LiteralValue::Boolean(true))
    );

    // Edit A1 from "a_1" to "it's" and A2 from "a1" to "its": "it's" > "its", so A1<A2 flips to FALSE
    e.set_cell_value("Sheet1", 1, 1, LiteralValue::Text("it's".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 2, 1, LiteralValue::Text("its".into()))
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(
        e.get_cell_value("Sheet1", 5, 4),
        Some(LiteralValue::Boolean(false))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 1, 4),
        Some(LiteralValue::Boolean(false))
    );
}

#[test]
fn blast_radius_controls_stay_green() {
    let mut e = new_engine();
    // E2:E4 = aa, ab, ac
    e.set_cell_value("Sheet1", 2, 5, LiteralValue::Text("aa".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 3, 5, LiteralValue::Text("ab".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 4, 5, LiteralValue::Text("ac".into()))
        .unwrap();

    let cases: &[(&str, LiteralValue)] = &[
        (
            "=IF(\"é\"<\"f\",\"less\",\"other\")",
            LiteralValue::Text("less".into()),
        ),
        (
            "=INDEX(SORT({\"f\";\"é\";\"e\"}),2)",
            LiteralValue::Text("é".into()),
        ),
        (
            "=MATCH(\"a-b\",{\"aa\",\"ab\",\"ac\"},1)",
            LiteralValue::Int(2),
        ),
        ("=LOOKUP(\"a-b\",E2:E4)", LiteralValue::Text("ab".into())),
        ("=COUNTIF(E2:E4,\">a-b\")", LiteralValue::Number(1.0)),
        ("=\"a-b\"<\"ab\"", LiteralValue::Boolean(false)),
        ("=\"a--b\">\"a-b\"", LiteralValue::Boolean(true)),
        ("=\"ΑΣ\"=\"ας\"", LiteralValue::Boolean(true)),
        ("=MATCH(\"b\",{\"a\",5,\"c\"},1)", LiteralValue::Int(1)),
        ("=EXACT(UNICHAR(230),\"ae\")", LiteralValue::Boolean(false)),
        (
            "=\"a\"&UNICHAR(769)&UNICHAR(173)&UNICHAR(807)=\"a\"&UNICHAR(807)&UNICHAR(769)",
            LiteralValue::Boolean(false),
        ),
    ];

    for (i, (f, _)) in cases.iter().enumerate() {
        eval_formula(&mut e, (i + 1) as u32, 1, f);
    }
    e.evaluate_all().unwrap();

    for (i, (f, want)) in cases.iter().enumerate() {
        let got = e.get_cell_value("Sheet1", (i + 1) as u32, 1);
        let matches = match (&got, want) {
            (Some(LiteralValue::Number(a)), LiteralValue::Int(b)) => *a == (*b as f64),
            (Some(LiteralValue::Int(a)), LiteralValue::Number(b)) => (*a as f64) == *b,
            (Some(a), b) => a == b,
            _ => false,
        };
        assert!(matches, "control {f}: got {got:?}, want {want:?}");
    }
}

fn excel_str(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn assert_val_eq(got: Option<LiteralValue>, want: LiteralValue, ctx: &str) {
    let ok = match (&got, &want) {
        (Some(LiteralValue::Number(a)), LiteralValue::Int(b)) => *a == (*b as f64),
        (Some(LiteralValue::Int(a)), LiteralValue::Number(b)) => (*a as f64) == *b,
        (Some(a), b) => a == b,
        _ => false,
    };
    assert!(ok, "{ctx}: got {got:?}, want {want:?}");
}

/// 82 strictly increasing words straight from `text-order-592-probe_computed.xlsx`
/// sheet `Chars` column I (symbols, digits, ASCII letters, apostrophe, hyphen,
/// Latin accents, ø, Greek, Cyrillic).
const CHARS_ORDER_WORDS: &[&str] = &[
    "a b", "a!b", "a\"b", "a#b", "a$b", "a%b", "a&b", "a(b", "a)b", "a*b", "a,b", "a.b", "a/b",
    "a:b", "a;b", "a?b", "a@b", "a[b", "a\\b", "a]b", "a^b", "a_b", "a`b", "a{b", "a|b", "a}b",
    "a~b", "a+b", "a<b", "a=b", "a>b", "a0b", "a1b", "a2b", "a3b", "a4b", "a5b", "a6b", "a7b",
    "a8b", "a9b", "aab", "aáb", "aàb", "aäb", "a'b", "a-b", "abb", "acb", "açb", "adb", "aeb",
    "aéb", "aèb", "afb", "agb", "ahb", "aib", "ajb", "akb", "alb", "amb", "anb", "añb", "aob",
    "aöb", "aøb", "apb", "aqb", "arb", "asb", "atb", "aub", "aüb", "avb", "awb", "axb", "ayb",
    "azb", "aαb", "aβb", "aяb",
];

#[test]
fn probe_pairs_approx_lookups_match_excel_on_arrays_and_ranges() {
    let mut e = new_engine();
    for &(num, _group, left, right, _excel) in PROBE_PAIRS {
        let r = num as u32;
        let ls = excel_str(left);
        let rs = excel_str(right);

        // Small ranges: A{r}=left, B{r}=right, C{r}="hit_l", D{r}="hit_r"
        e.set_cell_value("Sheet1", r, 1, LiteralValue::Text(left.into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 2, LiteralValue::Text(right.into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 3, LiteralValue::Text("hit_l".into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 4, LiteralValue::Text("hit_r".into()))
            .unwrap();
        // Horizontal range pair in row 200+r: A=left, B=right; row 300+r: A="hit_l", B="hit_r"
        // Use a dedicated 2-row block per pair on SheetH so HLOOKUP ranges don't overlap.
        let hr = (r - 1) * 2 + 1;
        e.set_cell_value("SheetH", hr, 1, LiteralValue::Text(left.into()))
            .unwrap();
        e.set_cell_value("SheetH", hr, 2, LiteralValue::Text(right.into()))
            .unwrap();
        e.set_cell_value("SheetH", hr + 1, 1, LiteralValue::Text("hit_l".into()))
            .unwrap();
        e.set_cell_value("SheetH", hr + 1, 2, LiteralValue::Text("hit_r".into()))
            .unwrap();

        // Single-element probe formulas over ARRAYS:
        // col 5: MATCH(left, {right}, 1) -> 1 iff right <= left (i.e. left >= right)
        // col 6: MATCH(right, {left}, 1) -> 1 iff left <= right
        // col 7: MATCH(left, {right}, -1) -> 1 iff right >= left (i.e. left <= right)
        // col 8: MATCH(right, {left}, -1) -> 1 iff left >= right
        // col 9: VLOOKUP(right, {left, "hit_l"}, 2, TRUE) -> "hit_l" iff left <= right
        // col 10: HLOOKUP(right, {left; "hit_l"}, 2, TRUE) -> "hit_l" iff left <= right
        eval_formula(&mut e, r, 5, &format!("=MATCH({ls},{{{rs}}},1)"));
        eval_formula(&mut e, r, 6, &format!("=MATCH({rs},{{{ls}}},1)"));
        eval_formula(&mut e, r, 7, &format!("=MATCH({ls},{{{rs}}},-1)"));
        eval_formula(&mut e, r, 8, &format!("=MATCH({rs},{{{ls}}},-1)"));
        eval_formula(
            &mut e,
            r,
            9,
            &format!("=VLOOKUP({rs},{{{ls},\"hit_l\"}},2,TRUE)"),
        );
        eval_formula(
            &mut e,
            r,
            10,
            &format!("=HLOOKUP({rs},{{{ls};\"hit_l\"}},2,TRUE)"),
        );

        // Same over SMALL RANGES:
        eval_formula(&mut e, r, 11, &format!("=MATCH(A{r},B{r}:B{r},1)"));
        eval_formula(&mut e, r, 12, &format!("=MATCH(B{r},A{r}:A{r},1)"));
        eval_formula(&mut e, r, 13, &format!("=MATCH(A{r},B{r}:B{r},-1)"));
        eval_formula(&mut e, r, 14, &format!("=MATCH(B{r},A{r}:A{r},-1)"));
        eval_formula(&mut e, r, 15, &format!("=VLOOKUP(B{r},A{r}:C{r},3,TRUE)"));
        eval_formula(
            &mut e,
            r,
            16,
            &format!("=HLOOKUP(B{r},SheetH!A{hr}:A{},2,TRUE)", hr + 1),
        );

        // 2-element sorted pairs (ascending and descending) for non-equal pairs:
        let expected = if num == 96 { Ordering::Greater } else { _excel };
        let (lo, hi) = if expected == Ordering::Greater {
            (right, left)
        } else {
            (left, right)
        };
        let los = excel_str(lo);
        let his = excel_str(hi);
        let vr = (r - 1) * 2 + 1;
        e.set_cell_value("SheetV", vr, 1, LiteralValue::Text(lo.into()))
            .unwrap();
        e.set_cell_value("SheetV", vr + 1, 1, LiteralValue::Text(hi.into()))
            .unwrap();
        e.set_cell_value("SheetV", vr, 2, LiteralValue::Text("lo_lbl".into()))
            .unwrap();
        e.set_cell_value("SheetV", vr + 1, 2, LiteralValue::Text("hi_lbl".into()))
            .unwrap();
        // Descending in cols 3..=4
        e.set_cell_value("SheetV", vr, 3, LiteralValue::Text(hi.into()))
            .unwrap();
        e.set_cell_value("SheetV", vr + 1, 3, LiteralValue::Text(lo.into()))
            .unwrap();

        // col 17: MATCH(hi, {lo, hi}, 1) -> 2
        // col 18: MATCH(hi, SheetV!A{vr}:A{vr+1}, 1) -> 2
        // col 19: MATCH(lo, {hi, lo}, -1) -> 2 (or 1 when lo == hi)
        // col 20: MATCH(lo, SheetV!C{vr}:C{vr+1}, -1) -> 2 (or 1 when lo == hi)
        // col 21: VLOOKUP(hi, SheetV!A{vr}:B{vr+1}, 2, TRUE) -> "hi_lbl"
        eval_formula(&mut e, r, 17, &format!("=MATCH({his},{{{los},{his}}},1)"));
        eval_formula(
            &mut e,
            r,
            18,
            &format!("=MATCH({his},SheetV!A{vr}:A{},1)", vr + 1),
        );
        eval_formula(&mut e, r, 19, &format!("=MATCH({los},{{{his},{los}}},-1)"));
        eval_formula(
            &mut e,
            r,
            20,
            &format!("=MATCH({los},SheetV!C{vr}:C{},-1)", vr + 1),
        );
        eval_formula(
            &mut e,
            r,
            21,
            &format!("=VLOOKUP({his},SheetV!A{vr}:B{},2,TRUE)", vr + 1),
        );
    }

    e.evaluate_all().unwrap();

    let na = LiteralValue::Error(ExcelErrorKind::Na.into());
    for &(num, group, left, right, excel) in PROBE_PAIRS {
        let r = num as u32;
        let expected = if num == 96 { Ordering::Greater } else { excel };
        let want_ge = if expected != Ordering::Less {
            LiteralValue::Number(1.0)
        } else {
            na.clone()
        };
        let want_le = if expected != Ordering::Greater {
            LiteralValue::Number(1.0)
        } else {
            na.clone()
        };
        let want_hit_le = if expected != Ordering::Greater {
            LiteralValue::Text("hit_l".into())
        } else {
            na.clone()
        };

        for (col, want, desc) in [
            (5, want_ge.clone(), "array MATCH(a,{b},1)"),
            (6, want_le.clone(), "array MATCH(b,{a},1)"),
            (7, want_le.clone(), "array MATCH(a,{b},-1)"),
            (8, want_ge.clone(), "array MATCH(b,{a},-1)"),
            (9, want_hit_le.clone(), "array VLOOKUP"),
            (10, want_hit_le.clone(), "array HLOOKUP"),
            (11, want_ge.clone(), "range MATCH(a,b,1)"),
            (12, want_le.clone(), "range MATCH(b,a,1)"),
            (13, want_le.clone(), "range MATCH(a,b,-1)"),
            (14, want_ge.clone(), "range MATCH(b,a,-1)"),
            (15, want_hit_le.clone(), "range VLOOKUP"),
            (16, want_hit_le.clone(), "range HLOOKUP"),
        ] {
            assert_val_eq(
                e.get_cell_value("Sheet1", r, col),
                want,
                &format!("pair #{num} ({group}) {left:?} vs {right:?} {desc}"),
            );
        }

        // 2-element sorted pair checks:
        // Ascending mode=1 on [lo, hi] searching hi always returns 2 (last of duplicates if equal).
        assert_val_eq(
            e.get_cell_value("Sheet1", r, 17),
            LiteralValue::Number(2.0),
            &format!("pair #{num} array 2-el asc"),
        );
        assert_val_eq(
            e.get_cell_value("Sheet1", r, 18),
            LiteralValue::Number(2.0),
            &format!("pair #{num} range 2-el asc"),
        );
        // Descending mode=-1 on [hi, lo] searching lo returns 1 if equal (first match), else 2.
        let want_desc = if expected == Ordering::Equal {
            1.0
        } else {
            2.0
        };
        assert_val_eq(
            e.get_cell_value("Sheet1", r, 19),
            LiteralValue::Number(want_desc),
            &format!("pair #{num} array 2-el desc"),
        );
        assert_val_eq(
            e.get_cell_value("Sheet1", r, 20),
            LiteralValue::Number(want_desc),
            &format!("pair #{num} range 2-el desc"),
        );
        assert_val_eq(
            e.get_cell_value("Sheet1", r, 21),
            LiteralValue::Text("hi_lbl".into()),
            &format!("pair #{num} range 2-el VLOOKUP"),
        );
    }
}

#[test]
fn cyclic_cases_and_blast_radius_typing_and_streamed_rows() {
    use crate::engine::lookup_index_cache::take_approx_text_path_counts;

    let na = LiteralValue::Error(ExcelErrorKind::Na.into());

    // 1. Typing rows + streamed range rows + cyclic array/small-range cases.
    let mut e = new_engine();
    // E2:E4 = aa, ab, ac
    e.set_cell_value("Sheet1", 2, 5, LiteralValue::Text("aa".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 3, 5, LiteralValue::Text("ab".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 4, 5, LiteralValue::Text("ac".into()))
        .unwrap();
    // E6:G6 = aa, ab, ac (horizontal)
    e.set_cell_value("Sheet1", 6, 5, LiteralValue::Text("aa".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 6, 6, LiteralValue::Text("ab".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 6, 7, LiteralValue::Text("ac".into()))
        .unwrap();
    // F2:F4 = e, é, f
    e.set_cell_value("Sheet1", 2, 6, LiteralValue::Text("e".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 3, 6, LiteralValue::Text("é".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 4, 6, LiteralValue::Text("f".into()))
        .unwrap();
    // I2:I4 = ac, ab, aa
    e.set_cell_value("Sheet1", 2, 9, LiteralValue::Text("ac".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 3, 9, LiteralValue::Text("ab".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 4, 9, LiteralValue::Text("aa".into()))
        .unwrap();
    // J1:J4 = {"10","1-0","2","10"} and K1:K4 = {"10","2","1-0","10"}
    for (idx, s) in ["10", "1-0", "2", "10"].iter().enumerate() {
        e.set_cell_value(
            "Sheet1",
            (idx + 1) as u32,
            10,
            LiteralValue::Text((*s).into()),
        )
        .unwrap();
    }
    for (idx, s) in ["10", "2", "1-0", "10"].iter().enumerate() {
        e.set_cell_value(
            "Sheet1",
            (idx + 1) as u32,
            11,
            LiteralValue::Text((*s).into()),
        )
        .unwrap();
    }

    let cases: &[(&str, LiteralValue)] = &[
        // Typing rows from blast radius (all match Excel)
        ("=MATCH(\"10\",{\"9\",\"10\"},1)", na.clone()),
        ("=MATCH(\"2\",{\"10\",\"2\"},1)", LiteralValue::Number(2.0)),
        ("=MATCH(\"5\",{1,10},1)", na.clone()),
        (
            "=VLOOKUP(\"60\",{1,\"a\";60,\"b\";90,\"c\"},2,TRUE)",
            na.clone(),
        ),
        (
            "=HLOOKUP(\"60\",{1,60,90;\"a\",\"b\",\"c\"},2,TRUE)",
            na.clone(),
        ),
        ("=MATCH(\"02\",{\"2\",\"10\"},1)", na.clone()),
        ("=MATCH(\"b\",{\"a\",5,\"c\"},1)", LiteralValue::Number(1.0)),
        // Streamed range rows from blast radius
        ("=MATCH(\"a-b\",E2:E4,1)", LiteralValue::Number(2.0)),
        (
            "=VLOOKUP(\"a-b\",E2:E4,1,TRUE)",
            LiteralValue::Text("ab".into()),
        ),
        (
            "=HLOOKUP(\"a-b\",E6:G6,1,TRUE)",
            LiteralValue::Text("ab".into()),
        ),
        ("=MATCH(\"a-b\",I2:I4,-1)", LiteralValue::Number(1.0)),
        ("=MATCH(\"f\",F2:F4,1)", LiteralValue::Number(3.0)),
        // Cyclic cases in both shapes and both directions: #N/A everywhere.
        // Note: Excel returns 2 for MATCH("1-0",{"10","1-0","2","10"},1) because
        // it binary-searches unsorted data without checking (tracked by task xwzh).
        (
            "=MATCH(\"1-0\",{\"10\",\"1-0\",\"2\",\"10\"},1)",
            na.clone(),
        ),
        (
            "=MATCH(\"1-0\",{\"10\",\"1-0\",\"2\",\"10\"},-1)",
            na.clone(),
        ),
        (
            "=MATCH(\"1-0\",{\"10\",\"2\",\"1-0\",\"10\"},1)",
            na.clone(),
        ),
        (
            "=MATCH(\"1-0\",{\"10\",\"2\",\"1-0\",\"10\"},-1)",
            na.clone(),
        ),
        ("=MATCH(\"1-0\",J1:J4,1)", na.clone()),
        ("=MATCH(\"1-0\",J1:J4,-1)", na.clone()),
        ("=MATCH(\"1-0\",K1:K4,1)", na.clone()),
        ("=MATCH(\"1-0\",K1:K4,-1)", na.clone()),
    ];
    for (i, (f, _)) in cases.iter().enumerate() {
        eval_formula(&mut e, (i + 1) as u32, 1, f);
    }
    e.evaluate_all().unwrap();
    for (i, (f, want)) in cases.iter().enumerate() {
        assert_val_eq(
            e.get_cell_value("Sheet1", (i + 1) as u32, 1),
            want.clone(),
            f,
        );
    }

    // 2. Cyclic cases across all three range paths (streamed, admitted projection,
    // and over-budget indexed fallback): check both the exact 4-cell sequences on
    // LookupIndex and 64-cell cyclic ranges end-to-end through Engine.
    for (label, seq, mode) in [
        ("cyc_asc", ["10", "1-0", "2", "10"], 1),
        ("cyc_desc", ["10", "2", "1-0", "10"], -1),
    ] {
        use crate::builtins::lookup::lookup_utils::approximate_search_in_view;
        use crate::engine::DateSystem;
        use crate::engine::lookup_index_cache::{
            BuildOutcome, LookupAxis, LookupIndex, LookupIndexCache, LookupIndexKey, estimate_bytes,
        };
        use crate::engine::range_view::RangeView;

        // Exact 4-cell range: streamed, admitted projection, and over-budget fallback.
        let small_rows: Vec<Vec<LiteralValue>> = seq
            .iter()
            .map(|s| vec![LiteralValue::Text((*s).into())])
            .collect();
        let small_view = RangeView::from_owned_rows(small_rows, DateSystem::Excel1900);
        let BuildOutcome::Built(small_proj) = LookupIndex::build(
            &small_view,
            LookupAxis::ColumnInView(0),
            DateSystem::Excel1900,
        )
        .unwrap() else {
            panic!("{label}: expected built small index");
        };
        let BuildOutcome::Built(small_fb_base) = LookupIndex::build(
            &small_view,
            LookupAxis::ColumnInView(0),
            DateSystem::Excel1900,
        )
        .unwrap() else {
            panic!("{label}: expected built small fallback index");
        };
        let small_fb_cache = LookupIndexCache::new(small_fb_base.bytes + 16);
        let small_fb = small_fb_cache
            .insert_if_room(
                LookupIndexKey {
                    snapshot_id: 1,
                    sheet_id: 0,
                    start_row: 0,
                    start_col: 0,
                    end_row: 3,
                    end_col: 0,
                    axis: LookupAxis::ColumnInView(0),
                },
                small_fb_base,
            )
            .expect("small base index fits");
        let needle_10 = LiteralValue::Text("1-0".into());
        assert_eq!(
            approximate_search_in_view(
                &small_view,
                LookupAxis::ColumnInView(0),
                &needle_10,
                mode,
                DateSystem::Excel1900,
            )
            .unwrap(),
            None,
            "{label}: exact 4-cell streamed"
        );
        assert_eq!(
            small_proj.find_approximate(&needle_10, mode),
            None,
            "{label}: exact 4-cell projection"
        );
        assert_eq!(
            small_fb.find_approximate(&needle_10, mode),
            None,
            "{label}: exact 4-cell fallback"
        );

        // 64-cell cyclic range end-to-end through Engine (4 cyclic cells + 60
        // 20-byte tail cells so even the compact flat-arena projection exceeds
        // `estimate_bytes - base_bytes`).
        let tail_cell = "10000000000000000000";
        let mut rows: Vec<Vec<LiteralValue>> = seq
            .iter()
            .map(|s| vec![LiteralValue::Text((*s).into())])
            .collect();
        for _ in 5..=64u32 {
            rows.push(vec![LiteralValue::Text(tail_cell.into())]);
        }
        let view = RangeView::from_owned_rows(rows, DateSystem::Excel1900);
        let BuildOutcome::Built(base_idx) =
            LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900).unwrap()
        else {
            panic!("{label}: expected built base index");
        };
        let fallback_budget = base_idx.bytes.max(estimate_bytes(64, 0)) + 16;

        for (path_name, budget) in [
            (
                "admitted_proj",
                EvalConfig::default().lookup_index_cache_max_bytes,
            ),
            ("over_budget_fallback", fallback_budget),
        ] {
            let mut eng = Engine::new(
                TestWorkbook::default(),
                EvalConfig {
                    enable_parallel: false,
                    family_execution: false,
                    lookup_index_cache_max_bytes: budget,
                    ..super::common::arrow_eval_config()
                },
            );
            for (i, s) in seq.iter().enumerate() {
                eng.set_cell_value("S", (i + 1) as u32, 1, LiteralValue::Text((*s).into()))
                    .unwrap();
            }
            for r in 5..=64u32 {
                eng.set_cell_value("S", r, 1, LiteralValue::Text(tail_cell.into()))
                    .unwrap();
            }
            // 6 distinct needles so calls 1..=3 stream and calls 4..=6 hit built index
            let needles = ["1-0", "1-0a", "1-0b", "1-0c", "1-0d", "1-0e"];
            for (i, n) in needles.iter().enumerate() {
                eng.set_cell_formula(
                    "S",
                    (i + 1) as u32,
                    2,
                    parse(format!("=MATCH({},{},{mode})", excel_str(n), "$A$1:$A$64")).unwrap(),
                )
                .unwrap();
            }
            let _ = take_approx_text_path_counts();
            eng.evaluate_all().unwrap();
            let counts = take_approx_text_path_counts();
            assert_eq!(
                counts.streamed_searches, 3,
                "{label}/{path_name}: {counts:?}"
            );
            assert_eq!(
                counts.projection_builds, 1,
                "{label}/{path_name}: {counts:?}"
            );
            if path_name == "admitted_proj" {
                assert_eq!(
                    counts.projection_admitted, 1,
                    "{label}/{path_name}: {counts:?}"
                );
                assert_eq!(
                    counts.projection_searches, 3,
                    "{label}/{path_name}: {counts:?}"
                );
                assert_eq!(
                    counts.indexed_fallbacks, 0,
                    "{label}/{path_name}: {counts:?}"
                );
            } else {
                assert_eq!(
                    counts.projection_rejected, 1,
                    "{label}/{path_name}: {counts:?}"
                );
                assert_eq!(
                    counts.projection_searches, 0,
                    "{label}/{path_name}: {counts:?}"
                );
                assert_eq!(
                    counts.indexed_fallbacks, 3,
                    "{label}/{path_name}: {counts:?}"
                );
            }
            for i in 1..=6u32 {
                assert_val_eq(
                    eng.get_cell_value("S", i, 2),
                    na.clone(),
                    &format!("{label}/{path_name} call {i}"),
                );
            }
        }
    }
}

#[test]
fn large_ranges_exercise_streamed_projection_and_fallback_with_counters() {
    use crate::engine::DateSystem;
    use crate::engine::lookup_index_cache::{
        BuildOutcome, LookupAxis, LookupIndex, estimate_bytes, take_approx_text_path_counts,
    };
    use crate::engine::range_view::RangeView;

    // Dataset 1: 101-cell ["a_x", "a00", ..., "a99"]
    let mut set_a: Vec<String> = Vec::with_capacity(101);
    set_a.push("a_x".to_string());
    for i in 0..100 {
        set_a.push(format!("a{i:02}"));
    }
    let set_a_desc: Vec<String> = set_a.iter().rev().cloned().collect();

    // Dataset 2: 82-word Chars-order set
    let set_chars: Vec<String> = CHARS_ORDER_WORDS.iter().map(|s| (*s).to_string()).collect();
    let set_chars_desc: Vec<String> = set_chars.iter().rev().cloned().collect();

    // Helper: column letter for 1-based col index (1 -> A, 27 -> AA, ...)
    fn col_name(mut col: u32) -> String {
        let mut s = Vec::new();
        while col > 0 {
            let rem = (col - 1) % 26;
            s.push((b'A' + rem as u8) as char);
            col = (col - 1) / 26;
        }
        s.into_iter().rev().collect()
    }

    struct LargeRangeCase<'a> {
        name: &'a str,
        items: &'a [String],
        mode: i32,
        is_row: bool,
        use_formulas: bool,
        use_vh_lookup: bool,
        queries: Vec<(&'a str, u32)>,
    }

    let configs = vec![
        LargeRangeCase {
            name: "a101_asc_col_loaded_match",
            items: &set_a,
            mode: 1,
            is_row: false,
            use_formulas: false,
            use_vh_lookup: false,
            queries: vec![
                ("a_x", 1),
                ("a00", 2),
                ("a25", 27),
                ("a50", 52),
                ("a75", 77),
                ("a99", 101),
            ],
        },
        LargeRangeCase {
            name: "a101_desc_col_loaded_match",
            items: &set_a_desc,
            mode: -1,
            is_row: false,
            use_formulas: false,
            use_vh_lookup: false,
            queries: vec![
                ("a99", 1),
                ("a75", 25),
                ("a50", 50),
                ("a25", 75),
                ("a00", 100),
                ("a_x", 101),
            ],
        },
        LargeRangeCase {
            name: "a101_asc_row_formula_hlookup",
            items: &set_a,
            mode: 1,
            is_row: true,
            use_formulas: true,
            use_vh_lookup: true,
            queries: vec![
                ("a_x", 1),
                ("a10", 12),
                ("a30", 32),
                ("a50", 52),
                ("a80", 82),
                ("a99", 101),
            ],
        },
        LargeRangeCase {
            name: "a101_desc_row_loaded_match",
            items: &set_a_desc,
            mode: -1,
            is_row: true,
            use_formulas: false,
            use_vh_lookup: false,
            queries: vec![
                ("a98", 2),
                ("a60", 40),
                ("a40", 60),
                ("a20", 80),
                ("a01", 99),
                ("a_x", 101),
            ],
        },
        LargeRangeCase {
            name: "chars82_asc_col_formula_vlookup",
            items: &set_chars,
            mode: 1,
            is_row: false,
            use_formulas: true,
            use_vh_lookup: true,
            queries: vec![
                ("a b", 1),
                ("a_b", 22),
                ("a1b", 33),
                ("a'b", 46),
                ("a-b", 47),
                ("aéb", 53),
            ],
        },
        LargeRangeCase {
            name: "chars82_desc_row_loaded_match",
            items: &set_chars_desc,
            mode: -1,
            is_row: true,
            use_formulas: false,
            use_vh_lookup: false,
            queries: vec![
                ("aяb", 1),
                ("aéb", 30),
                ("a-b", 36),
                ("a'b", 37),
                ("a1b", 50),
                ("a b", 82),
            ],
        },
    ];

    for LargeRangeCase {
        name,
        items,
        mode,
        is_row,
        use_formulas,
        use_vh_lookup,
        queries,
    } in &configs
    {
        let len = items.len() as u32;
        let range_ref = if *is_row {
            format!("Data!$A$1:${}$1", col_name(len))
        } else {
            format!("Data!$A$1:$A${len}")
        };
        let table_ref = if *is_row {
            format!("Data!$A$1:${}$2", col_name(len))
        } else {
            format!("Data!$A$1:$B${len}")
        };

        let populate = |eng: &mut Engine<TestWorkbook>| {
            for (i, item) in items.iter().enumerate() {
                let pos = (i + 1) as u32;
                let (r, c, lr, lc) = if *is_row {
                    (1, pos, 2, pos)
                } else {
                    (pos, 1, pos, 2)
                };
                if *use_formulas {
                    let f = format!("={}&\"\"", excel_str(item));
                    eng.set_cell_formula("Data", r, c, parse(&f).unwrap())
                        .unwrap();
                } else {
                    eng.set_cell_value("Data", r, c, LiteralValue::Text(item.clone()))
                        .unwrap();
                }
                eng.set_cell_value("Data", lr, lc, LiteralValue::Text(format!("lbl_{pos}")))
                    .unwrap();
            }
        };

        // Measure exact base LookupIndex bytes and size the fallback cap above
        // `estimate_bytes(len, 0)` (so the base index is built and admitted)
        // yet below `base_bytes + projection_bytes` (so the projection falls back).
        let base_bytes = {
            let rows: Vec<Vec<LiteralValue>> = items
                .iter()
                .map(|s| vec![LiteralValue::Text(s.clone())])
                .collect();
            let view = RangeView::from_owned_rows(rows, DateSystem::Excel1900);
            let BuildOutcome::Built(idx) =
                LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900)
                    .unwrap()
            else {
                panic!("{name}: expected built base index");
            };
            idx.bytes
        };
        let fallback_budget = base_bytes.max(estimate_bytes(items.len(), 0)) + 64;

        // Test 1: Admitted projection (calls 1..=3 stream, call 4 builds + searches, calls 5..=6 search)
        // Test 2: Over-budget indexed fallback
        for (path, budget) in [
            (
                "admitted",
                EvalConfig::default().lookup_index_cache_max_bytes,
            ),
            ("fallback", fallback_budget),
        ] {
            let mut eng = Engine::new(
                TestWorkbook::default(),
                EvalConfig {
                    enable_parallel: false,
                    family_execution: false,
                    lookup_index_cache_max_bytes: budget,
                    ..super::common::arrow_eval_config()
                },
            );
            populate(&mut eng);
            for (idx, (needle, _want)) in queries.iter().enumerate() {
                let row = (idx + 1) as u32;
                let expr = if *use_vh_lookup {
                    if *is_row {
                        format!("=HLOOKUP({},{table_ref},2,TRUE)", excel_str(needle))
                    } else {
                        format!("=VLOOKUP({},{table_ref},2,TRUE)", excel_str(needle))
                    }
                } else {
                    format!("=MATCH({},{range_ref},{mode})", excel_str(needle))
                };
                eng.set_cell_formula("Out", row, 1, parse(&expr).unwrap())
                    .unwrap();
            }

            let _ = take_approx_text_path_counts();
            eng.evaluate_all().unwrap();
            let counts = take_approx_text_path_counts();

            assert_eq!(counts.streamed_searches, 3, "{name}/{path}: {counts:?}");
            assert_eq!(counts.projection_builds, 1, "{name}/{path}: {counts:?}");
            if path == "admitted" {
                assert_eq!(counts.projection_admitted, 1, "{name}/{path}: {counts:?}");
                assert_eq!(counts.projection_rejected, 0, "{name}/{path}: {counts:?}");
                assert_eq!(counts.projection_searches, 3, "{name}/{path}: {counts:?}");
                assert_eq!(counts.indexed_fallbacks, 0, "{name}/{path}: {counts:?}");
            } else {
                assert_eq!(counts.projection_admitted, 0, "{name}/{path}: {counts:?}");
                assert_eq!(counts.projection_rejected, 1, "{name}/{path}: {counts:?}");
                assert_eq!(counts.projection_searches, 0, "{name}/{path}: {counts:?}");
                assert_eq!(counts.indexed_fallbacks, 3, "{name}/{path}: {counts:?}");
            }

            for (idx, (needle, want)) in queries.iter().enumerate() {
                let row = (idx + 1) as u32;
                let expected_val = if *use_vh_lookup {
                    LiteralValue::Text(format!("lbl_{want}"))
                } else {
                    LiteralValue::Number(*want as f64)
                };
                assert_val_eq(
                    eng.get_cell_value("Out", row, 1),
                    expected_val,
                    &format!("{name}/{path} needle={needle:?}"),
                );
            }
        }
    }

    // Plus one family_execution = true run (10 calls of MATCH("a50", A1:A101, 1) -> 52).
    let mut fam = Engine::new(
        TestWorkbook::default(),
        EvalConfig {
            enable_parallel: false,
            family_execution: true,
            ..super::common::arrow_eval_config()
        },
    );
    for (i, item) in set_a.iter().enumerate() {
        fam.set_cell_value(
            "Sheet1",
            (i + 1) as u32,
            1,
            LiteralValue::Text(item.clone()),
        )
        .unwrap();
    }
    for row in 1..=10u32 {
        eval_formula(&mut fam, row, 2, "=MATCH(\"a50\",$A$1:$A$101,1)");
    }
    fam.evaluate_all().unwrap();
    for row in 1..=10u32 {
        assert_val_eq(
            fam.get_cell_value("Sheet1", row, 2),
            LiteralValue::Number(52.0),
            &format!("family_on call {row}"),
        );
    }
}

#[test]
fn approx_text_selection_edge_cases() {
    use crate::builtins::lookup::core::binary_search_match;
    use crate::builtins::lookup::lookup_utils::approximate_search_in_view;
    use crate::engine::DateSystem;
    use crate::engine::lookup_index_cache::{
        BuildOutcome, LookupAxis, LookupIndex, LookupIndexCache, LookupIndexKey,
    };
    use crate::engine::range_view::RangeView;

    // 1. Formula `=""` (empty text) is kept and true blanks are skipped, as in Excel.
    //    Duplicate runs separated by skipped cells return last match for mode=1 and first for mode=-1.
    let mut e = new_engine();
    // Row 1: true blank (skipped)
    // Row 2: formula ="" (kept! "" < "a")
    eval_formula(&mut e, 2, 1, "=\"\"");
    // Row 3: number 42 (skipped)
    e.set_cell_value("Sheet1", 3, 1, LiteralValue::Number(42.0))
        .unwrap();
    // Row 4: "ab" (first of duplicate run)
    e.set_cell_value("Sheet1", 4, 1, LiteralValue::Text("ab".into()))
        .unwrap();
    // Row 5: true blank (skipped inside duplicate run)
    // Row 6: boolean TRUE (skipped inside duplicate run)
    e.set_cell_value("Sheet1", 6, 1, LiteralValue::Boolean(true))
        .unwrap();
    // Row 7: "AB" (second of duplicate run; equal to "ab" in Excel order)
    e.set_cell_value("Sheet1", 7, 1, LiteralValue::Text("AB".into()))
        .unwrap();
    // Row 8: "ac"
    e.set_cell_value("Sheet1", 8, 1, LiteralValue::Text("ac".into()))
        .unwrap();
    // Distinct labels in column B
    for r in 1..=8u32 {
        e.set_cell_value("Sheet1", r, 2, LiteralValue::Text(format!("row_{r}")))
            .unwrap();
    }

    // Horizontal mirror in SheetH (rows 1..=2, cols 1..=8)
    e.set_cell_formula("SheetH", 1, 2, parse("=\"\"").unwrap())
        .unwrap();
    e.set_cell_value("SheetH", 1, 3, LiteralValue::Number(42.0))
        .unwrap();
    e.set_cell_value("SheetH", 1, 4, LiteralValue::Text("ab".into()))
        .unwrap();
    e.set_cell_value("SheetH", 1, 6, LiteralValue::Boolean(true))
        .unwrap();
    e.set_cell_value("SheetH", 1, 7, LiteralValue::Text("AB".into()))
        .unwrap();
    e.set_cell_value("SheetH", 1, 8, LiteralValue::Text("ac".into()))
        .unwrap();
    for c in 1..=8u32 {
        e.set_cell_value("SheetH", 2, c, LiteralValue::Text(format!("col_{c}")))
            .unwrap();
    }

    eval_formula(&mut e, 1, 4, "=MATCH(\"\",A1:A8,1)");
    eval_formula(&mut e, 2, 4, "=MATCH(\"ab\",A1:A8,1)");
    eval_formula(&mut e, 3, 4, "=VLOOKUP(\"\",A1:B8,2,TRUE)");
    eval_formula(&mut e, 4, 4, "=VLOOKUP(\"ab\",A1:B8,2,TRUE)");
    eval_formula(&mut e, 5, 4, "=HLOOKUP(\"\",SheetH!A1:H2,2,TRUE)");
    eval_formula(&mut e, 6, 4, "=HLOOKUP(\"ab\",SheetH!A1:H2,2,TRUE)");

    // Descending duplicate run separated by skipped cells: ["ac", "AB", 99, "ab", =""]
    e.set_cell_value("Sheet1", 1, 6, LiteralValue::Text("ac".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 2, 6, LiteralValue::Text("AB".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 3, 6, LiteralValue::Number(99.0))
        .unwrap();
    e.set_cell_value("Sheet1", 4, 6, LiteralValue::Text("ab".into()))
        .unwrap();
    eval_formula(&mut e, 5, 6, "=\"\"");
    eval_formula(&mut e, 7, 4, "=MATCH(\"ab\",F1:F5,-1)");
    eval_formula(&mut e, 8, 4, "=MATCH(\"\",F1:F5,-1)");

    // Errors skipped on array and streamed paths (and an axis with an error is never indexed).
    e.set_cell_value("ErrS", 1, 1, LiteralValue::Text("aa".into()))
        .unwrap();
    eval_formula(&mut e, 1, 8, "=MATCH(\"ab\",{\"aa\",1/0,\"ab\",\"ac\"},1)");
    e.set_cell_formula("ErrS", 2, 1, parse("=1/0").unwrap())
        .unwrap();
    e.set_cell_value("ErrS", 3, 1, LiteralValue::Text("ab".into()))
        .unwrap();
    for r in 4..=68u32 {
        e.set_cell_value("ErrS", r, 1, LiteralValue::Text(format!("b{r:02}")))
            .unwrap();
    }
    let err_needles = ["ab", "ac", "ad", "ae", "af", "ag"];
    for (i, needle) in err_needles.iter().enumerate() {
        e.set_cell_formula(
            "ErrS",
            (i + 1) as u32,
            2,
            parse(format!("=MATCH(\"{needle}\",$A$1:$A$68,1)")).unwrap(),
        )
        .unwrap();
    }

    e.evaluate_all().unwrap();

    assert_val_eq(
        e.get_cell_value("Sheet1", 1, 4),
        LiteralValue::Number(2.0),
        "MATCH \"\" asc",
    );
    assert_val_eq(
        e.get_cell_value("Sheet1", 2, 4),
        LiteralValue::Number(7.0),
        "MATCH ab dup asc",
    );
    assert_val_eq(
        e.get_cell_value("Sheet1", 3, 4),
        LiteralValue::Text("row_2".into()),
        "VLOOKUP \"\" label",
    );
    assert_val_eq(
        e.get_cell_value("Sheet1", 4, 4),
        LiteralValue::Text("row_7".into()),
        "VLOOKUP ab dup label",
    );
    assert_val_eq(
        e.get_cell_value("Sheet1", 5, 4),
        LiteralValue::Text("col_2".into()),
        "HLOOKUP \"\" label",
    );
    assert_val_eq(
        e.get_cell_value("Sheet1", 6, 4),
        LiteralValue::Text("col_7".into()),
        "HLOOKUP ab dup label",
    );
    assert_val_eq(
        e.get_cell_value("Sheet1", 7, 4),
        LiteralValue::Number(2.0),
        "MATCH ab dup desc",
    );
    assert_val_eq(
        e.get_cell_value("Sheet1", 8, 4),
        LiteralValue::Number(5.0),
        "MATCH \"\" desc",
    );
    assert_val_eq(
        e.get_cell_value("Sheet1", 1, 8),
        LiteralValue::Number(3.0),
        "array skips error",
    );
    for (i, needle) in err_needles.iter().enumerate() {
        assert_val_eq(
            e.get_cell_value("ErrS", (i + 1) as u32, 2),
            LiteralValue::Number(3.0),
            &format!("streamed skips error call {} ({needle})", i + 1),
        );
    }
    // Axis with an error crosses the build threshold and is explicitly refused.
    let err_report = e.last_lookup_index_cache_report();
    assert_eq!(err_report.builds, 0, "{err_report:?}");
    assert!(err_report.skipped_error > 0, "{err_report:?}");

    // Also verify all 4 paths agree on empty text + duplicate run separated by blanks/numbers.
    let vals = vec![
        LiteralValue::Empty,
        LiteralValue::Text(String::new()),
        LiteralValue::Number(42.0),
        LiteralValue::Text("ab".into()),
        LiteralValue::Empty,
        LiteralValue::Boolean(true),
        LiteralValue::Text("AB".into()),
        LiteralValue::Text("ac".into()),
    ];
    let view = RangeView::from_owned_rows(
        vals.iter().cloned().map(|v| vec![v]).collect(),
        DateSystem::Excel1900,
    );
    let build = || {
        let BuildOutcome::Built(idx) =
            LookupIndex::build(&view, LookupAxis::ColumnInView(0), DateSystem::Excel1900).unwrap()
        else {
            panic!("expected built index");
        };
        idx
    };
    let proj_idx = build();
    let fb_base = build();
    let fb_cache = LookupIndexCache::new(fb_base.bytes);
    let fb_idx = fb_cache
        .insert_if_room(
            LookupIndexKey {
                snapshot_id: 1,
                sheet_id: 0,
                start_row: 0,
                start_col: 0,
                end_row: 7,
                end_col: 0,
                axis: LookupAxis::ColumnInView(0),
            },
            fb_base,
        )
        .unwrap();

    for (needle_str, want) in [("", Some(1)), ("ab", Some(6)), ("ac", Some(7))] {
        let needle = LiteralValue::Text(needle_str.into());
        assert_eq!(
            binary_search_match(&vals, &needle, 1, DateSystem::Excel1900).unwrap(),
            want
        );
        assert_eq!(
            approximate_search_in_view(
                &view,
                LookupAxis::ColumnInView(0),
                &needle,
                1,
                DateSystem::Excel1900,
            )
            .unwrap(),
            want
        );
        assert_eq!(proj_idx.find_approximate(&needle, 1), want);
        assert_eq!(fb_idx.find_approximate(&needle, 1), want);
    }
}

#[test]
fn probe_pairs_equality_operators_match_excel() {
    let mut e = new_engine();
    for &(num, _group, left, right, _excel) in PROBE_PAIRS {
        let r = num as u32;
        e.set_cell_value("Sheet1", r, 1, LiteralValue::Text(left.into()))
            .unwrap();
        e.set_cell_value("Sheet1", r, 2, LiteralValue::Text(right.into()))
            .unwrap();
        eval_formula(&mut e, r, 3, &format!("=A{r}=B{r}"));
        eval_formula(&mut e, r, 4, &format!("=B{r}=A{r}"));
        eval_formula(&mut e, r, 5, &format!("=A{r}<>B{r}"));
        eval_formula(&mut e, r, 6, &format!("=B{r}<>A{r}"));
    }

    // Blast radius `=` rows and `<>` counterparts
    let eq_rows: &[(&str, bool)] = &[
        ("=\"straße\"=\"strasse\"", true),
        ("=\"straße\"<>\"strasse\"", false),
        ("=\"æ\"=\"ae\"", true),
        ("=\"æ\"<>\"ae\"", false),
        ("=UNICHAR(223)&\"-a\"=\"ss-a\"", true),
        ("=UNICHAR(223)&\"-a\"<>\"ss-a\"", false),
        ("=\"a\"&UNICHAR(65279)&\"b\"=\"ab\"", true),
        ("=\"a\"&UNICHAR(65279)&\"b\"<>\"ab\"", false),
    ];
    for (idx, (f, _)) in eq_rows.iter().enumerate() {
        eval_formula(&mut e, (idx + 1) as u32, 8, f);
    }

    e.evaluate_all().unwrap();

    for &(num, group, left, right, excel) in PROBE_PAIRS {
        let r = num as u32;
        let expected = if num == 96 { Ordering::Greater } else { excel };
        let is_eq = expected == Ordering::Equal;
        assert_eq!(
            e.get_cell_value("Sheet1", r, 3),
            Some(LiteralValue::Boolean(is_eq)),
            "pair #{num} ({group}): {left:?} = {right:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 4),
            Some(LiteralValue::Boolean(is_eq)),
            "pair #{num} ({group}): {right:?} = {left:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 5),
            Some(LiteralValue::Boolean(!is_eq)),
            "pair #{num} ({group}): {left:?} <> {right:?}"
        );
        assert_eq!(
            e.get_cell_value("Sheet1", r, 6),
            Some(LiteralValue::Boolean(!is_eq)),
            "pair #{num} ({group}): {right:?} <> {left:?}"
        );
    }

    for (idx, (f, want)) in eq_rows.iter().enumerate() {
        assert_eq!(
            e.get_cell_value("Sheet1", (idx + 1) as u32, 8),
            Some(LiteralValue::Boolean(*want)),
            "blast radius eq row {f}"
        );
    }
}

#[test]
fn filled_down_text_eq_and_if_lt_agree_across_family_lift_modes() {
    // Check filled-down `=A{r}=B{r}` and `=IF(A{r}<B{r},"lt","ge")` across the
    // 100 probe pairs with family_execution off, family_lift off, and family_lift on,
    // both sequential and parallel (like `check_lift` in `family_execution.rs`).
    // Fill 800 rows (8 repeats of the 100 probe pairs, 1,600 formulas total) so
    // parallel chunking keeps run chunks >= 2 members even under debug-build timing.
    const REPEATS: usize = 8;
    type RowResult = (Option<LiteralValue>, Option<LiteralValue>);
    let run = |cfg: EvalConfig| -> (Vec<RowResult>, u64) {
        let mut e = Engine::new(TestWorkbook::default(), cfg);
        for rep in 0..REPEATS {
            for &(num, _group, left, right, _excel) in PROBE_PAIRS {
                let r = (rep * PROBE_PAIRS.len() + num) as u32;
                e.set_cell_value("Sheet1", r, 1, LiteralValue::Text(left.into()))
                    .unwrap();
                e.set_cell_value("Sheet1", r, 2, LiteralValue::Text(right.into()))
                    .unwrap();
                eval_formula(&mut e, r, 3, &format!("=A{r}=B{r}"));
                eval_formula(&mut e, r, 4, &format!("=IF(A{r}<B{r},\"lt\",\"ge\")"));
            }
        }
        e.evaluate_all().unwrap();
        let lifted = e.lifted_members_for_test();
        let mut vals = Vec::with_capacity(REPEATS * PROBE_PAIRS.len());
        for rep in 0..REPEATS {
            for &(num, ..) in PROBE_PAIRS {
                let r = (rep * PROBE_PAIRS.len() + num) as u32;
                vals.push((
                    e.get_cell_value("Sheet1", r, 3),
                    e.get_cell_value("Sheet1", r, 4),
                ));
            }
        }
        (vals, lifted)
    };

    let expected: Vec<RowResult> = (0..REPEATS)
        .flat_map(|_| {
            PROBE_PAIRS
                .iter()
                .map(|&(num, _group, _left, _right, excel)| {
                    let ord = if num == 96 { Ordering::Greater } else { excel };
                    (
                        Some(LiteralValue::Boolean(ord == Ordering::Equal)),
                        Some(LiteralValue::Text(
                            if ord == Ordering::Less { "lt" } else { "ge" }.into(),
                        )),
                    )
                })
        })
        .collect();

    for parallel in [false, true] {
        let base = EvalConfig {
            enable_parallel: parallel,
            ..super::common::arrow_eval_config()
        };
        let (oracle_vals, oracle_lifted) = run(EvalConfig {
            family_execution: false,
            ..base.clone()
        });
        let (walk_vals, walk_lifted) = run(EvalConfig {
            family_lift: false,
            ..base.clone()
        });
        let (lift_vals, lift_lifted) = run(base);

        assert_eq!(oracle_lifted, 0, "parallel={parallel}");
        assert_eq!(walk_lifted, 0, "parallel={parallel}");
        assert!(
            lift_lifted > 0,
            "expected family lift to run for filled-down = and IF(<) (parallel={parallel})"
        );
        assert_eq!(
            oracle_vals, expected,
            "oracle vs Excel, parallel={parallel}"
        );
        assert_eq!(
            walk_vals, oracle_vals,
            "walk vs oracle, parallel={parallel}"
        );
        assert_eq!(
            lift_vals, oracle_vals,
            "lift vs oracle, parallel={parallel}"
        );
    }
}

#[test]
fn equality_arrays_spill_open_range_and_post_edit_recalc() {
    let mut e = new_engine();

    // Array equality / inequality
    eval_formula(
        &mut e,
        1,
        3,
        "=INDEX({\"æ\",\"straße\"}={\"ae\",\"strasse\"},1)",
    );
    eval_formula(
        &mut e,
        2,
        3,
        "=INDEX({\"æ\",\"straße\"}={\"ae\",\"strasse\"},2)",
    );
    eval_formula(&mut e, 3, 3, "=INDEX({\"æ\",\"a\"}<>{\"ae\",\"b\"},1)");
    eval_formula(&mut e, 4, 3, "=INDEX({\"æ\",\"a\"}<>{\"ae\",\"b\"},2)");

    // Spill: ={"straße";"a"}="strasse" -> [TRUE; FALSE]
    eval_formula(&mut e, 1, 5, "={\"straße\";\"a\"}=\"strasse\"");

    // Padded open range: A1="æ", A2="ae", A3="b" -> INDEX(A:A="ae", 1..=3)
    e.set_cell_value("Sheet1", 1, 1, LiteralValue::Text("æ".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 2, 1, LiteralValue::Text("ae".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 3, 1, LiteralValue::Text("b".into()))
        .unwrap();
    eval_formula(&mut e, 1, 6, "=INDEX(A:A=\"ae\",1)");
    eval_formula(&mut e, 2, 6, "=INDEX(A:A=\"ae\",2)");
    eval_formula(&mut e, 3, 6, "=INDEX(A:A=\"ae\",3)");
    // Direct scalar equality cell that we will edit
    eval_formula(&mut e, 5, 6, "=A1=A2");

    e.evaluate_all().unwrap();

    assert_eq!(
        e.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Boolean(true))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 2, 3),
        Some(LiteralValue::Boolean(true))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 3, 3),
        Some(LiteralValue::Boolean(false))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 4, 3),
        Some(LiteralValue::Boolean(true))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 1, 5),
        Some(LiteralValue::Boolean(true))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 2, 5),
        Some(LiteralValue::Boolean(false))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 1, 6),
        Some(LiteralValue::Boolean(true))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 2, 6),
        Some(LiteralValue::Boolean(true))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 3, 6),
        Some(LiteralValue::Boolean(false))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 5, 6),
        Some(LiteralValue::Boolean(true))
    );

    // Post-edit recalculation: change A1 from "æ" to "af" -> A1=A2 and INDEX(A:A="ae",1) flip to FALSE
    e.set_cell_value("Sheet1", 1, 1, LiteralValue::Text("af".into()))
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(
        e.get_cell_value("Sheet1", 5, 6),
        Some(LiteralValue::Boolean(false))
    );
    assert_eq!(
        e.get_cell_value("Sheet1", 1, 6),
        Some(LiteralValue::Boolean(false))
    );
}

#[test]
fn text_comparison_keeps_function_specific_equality_rules() {
    let mut e = new_engine();
    let na = LiteralValue::Error(ExcelErrorKind::Na.into());

    // H1:H2 = æ, ae
    e.set_cell_value("Sheet1", 1, 8, LiteralValue::Text("æ".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 2, 8, LiteralValue::Text("ae".into()))
        .unwrap();
    // E2:E4 = aa, ab, ac
    e.set_cell_value("Sheet1", 2, 5, LiteralValue::Text("aa".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 3, 5, LiteralValue::Text("ab".into()))
        .unwrap();
    e.set_cell_value("Sheet1", 4, 5, LiteralValue::Text("ac".into()))
        .unwrap();

    let pinned: &[(&str, LiteralValue)] = &[
        // Excel = 2; criteria `=` keeps exact-match folding (task 8h5w)
        ("=COUNTIF(H1:H2,\"ae\")", LiteralValue::Number(1.0)),
        // Excel = 0; criteria `<>` keeps exact-match folding (task 8h5w)
        ("=COUNTIF(H1:H2,\"<>ae\")", LiteralValue::Number(1.0)),
        // Excel = 1; UNIQUE by rows keeps its own equality (task 8h5w)
        (
            "=ROWS(UNIQUE(VSTACK(UNICHAR(230),\"ae\")))",
            LiteralValue::Number(2.0),
        ),
        // Excel = 1; UNIQUE by columns keeps its own equality (task 8h5w)
        (
            "=COLUMNS(UNIQUE(HSTACK(UNICHAR(230),\"ae\"),TRUE))",
            LiteralValue::Number(2.0),
        ),
        // UNIQUE folds case but keeps the distinct expansion cases above.
        ("=ROWS(UNIQUE({\"ab\";\"AB\"}))", LiteralValue::Number(1.0)),
        // Excel = 1; exact XMATCH keeps exact-match folding (task 8h5w)
        ("=XMATCH(\"straße\",{\"strasse\"},0)", na.clone()),
        // Excel = 2; XMATCH -1 text search tracked by task 5cm2
        ("=XMATCH(\"a-b\",E2:E4,-1)", na.clone()),
        // Excel = 3; XLOOKUP -1 text search tracked by task 5cm2
        (
            "=XLOOKUP(\"a-b\",{\"ac\",\"aa\",\"ab\"},{1,2,3},,-1,1)",
            na.clone(),
        ),
        // Excel = #N/A; XMATCH -1 numeric-text coercion tracked by task 5cm2
        (
            "=XMATCH(\"10\",{\"2\",\"9\"},-1,1)",
            LiteralValue::Number(2.0),
        ),
        // Excel = #N/A; numeric needle approximate lookup coercion tracked by task bp4s
        ("=MATCH(5,{\"1\",\"10\"},1)", LiteralValue::Number(1.0)),
        // Excel = #N/A; numeric needle vs booleans tracked by task bp4s
        ("=MATCH(1,{FALSE,TRUE},1)", LiteralValue::Number(2.0)),
        // Excel = "a"; numeric needle HLOOKUP lenient coercion tracked by task bp4s
        (
            "=HLOOKUP(5,{1,\"3\",10;\"a\",\"b\",\"c\"},2,TRUE)",
            LiteralValue::Text("b".into()),
        ),
    ];

    for (idx, (f, _)) in pinned.iter().enumerate() {
        eval_formula(&mut e, (idx + 1) as u32, 1, f);
    }
    e.evaluate_all().unwrap();

    for (idx, (f, want)) in pinned.iter().enumerate() {
        assert_val_eq(
            e.get_cell_value("Sheet1", (idx + 1) as u32, 1),
            want.clone(),
            &format!("pinned disagreement {f}"),
        );
    }
}
