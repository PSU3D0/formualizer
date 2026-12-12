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
