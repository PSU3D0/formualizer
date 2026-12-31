//! `XLOOKUP` and `XMATCH` with match mode -1 or 1 (#839): the next smaller or
//! larger value in Excel's order, numbers < text < FALSE < TRUE < errors <
//! blank, by a linear scan in search modes 1 and -1 and Excel's binary search
//! in 2 and -2, with no order check. Also match mode 0 with search mode 2 or
//! -2, the same binary search, and wildcard mode with them (#VALUE!).
//!
//! Every expected value is Excel's. Unless a comment cites another source,
//! it was measured on Excel 16.0 build 20625 (Windows, en-GB) for #839.

use super::common::arrow_eval_config;
use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn n(v: f64) -> LiteralValue {
    LiteralValue::Number(v)
}
fn s(v: &str) -> LiteralValue {
    LiteralValue::Text(v.into())
}
fn b(v: bool) -> LiteralValue {
    LiteralValue::Boolean(v)
}
fn err(kind: ExcelErrorKind) -> LiteralValue {
    LiteralValue::Error(ExcelError::new(kind))
}
fn na() -> LiteralValue {
    err(ExcelErrorKind::Na)
}
const BLANK: LiteralValue = LiteralValue::Empty;

/// `(row, col)` of an A1 address such as `"AB12"`.
fn a1(address: &str) -> (u32, u32) {
    let split = address.find(|c: char| c.is_ascii_digit()).unwrap();
    let (letters, digits) = address.split_at(split);
    let col = letters.bytes().fold(0, |col, l| {
        col * 26 + u32::from(l.to_ascii_uppercase() - b'A' + 1)
    });
    (digits.parse().unwrap(), col)
}

/// A workbook under test: data sheets, then formulas on `Out`, column A.
struct Book {
    engine: Engine<TestWorkbook>,
}

impl Book {
    fn new() -> Self {
        Self::with(Engine::new(TestWorkbook::new(), EvalConfig::default()))
    }

    fn with(mut engine: Engine<TestWorkbook>) -> Self {
        engine.add_sheet("Out").unwrap();
        Self { engine }
    }

    fn sheet(&mut self, name: &str) -> &mut Self {
        if name != "Sheet1" && self.engine.graph.sheet_id(name).is_none() {
            self.engine.add_sheet(name).unwrap();
        }
        self
    }

    /// Writes `values` down from `top` (blank cells are left unset); a text
    /// starting with `=` is a formula.
    fn down(&mut self, sheet: &str, top: &str, values: &[LiteralValue]) -> &mut Self {
        self.sheet(sheet);
        let (row, col) = a1(top);
        for (i, value) in values.iter().enumerate() {
            self.put(sheet, row + i as u32, col, value);
        }
        self
    }

    /// Writes `values` across from `left`.
    fn across(&mut self, sheet: &str, left: &str, values: &[LiteralValue]) -> &mut Self {
        self.sheet(sheet);
        let (row, col) = a1(left);
        for (i, value) in values.iter().enumerate() {
            self.put(sheet, row, col + i as u32, value);
        }
        self
    }

    fn put(&mut self, sheet: &str, row: u32, col: u32, value: &LiteralValue) {
        match value {
            LiteralValue::Empty => {}
            LiteralValue::Text(t) if t.starts_with('=') => {
                self.engine
                    .set_cell_formula(sheet, row, col, parse(t).unwrap())
                    .unwrap();
            }
            v => self
                .engine
                .set_cell_value(sheet, row, col, v.clone())
                .unwrap(),
        }
    }

    fn get(&self, sheet: &str, address: &str) -> Option<LiteralValue> {
        let (row, col) = a1(address);
        self.engine.get_cell_value(sheet, row, col)
    }

    /// Evaluates each formula in `Out!A1`, `A2`, ... and reports every
    /// result that differs from its expected value.
    fn check(&mut self, cases: &[(&str, LiteralValue)]) {
        for (i, (formula, _)) in cases.iter().enumerate() {
            self.engine
                .set_cell_formula("Out", i as u32 + 1, 1, parse(formula).unwrap())
                .unwrap_or_else(|e| panic!("{formula}: {e:?}"));
        }
        self.engine.evaluate_all().unwrap();
        let wrong: Vec<String> = cases
            .iter()
            .enumerate()
            .filter_map(|(i, (formula, want))| {
                let got = self.engine.get_cell_value("Out", i as u32 + 1, 1);
                (!same(got.as_ref(), want))
                    .then(|| format!("{formula}: want {want:?}, got {got:?}"))
            })
            .collect();
        assert!(
            wrong.is_empty(),
            "{} of {} differ:\n{}",
            wrong.len(),
            cases.len(),
            wrong.join("\n")
        );
    }
}

/// A formula result against an expected value: numbers by value, errors by
/// kind; a formula that returns a blank cell shows 0.
fn same(got: Option<&LiteralValue>, want: &LiteralValue) -> bool {
    let number = |v: &LiteralValue| match v {
        LiteralValue::Number(x) => Some(*x),
        LiteralValue::Int(i) => Some(*i as f64),
        LiteralValue::Empty => Some(0.0),
        _ => None,
    };
    match (got.unwrap_or(&BLANK), want) {
        (LiteralValue::Error(a), LiteralValue::Error(b)) => a.kind == b.kind,
        (g, w) => match (number(g), number(w)) {
            (Some(x), Some(y)) => x == y,
            _ => g == w,
        },
    }
}

/// E1:E3 = aa, ab, ac: the data of the issue.
fn issue_book() -> Book {
    let mut book = Book::new();
    book.down("Sheet1", "E1", &[s("aa"), s("ab"), s("ac")]);
    book
}

#[test]
fn the_issue_rows_give_excels_values() {
    // The 18 rows of #839, as the issue measured them in Excel.
    issue_book().check(&[
        ("=XMATCH(\"a-b\",{\"aa\",\"ab\",\"ac\"},-1)", n(2.0)),
        ("=XMATCH(\"a-b\",{\"aa\",\"ab\",\"ac\"},1)", n(3.0)),
        ("=XMATCH(\"a-b\",Sheet1!E1:E3,-1)", n(2.0)),
        ("=XMATCH(\"a-b\",Sheet1!E1:E3,1)", n(3.0)),
        ("=XLOOKUP(\"a-b\",Sheet1!E1:E3,Sheet1!E1:E3,,-1)", s("ab")),
        (
            "=XLOOKUP(\"a-b\",{\"ac\",\"aa\",\"ab\"},{1,2,3},,-1,1)",
            n(3.0),
        ),
        (
            "=XLOOKUP(\"a-b\",{\"ac\",\"aa\",\"ab\"},{1,2,3},,-1,-1)",
            n(3.0),
        ),
        ("=XMATCH(\"b\",{\"a\",\"a\",\"a\",\"c\"},-1,1)", n(1.0)),
        ("=XMATCH(\"b\",{\"a\",\"a\",\"a\",\"c\"},-1,-1)", n(3.0)),
        ("=XMATCH(\"b\",{\"a\",\"a\",\"a\",\"c\"},-1,2)", n(3.0)),
        ("=XMATCH(\"b\",{\"a\",\"a\",\"a\",\"c\"},-1,-2)", n(1.0)),
        ("=XMATCH(\"b\",{\"c\",\"a\",\"a\",\"a\"},-1,-2)", n(2.0)),
        ("=XMATCH(\"b\",{9,\"a\",\"c\"},-1,1)", n(2.0)),
        ("=XMATCH(\"b\",{9,\"c\"},-1,1)", n(1.0)),
        ("=XMATCH(\"10\",{\"2\",\"9\"},-1,1)", na()),
        ("=XMATCH(\"a-b\",{\"aa\",\"ab\",1,\"ac\"},-1,2)", n(3.0)),
        (
            "=XMATCH(\"b\",{\"a\",\"b\",\"b\",\"b\",\"c\"},-1,2)",
            n(2.0),
        ),
        (
            "=XMATCH(\"b\",{\"c\",\"b\",\"b\",\"b\",\"a\"},1,-2)",
            n(4.0),
        ),
    ]);
}

#[test]
fn rows_pinned_for_task_5cm2_now_give_excels_values() {
    // Formerly pinned disagreements of `text_order.rs`, data in E2:E4.
    let mut book = Book::new();
    book.down("Sheet1", "E2", &[s("aa"), s("ab"), s("ac")]);
    book.check(&[
        ("=XMATCH(\"a-b\",Sheet1!E2:E4,-1)", n(2.0)),
        (
            "=XLOOKUP(\"a-b\",{\"ac\",\"aa\",\"ab\"},{1,2,3},,-1,1)",
            n(3.0),
        ),
        ("=XMATCH(\"10\",{\"2\",\"9\"},-1,1)", na()),
    ]);
}

/// The data of two Excel datasets recorded by the xlcalc project (MIT,
/// commit `90d79b94`, Windows Excel 16.0.20430 en-US), rebuilt here: each
/// sheet holds the searched values and, beside them, a label per row.
fn recorded_book() -> Book {
    let labels = |prefix: &str, count: usize| -> Vec<LiteralValue> {
        (1..=count).map(|i| s(&format!("{prefix}{i}"))).collect()
    };
    let nums = |values: &[f64]| -> Vec<LiteralValue> { values.iter().map(|&v| n(v)).collect() };
    let mut book = Book::new();
    // Text keys across with numbers above them, ascending and descending.
    book.across("Txt", "B1", &nums(&[2.0, 3.0, 4.0, 5.0, 6.0]))
        .across("Txt", "B2", &[s("a"), s("b"), s("c"), s("d"), s("e")])
        .across("Txt", "H1", &nums(&[6.0, 5.0, 4.0, 3.0, 2.0]))
        .across("Txt", "H2", &[s("e"), s("d"), s("c"), s("b"), s("a")]);
    // Runs of equal values, ascending in A and descending in D.
    let up = [
        1.0, 2.0, 3.0, 4.0, 5.0, 5.0, 5.0, 6.0, 7.0, 7.0, 7.0, 8.0, 9.0,
    ];
    let down: Vec<f64> = up.iter().rev().copied().collect();
    book.down("Run", "A1", &nums(&up))
        .down("Run", "B1", &labels("u", 13))
        .down("Run", "D1", &nums(&down))
        .down("Run", "E1", &labels("d", 13));
    // Mixed types in no order; numbers with text labels; text with numbers.
    book.down(
        "Mix",
        "A1",
        &[n(2.0), n(5.0), n(4.0), n(5.0), n(3.0), b(true), s("ala")],
    )
    .down("Mix", "B1", &labels("x", 7))
    .down("Mix", "D1", &nums(&[2.0, 3.0, 4.0, 5.0, 6.0]))
    .down("Mix", "E1", &[s("a"), s("b"), s("c"), s("d"), s("e")])
    .down("Mix", "G1", &nums(&[6.0, 5.0, 4.0, 3.0, 2.0]))
    .down("Mix", "H1", &[s("e"), s("d"), s("c"), s("b"), s("a")]);
    // Unsorted (1, 9, 5, 2, 3 and 3, 8, 1, 9, 5, 2, 7).
    book.down("Uns", "A1", &nums(&[1.0, 9.0, 5.0, 2.0, 3.0]))
        .down("Uns", "B1", &labels("p", 5))
        .down("Uns", "D1", &nums(&[3.0, 8.0, 1.0, 9.0, 5.0, 2.0, 7.0]))
        .down("Uns", "E1", &labels("q", 7));
    // A blank inside the data, and an error.
    book.down(
        "Gap",
        "A1",
        &[n(1.0), n(2.0), BLANK, n(4.0), n(5.0), n(6.0)],
    )
    .down("Gap", "B1", &labels("g", 6))
    .down(
        "Gap",
        "D1",
        &[n(1.0), n(2.0), n(3.0), BLANK, n(5.0), n(6.0), n(7.0)],
    )
    .down("Gap", "E1", &labels("h", 7))
    .down(
        "Gap",
        "G1",
        &[n(1.0), n(2.0), n(3.0), s("=NA()"), n(5.0), n(6.0), n(7.0)],
    )
    .down("Gap", "H1", &labels("k", 7))
    .down("Gap", "J1", &[n(1.0), s("=NA()"), BLANK, n(3.0)])
    .down("Gap", "K1", &labels("e", 4))
    .down("Gap", "M1", &[n(9.0), n(8.0), BLANK, n(6.0), n(5.0)])
    .down("Gap", "N1", &labels("dd", 5));
    // Sorted by type: 1, 2, 3, "a", "b", TRUE.
    book.down(
        "Typ",
        "A1",
        &[n(1.0), n(2.0), n(3.0), s("a"), s("b"), b(true)],
    )
    .down("Typ", "B1", &labels("t", 6));
    // Runs of 3 among 1, 3, 3, 3, 3, 5, 7, and the reverse.
    book.down("Tie", "A1", &nums(&[1.0, 3.0, 3.0, 3.0, 3.0, 5.0, 7.0]))
        .down("Tie", "B1", &labels("a", 7))
        .down("Tie", "D1", &nums(&[7.0, 5.0, 3.0, 3.0, 3.0, 3.0, 1.0]))
        .down("Tie", "E1", &labels("z", 7));
    // A reference longer than its values: 1 to 5, read as A1:A10.
    book.down("Len", "A1", &nums(&[1.0, 2.0, 3.0, 4.0, 5.0]))
        .down("Len", "B1", &labels("l", 10));
    // Whole columns: 1 to 5 in A and 9 to 5 in D, then blanks.
    book.down("Col", "A1", &nums(&[1.0, 2.0, 3.0, 4.0, 5.0]))
        .down("Col", "B1", &labels("c", 5))
        .down("Col", "D1", &nums(&[9.0, 8.0, 7.0, 6.0, 5.0]))
        .down("Col", "E1", &labels("w", 5));
    // Text for wildcards: Abra, Bra, Cada, Fun, Dan in A13:A17, Dan, Fun in
    // A20:A21, numbers beside them.
    book.down(
        "Wc",
        "A13",
        &[s("Abra"), s("Bra"), s("Cada"), s("Fun"), s("Dan")],
    )
    .down("Wc", "B13", &nums(&[1.0, 2.0, 3.0, 4.0, 5.0]))
    .down("Wc", "A20", &[s("Dan"), s("Fun")])
    .down("Wc", "B20", &nums(&[1.0, 2.0]));
    book
}

#[test]
fn recorded_excel_datasets_give_their_values() {
    // The 46 cases of the two datasets in match modes -1 and 1. Each comment
    // names the case (`held` = xlookup-ironcalc-held, `held-2` = ...-held-2).
    recorded_book().check(&[
        // held XLOOKUP#1: binary over text, a number key is below every text
        ("=XLOOKUP(12,Txt!B2:F2,Txt!B1:F1,,1,2)", n(2.0)),
        // held XLOOKUP#2: the same descending, past the end of the text
        ("=XLOOKUP(123,Txt!H2:L2,Txt!H1:L1,,1,-2)", n(2.0)),
        // held XLOOKUP#3: FALSE is above every text
        ("=XLOOKUP(FALSE,Txt!H2:L2,Txt!H1:L1,,-1,-2)", n(6.0)),
        // held XLOOKUP#4: next smaller in a run, whole column, binary
        ("=XLOOKUP(7.1,Run!A:A,Run!B:B,,-1,2)", s("u11")),
        // held XLOOKUP#5: the same descending
        ("=XLOOKUP(7.1,Run!D1:D13,Run!E1:E13,,-1,-2)", s("d3")),
        // held XLOOKUP#6: an equal run, ascending: its first cell
        ("=XLOOKUP(7,Run!A:A,Run!B:B,,-1,2)", s("u9")),
        // held XLOOKUP#7: an equal run, descending: its last cell
        ("=XLOOKUP(7,Run!D1:D13,Run!E1:E13,,-1,-2)", s("d5")),
        // held XLOOKUP#8: linear, a number's next larger is text
        ("=XLOOKUP(10,Mix!A1:A7,Mix!B1:B7,,1)", s("x7")),
        // held XLOOKUP#9: linear from the end, text's next larger is TRUE
        ("=XLOOKUP(\"qwerty\",Mix!A1:A7,Mix!B1:B7,,1,-1)", s("x6")),
        // held XLOOKUP#10: linear, FALSE's next smaller is text
        (
            "=XLOOKUP(FALSE,Mix!A1:A7,Mix!B1:B7,\"Not found\",-1)",
            s("x7"),
        ),
        // held XLOOKUP#11: binary descending over text, number key
        ("=XLOOKUP(12,Mix!H1:H5,Mix!G1:G5,\"-\",1,-2)", n(2.0)),
        // held XLOOKUP#12: binary over numbers, text key is above them
        ("=XLOOKUP(\"a\",Mix!D1:D5,Mix!E1:E5,,-1,2)", s("e")),
        // held XLOOKUP#13: binary descending over text, TRUE key
        ("=XLOOKUP(TRUE,Mix!H1:H5,Mix!G1:G5,,-1,-2)", n(6.0)),
        // held XMATCH#2
        ("=XMATCH(7.1,Run!A:A,-1,2)", n(11.0)),
        // held XMATCH#4
        ("=XMATCH(12,Txt!B2:F2,1,2)", n(1.0)),
        // held XLOOKUP#17: unsorted, binary
        ("=XLOOKUP(4,Uns!A1:A5,Uns!B1:B5,,-1,2)", s("p1")),
        // held XLOOKUP#18
        ("=XLOOKUP(2,Uns!A1:A5,Uns!B1:B5,,1,2)", s("p2")),
        // held XLOOKUP#20: a blank at the middle
        ("=XLOOKUP(2.5,Gap!A1:A6,Gap!B1:B6,,-1,2)", s("g2")),
        // held XLOOKUP#21: the blank is the next larger value
        ("=XLOOKUP(2.5,Gap!A1:A6,Gap!B1:B6,,1,2)", s("g3")),
        // held XLOOKUP#23 to #25: binary over values sorted by type
        ("=XLOOKUP(10,Typ!A1:A6,Typ!B1:B6,,1,2)", s("t4")),
        ("=XLOOKUP(\"z\",Typ!A1:A6,Typ!B1:B6,,1,2)", s("t6")),
        ("=XLOOKUP(FALSE,Typ!A1:A6,Typ!B1:B6,,-1,2)", s("t5")),
        // held XLOOKUP#26 to #29: the same, linear
        ("=XLOOKUP(10,Typ!A1:A6,Typ!B1:B6,,1)", s("t4")),
        ("=XLOOKUP(\"zz\",Typ!A1:A6,Typ!B1:B6,,-1)", s("t5")),
        ("=XLOOKUP(\"zz\",Typ!A1:A6,Typ!B1:B6,,1)", s("t6")),
        ("=XLOOKUP(0.5,Typ!A1:A6,Typ!B1:B6,,-1)", na()),
        // held XLOOKUP#30 to #32: linear past 1, #N/A, blank, 3
        ("=XLOOKUP(2,Gap!J1:J4,Gap!K1:K4,,1)", s("e4")),
        ("=XLOOKUP(2,Gap!J1:J4,Gap!K1:K4,,-1)", s("e1")),
        ("=XLOOKUP(\"x\",Gap!J1:J4,Gap!K1:K4,,-1)", s("e4")),
        // held XLOOKUP#33, #34: a whole column searched from the end
        ("=XLOOKUP(7.1,Col!D:D,Col!E:E,,-1,-2)", na()),
        ("=XLOOKUP(7.1,Col!D:D,Col!E:E,,1,-2)", n(0.0)),
        // held-2 XLOOKUP#4, XMATCH#1: unsorted, the middle passes the key
        ("=XLOOKUP(5,Uns!D1:D7,Uns!E1:E7,,-1,2)", s("q1")),
        ("=XMATCH(5,Uns!D1:D7,1,2)", n(2.0)),
        // held-2 XLOOKUP#7, #8: a blank at the middle
        ("=XLOOKUP(6,Gap!D1:D7,Gap!E1:E7,,-1,2)", s("h3")),
        ("=XLOOKUP(6,Gap!D1:D7,Gap!E1:E7,,1,2)", s("h4")),
        // held-2 XLOOKUP#10: an error at the middle
        ("=XLOOKUP(2.5,Gap!G1:G7,Gap!H1:H7,,1,2)", s("k3")),
        // held-2 XLOOKUP#14, #15: a run, ascending
        ("=XLOOKUP(3,Tie!A1:A7,Tie!B1:B7,,1,2)", s("a2")),
        ("=XLOOKUP(4,Tie!A1:A7,Tie!B1:B7,,-1,2)", s("a5")),
        // held-2 XLOOKUP#17, #18: a run, descending
        ("=XLOOKUP(4,Tie!D1:D7,Tie!E1:E7,,-1,-2)", s("z3")),
        ("=XLOOKUP(4,Tie!D1:D7,Tie!E1:E7,,1,-2)", s("z2")),
        // held-2 XLOOKUP#20, #21: a reference longer than its values
        ("=XLOOKUP(10,Len!A1:A10,Len!B1:B10,,1,2)", s("l6")),
        ("=XLOOKUP(10,Len!A1:A10,Len!B1:B10,,-1,2)", s("l5")),
        // held-2 XLOOKUP#23, XMATCH#2 to #4: whole columns past their values
        ("=XLOOKUP(10,Col!A:A,Col!B:B,,1,2)", n(0.0)),
        ("=XMATCH(10,Col!A:A,1,2)", n(6.0)),
        ("=XMATCH(7.1,Col!D:D,-1,-2)", na()),
        ("=XMATCH(7.1,Col!D:D,1,-2)", n(1_048_576.0)),
    ]);
}

#[test]
fn recorded_exact_and_wildcard_binary_cases_give_their_values() {
    // The 19 cases of the two datasets in match mode 0 with search mode 2 or
    // -2, and their 4 wildcard cases with 2 or -2, on the same data.
    let cases: &[(&str, LiteralValue)] = &[
        // held XMATCH#3: an equal run descending: its last cell
        ("=XMATCH(7,Run!D1:D13,0,-2)", n(5.0)),
        // held XMATCH#5, XLOOKUP#22: values sorted by type, a text key
        ("=XMATCH(\"b\",Typ!A1:A6,0,2)", n(5.0)),
        ("=XLOOKUP(\"b\",Typ!A1:A6,Typ!B1:B6,,0,2)", s("t5")),
        // held XLOOKUP#16: unsorted 1, 9, 5, 2, 3, the first middle is the 5
        ("=XLOOKUP(5,Uns!A1:A5,Uns!B1:B5,,0,2)", s("p3")),
        // held XLOOKUP#19: 1, 2, blank, 4, 5, 6, the blank turns the search down
        ("=XLOOKUP(5,Gap!A1:A6,Gap!B1:B6,,0,2)", na()),
        // held-2 XLOOKUP#1 to #3: unsorted 3, 8, 1, 9, 5, 2, 7
        ("=XLOOKUP(5,Uns!D1:D7,Uns!E1:E7,,0,2)", na()),
        ("=XLOOKUP(8,Uns!D1:D7,Uns!E1:E7,,0,2)", s("q2")),
        ("=XLOOKUP(1,Uns!D1:D7,Uns!E1:E7,,0,2)", na()),
        // held-2 XLOOKUP#5, #6: a blank at the middle
        ("=XLOOKUP(6,Gap!D1:D7,Gap!E1:E7,,0,2)", na()),
        ("=XLOOKUP(2,Gap!D1:D7,Gap!E1:E7,,0,2)", s("h2")),
        // held-2 XLOOKUP#9: an error at the middle
        ("=XLOOKUP(6,Gap!G1:G7,Gap!H1:H7,,0,2)", na()),
        // held-2 XLOOKUP#11, #12: descending 9, 8, blank, 6, 5
        ("=XLOOKUP(6,Gap!M1:M5,Gap!N1:N5,,0,-2)", s("dd4")),
        ("=XLOOKUP(8,Gap!M1:M5,Gap!N1:N5,,0,-2)", na()),
        // held-2 XLOOKUP#13, #16: runs, the first ascending, the last descending
        ("=XLOOKUP(3,Tie!A1:A7,Tie!B1:B7,,0,2)", s("a2")),
        ("=XLOOKUP(3,Tie!D1:D7,Tie!E1:E7,,0,-2)", s("z6")),
        // held-2 XLOOKUP#19: a reference longer than its values
        ("=XLOOKUP(3,Len!A1:A10,Len!B1:B10,,0,2)", s("l3")),
        // held-2 XLOOKUP#22, #24, #25: whole columns, and 9 to 5 as a range
        ("=XLOOKUP(3,Col!A:A,Col!B:B,,0,2)", s("c3")),
        ("=XLOOKUP(7,Col!D:D,Col!E:E,,0,-2)", na()),
        ("=XLOOKUP(7,Col!D1:D5,Col!E1:E5,,0,-2)", s("w3")),
        // held XLOOKUP#14, #15, XMATCH#1: wildcards with 2 or -2
        (
            "=XLOOKUP(\"Abra\",Wc!A13:A20,Wc!B13:B20,,2,2)",
            err(ExcelErrorKind::Value),
        ),
        (
            "=XLOOKUP(\"Dan\",Wc!A20:A21,Wc!B20:B21,,2,-2)",
            err(ExcelErrorKind::Value),
        ),
        (
            "=XMATCH(\"Abra\",Wc!A13:A17,2,2)",
            err(ExcelErrorKind::Value),
        ),
        // held-2 XMATCH#5 (over labels ab1 to ab10 there; the result does
        // not depend on the data)
        (
            "=XMATCH(\"a*\",Len!B1:B10,2,-2)",
            err(ExcelErrorKind::Value),
        ),
        // Not recorded: the order of the checks. The wildcard #VALUE! comes
        // before if_not_found and applies to a blank lookup value; an error
        // lookup value and a length mismatch are checked first.
        (
            "=XLOOKUP(\"Abra\",Wc!A13:A17,Wc!B13:B17,\"none\",2,2)",
            err(ExcelErrorKind::Value),
        ),
        (
            "=XLOOKUP(,Wc!A13:A17,Wc!B13:B17,\"none\",2,-2)",
            err(ExcelErrorKind::Value),
        ),
        ("=XLOOKUP(NA(),Wc!A13:A17,Wc!B13:B17,\"none\",2,2)", na()),
        (
            "=XLOOKUP(\"Abra\",Wc!A13:A17,Wc!B13:B18,\"none\",2,2)",
            err(ExcelErrorKind::Value),
        ),
        // Not recorded: an empty lookup column beside a filled return column
        // finds nothing in any search mode.
        ("=XLOOKUP(5,Col!Z:Z,Col!B:B,\"none\",0,2)", s("none")),
        ("=XLOOKUP(5,Col!Z:Z,Col!B:B,\"none\",0,-2)", s("none")),
        ("=XLOOKUP(5,Col!Z:Z,Col!B:B,\"none\",0,1)", s("none")),
    ];
    recorded_book().check(cases);
    // The length mismatch, not the wildcard rule, gives that #VALUE!. A cell
    // keeps only the error kind, so the message is read from the interpreter.
    let formula = "=XLOOKUP(\"Abra\",{\"Abra\";\"Bra\"},{1;2;3},\"none\",2,2)";
    let got = TestWorkbook::new()
        .interpreter()
        .evaluate_ast(&parse(formula).unwrap())
        .map(|v| v.into_literal());
    match got {
        Ok(LiteralValue::Error(e)) | Err(e) => {
            assert_eq!(e.kind, ExcelErrorKind::Value, "{formula}");
            assert_eq!(
                e.message(),
                Some("XLOOKUP lookup_array and return_array differ in length"),
                "{formula}"
            );
        }
        got => panic!("{formula}: got {got:?}"),
    }
}

#[test]
fn exact_binary_searches_differ_from_scans_in_every_path() {
    // Each value is one the binary search gives and a forward or reverse
    // scan does not. The XMATCH rows are XLOOKUP's recorded cases (#N/A over
    // 3, 8, 1, 9, 5, 2, 7 and over the whole column 9 to 5), the others are
    // derived from the recorded cases.
    recorded_book().check(&[
        // XMATCH: the binary branch, ascending and descending.
        ("=XMATCH(5,{3,8,1,9,5,2,7},0,2)", na()),
        ("=XMATCH(7,Col!D:D,0,-2)", na()),
        // Lifted: an array of lookup values runs one search per value.
        ("=INDEX(XMATCH({8;5},Uns!D1:D7,0,2),1)", n(2.0)),
        ("=INDEX(XMATCH({8;5},Uns!D1:D7,0,2),2)", na()),
        (
            "=INDEX(XLOOKUP({8;5},Uns!D1:D7,Uns!E1:E7,\"none\",0,2),2)",
            s("none"),
        ),
        // Reference form: the matched cell of the return range.
        ("=ROW(XLOOKUP(3,Tie!D1:D7,Tie!E1:E7,,0,-2))", n(6.0)),
        (
            "=ROWS(XLOOKUP(5,Uns!D1:D7,Uns!E1:E7,Uns!E1:E2,0,2))",
            n(2.0),
        ),
    ]);
}

/// The ranges of the step 1 probes: G1:G3 = 1, 2, 3 and J1:J3 = 3, 2, 1,
/// then blanks; H1:H3 = 10, 20, 30; I1:I4 = a, blank, c, d; N1:N3 = a,
/// #DIV/0!, c; M1:M4 = 0, blank, `=""`, a; O1:O4 = 1, #N/A, blank, 3;
/// Q1:Q5 = 1, #N/A, #DIV/0!, #VALUE!, 3; X1:X3 = 1, blank, 3; P1:P2 =
/// 1+2^-52, 1; R1:R2 = 0.1+0.2, 0.3; row 50 holds only A50 = 5, row 51 x, y, z; column Z and L1
/// are empty. `Two` holds 1 to 5 in A and 9 to 5 in B.
fn probe_book() -> Book {
    let mut book = Book::new();
    let nums = |values: &[f64]| -> Vec<LiteralValue> { values.iter().map(|&v| n(v)).collect() };
    book.down("Sheet1", "G1", &nums(&[1.0, 2.0, 3.0]))
        .down("Sheet1", "H1", &nums(&[10.0, 20.0, 30.0]))
        .down("Sheet1", "J1", &nums(&[3.0, 2.0, 1.0]))
        .down("Sheet1", "I1", &[s("a"), BLANK, s("c"), s("d")])
        .down("Sheet1", "N1", &[s("a"), s("=1/0"), s("c")])
        .down("Sheet1", "M1", &[n(0.0), BLANK, s("=\"\""), s("a")])
        .down("Sheet1", "O1", &[n(1.0), s("=NA()"), BLANK, n(3.0)])
        .down(
            "Sheet1",
            "Q1",
            &[n(1.0), s("=NA()"), s("=1/0"), s("=\"a\"+1"), n(3.0)],
        )
        .down("Sheet1", "X1", &[n(1.0), BLANK, n(3.0)])
        .down("Sheet1", "P1", &[s("=1+2^-52"), n(1.0)])
        .down("Sheet1", "R1", &[s("=0.1+0.2"), n(0.3)])
        .across("Sheet1", "A50", &[n(5.0)])
        .across("Sheet1", "A51", &[s("x"), s("y"), s("z")])
        .down("Two", "A1", &nums(&[1.0, 2.0, 3.0, 4.0, 5.0]))
        .down("Two", "B1", &nums(&[9.0, 8.0, 7.0, 6.0, 5.0]));
    book
}

#[test]
fn step_1_probes_give_excels_values() {
    probe_book().check(&[
        // An equal cell met on the way wins, then passed.
        ("=XMATCH(5,{1,9,5,2,3},-1,2)", n(3.0)),
        ("=XMATCH(5,{1,9,5,2,3},1,2)", n(3.0)),
        ("=XMATCH(5,{3,2,5,9,1},-1,-2)", n(3.0)),
        ("=XMATCH(5,{3,2,5,9,1},1,-2)", n(3.0)),
        ("=XLOOKUP(2.5,{3;2;2;1},{30;21;22;10},,-1,-2)", n(21.0)),
        ("=XLOOKUP(2.5,{1;2;2;3},{10;21;22;30},,-1,2)", n(22.0)),
        // Bounded ranges with trailing blanks.
        ("=XLOOKUP(2.5,Sheet1!G1:G10,Sheet1!H1:H10,,-1)", n(20.0)),
        ("=XMATCH(2.5,Sheet1!G1:G10,1,2)", n(3.0)),
        ("=XMATCH(5,Sheet1!G1:G10,1,2)", n(4.0)),
        ("=XMATCH(2.5,Sheet1!J1:J10,-1,-2)", na()),
        ("=XMATCH(2.5,Sheet1!J1:J10,1,-2)", n(10.0)),
        // A whole row with one used cell, an empty whole column.
        ("=COLUMNS(XLOOKUP(5,Sheet1!50:50,Sheet1!51:51))", n(1.0)),
        ("=XLOOKUP(5,Sheet1!50:50,Sheet1!51:51)", s("x")),
        ("=COLUMNS(XLOOKUP(5,Sheet1!50:50,Sheet1!51:51,,-1))", n(1.0)),
        ("=XMATCH(10,Sheet1!50:50,1,2)", n(2.0)),
        ("=XMATCH(5,Sheet1!Z:Z,1,2)", n(1.0)),
        // Error cells.
        ("=XMATCH(\"b\",{\"a\",#DIV/0!,\"c\"},-1)", n(1.0)),
        (
            "=XLOOKUP(\"b\",Sheet1!N1:N3,{\"x\";\"err\";\"z\"},\"none\",1,2)",
            s("err"),
        ),
        ("=XMATCH(0,Sheet1!I1:I4,-1)", na()),
        // Number and boolean lookup values rank across types.
        ("=XMATCH(5,{\"1\",\"10\"},1)", n(1.0)),
        ("=XMATCH(5,{1,\"3\",10},-1)", n(1.0)),
        ("=XMATCH(\"20\",{20},1)", na()),
        ("=XMATCH(TRUE,{0,1},1)", na()),
        ("=XMATCH(FALSE,{\"z\",TRUE},-1)", n(1.0)),
        // Several error kinds in one search.
        ("=XMATCH(2.5,Sheet1!Q1:Q5,1)", n(5.0)),
        ("=XMATCH(2.5,Sheet1!Q1:Q5,-1)", n(1.0)),
        ("=XMATCH(2.5,Sheet1!Q1:Q5,1,2)", n(2.0)),
        (
            "=XLOOKUP(2.5,Sheet1!Q1:Q5,{\"a\";\"b\";\"c\";\"d\";\"e\"},\"none\",1,2)",
            s("b"),
        ),
        ("=XMATCH(2.5,{3,#DIV/0!,1},-1,-2)", n(3.0)),
        ("=XMATCH(2.5,{3,#DIV/0!,1},1,-2)", n(2.0)),
        ("=XMATCH(2.5,{1,#NUM!,#REF!,#NAME?,3},1,2)", n(2.0)),
        // A binary search on unsorted data can still find no match.
        ("=XMATCH(\"zzz\",{1,3,2},1,2)", na()),
        // Two numbers one ULP apart stay distinct.
        ("=XMATCH(1,Sheet1!P1:P2,1)", n(2.0)),
        ("=XMATCH(1,Sheet1!P1:P2,-1)", n(2.0)),
        ("=XMATCH(0.3,Sheet1!R1:R2,1)", n(2.0)),
        // Recorded results re-run on this build.
        ("=XMATCH(10,{1,2,3,\"a\",\"b\",TRUE},1)", n(4.0)),
        ("=XMATCH(\"zz\",{1,2,3,\"a\",\"b\",TRUE},1)", n(6.0)),
        (
            "=XMATCH(\"Ban?\",{\"Apple\",\"Grape\",\"Pear\",\"Banana\",\"Cherry\"},1)",
            n(4.0),
        ),
        ("=XMATCH(3,{1,2,2,4,7},-1)", n(2.0)),
        ("=XMATCH(4,{7,5,3,3,3,3,1},-1,-2)", n(3.0)),
        ("=XMATCH(3,{1,3,3,3,3,5,7},1,2)", n(2.0)),
        ("=XMATCH(\"Bz\",{\"Ana\";\"Bo\";\"Cy\"},-1)", n(2.0)),
    ]);
}

#[test]
fn blank_and_error_cells_rank_above_every_value_in_linear_scans() {
    probe_book().check(&[
        // Over 1, #N/A, blank, 3: the 3 is closer than the error and the blank.
        ("=XMATCH(2,Sheet1!O1:O4,1)", n(4.0)),
        ("=XMATCH(2,Sheet1!O1:O4,-1)", n(1.0)),
        // Nothing above 5 but an error and a blank: the error ranks lower.
        ("=XMATCH(5,{1,#N/A,3},1)", n(2.0)),
        ("=XMATCH(5,{1,#N/A,3},1,-1)", n(2.0)),
        ("=XMATCH(5,Sheet1!O1:O4,1)", n(2.0)),
        (
            "=XLOOKUP(5,{1;#N/A;3},{\"a\";\"b\";\"c\"},\"none\",1)",
            s("b"),
        ),
        ("=XMATCH(5,Sheet1!X1:X3,1)", n(2.0)),
        ("=XMATCH(5,Sheet1!X1:X3,1,-1)", n(2.0)),
        ("=XMATCH(\"z\",{\"a\",#DIV/0!},1)", n(2.0)),
        ("=XMATCH(TRUE,{FALSE,#N/A},1)", n(2.0)),
        ("=XMATCH(-5,{#N/A,1},-1)", na()),
        ("=XMATCH(\"a\",{#N/A,\"b\"},-1)", na()),
        // Error kinds rank by ERROR.TYPE code.
        ("=XMATCH(5,{#N/A,#DIV/0!},1)", n(2.0)),
        ("=XMATCH(5,{#DIV/0!,#N/A},1,-1)", n(1.0)),
        ("=XMATCH(5,{#VALUE!,#NULL!},1)", n(2.0)),
        ("=XMATCH(5,{#NAME?,#REF!},1)", n(2.0)),
        ("=XMATCH(5,{#NUM!,#N/A},1)", n(1.0)),
        // The blank tail of a bounded range or a whole column.
        ("=XMATCH(10,Two!A1:A10,1)", n(6.0)),
        ("=XMATCH(10,Two!A:A,1)", n(6.0)),
        ("=XMATCH(10,Two!A1:A10,1,-1)", n(10.0)),
        ("=XMATCH(10,Two!A1:A10,-1,-1)", n(5.0)),
        ("=XMATCH(5,Sheet1!Z:Z,1)", n(1.0)),
        // Whole columns in binary modes.
        ("=XMATCH(10,Two!A:A,1,2)", n(6.0)),
        ("=XMATCH(7.1,Two!B:B,1,-2)", n(1_048_576.0)),
        ("=XMATCH(7.1,Two!B:B,-1,-2)", na()),
    ]);
}

#[test]
fn blank_and_omitted_lookup_values_find_a_blank_cell() {
    // M1:M4 = 0, blank, ="", a; L1 is blank.
    let r = "{\"r0\";\"rblank\";\"rempty\";\"ra\"}";
    probe_book().check(&[
        ("=XMATCH(,Sheet1!M1:M4,1)", n(2.0)),
        ("=XMATCH(,Sheet1!M1:M4,-1)", n(2.0)),
        ("=XMATCH(Sheet1!L1,Sheet1!M1:M4,1)", n(2.0)),
        ("=XMATCH(Sheet1!L1,Sheet1!M1:M4,-1)", n(2.0)),
        ("=XMATCH(\"\",Sheet1!M1:M4,1)", n(3.0)),
        ("=XMATCH(\"\",Sheet1!M1:M4,-1)", n(3.0)),
        ("=XMATCH(0,Sheet1!M1:M4,1)", n(1.0)),
        ("=XMATCH(0,Sheet1!M1:M4,-1)", n(1.0)),
        (&format!("=XLOOKUP(,Sheet1!M1:M4,{r},,1)"), s("rblank")),
        (
            &format!("=XLOOKUP(Sheet1!L1,Sheet1!M1:M4,{r},,-1)"),
            s("rblank"),
        ),
        (&format!("=XLOOKUP(\"\",Sheet1!M1:M4,{r},,1)"), s("rempty")),
        (&format!("=XLOOKUP(0,Sheet1!M1:M4,{r},,-1)"), s("r0")),
        // With no blank cell, a blank lookup value ranks above every value.
        ("=XMATCH(Sheet1!L1,{-1,1},1)", na()),
        ("=XMATCH(Sheet1!L1,{-1,1},-1)", n(2.0)),
        ("=XMATCH(Sheet1!L1,{1,\"a\"},-1)", n(2.0)),
        ("=XMATCH(Sheet1!L1,{\"a\",TRUE},-1)", n(2.0)),
        ("=XMATCH(,{1,\"a\"},-1)", n(2.0)),
        ("=XMATCH(Sheet1!L1,{1,0,-1},-1)", n(1.0)),
        ("=XMATCH(Sheet1!L1,{1,#N/A,3},-1)", n(2.0)),
        ("=XMATCH(Sheet1!L1,{1,#N/A,3},1)", na()),
        ("=XMATCH(Sheet1!L1,{1,#N/A,3},-1,2)", n(3.0)),
        ("=XMATCH(Sheet1!L1,{#DIV/0!,#N/A},-1,2)", n(2.0)),
        ("=XMATCH(Sheet1!L1,Sheet1!O1:O4,-1)", n(3.0)),
        ("=XMATCH(Sheet1!L1,Sheet1!O1:O4,1,2)", n(3.0)),
        ("=XMATCH(Sheet1!L1,Sheet1!X1:X3,1,2)", n(2.0)),
        ("=XMATCH(Sheet1!L1,Two!A:A,1,2)", n(6.0)),
        ("=XMATCH(Sheet1!L1,Two!A1:A10,-1)", n(6.0)),
        // Exact mode: an omitted lookup value is blank too.
        ("=XMATCH(,Sheet1!M1:M4,0)", n(2.0)),
        ("=XMATCH(,{0,1},0)", na()),
        ("=XLOOKUP(,{0;1},{\"z\";\"o\"},\"none\")", s("none")),
        ("=XMATCH(,Sheet1!O1:O4,0,-1)", n(3.0)),
    ]);
}

#[test]
fn blank_lookup_values_find_the_blank_cells_past_the_data_in_exact_and_wildcard_modes() {
    // Tail: A1 = 1, B2 = two, D1 blank, column Z empty. Row: the same in
    // rows 1 and 2, D5 blank. The views stop at the data; the blank cells
    // after it, up to the whole column or row, are found as Excel finds them,
    // and "no" (if_not_found) shows a search that missed them.
    let mut book = Book::new();
    book.down("Tail", "A1", &[n(1.0)])
        .down("Tail", "B2", &[s("two")])
        .across("Row", "A1", &[n(1.0)])
        .across("Row", "B2", &[s("two")]);
    book.check(&[
        ("=XMATCH(,Tail!A:A,0)", n(2.0)),
        ("=XMATCH(,Tail!A:A,0,-1)", n(1_048_576.0)),
        ("=XLOOKUP(,Tail!A:A,Tail!B:B,\"no\",0)", s("two")),
        ("=XLOOKUP(,Tail!A:A,Tail!B:B,\"no\",0,-1)", BLANK),
        ("=XMATCH(,Tail!A:A)", n(2.0)),
        ("=XMATCH(Tail!D1,Tail!A:A,0)", n(2.0)),
        ("=XMATCH(Tail!D1,Tail!A:A,0,-1)", n(1_048_576.0)),
        ("=XLOOKUP(Tail!D1,Tail!A:A,Tail!B:B,\"no\")", s("two")),
        ("=XMATCH(,Tail!A:A,2)", n(2.0)),
        ("=XMATCH(,Tail!A:A,2,-1)", n(1_048_576.0)),
        ("=XLOOKUP(,Tail!A:A,Tail!B:B,\"no\",2)", s("two")),
        ("=XMATCH(Tail!D1,Tail!A:A,2)", n(2.0)),
        ("=XLOOKUP(Tail!D1,Tail!A:A,Tail!B:B,\"no\",2,-1)", BLANK),
        ("=XMATCH(,Tail!A1:A10,0)", n(2.0)),
        ("=XMATCH(,Tail!A1:A10,0,-1)", n(10.0)),
        ("=XMATCH(,Tail!Z:Z,0)", n(1.0)),
        ("=XMATCH(,Tail!Z:Z,0,-1)", n(1_048_576.0)),
        ("=XLOOKUP(,Tail!Z:Z,Tail!A:A,\"no\")", n(1.0)),
        ("=XMATCH(,Row!1:1,0)", n(2.0)),
        ("=XMATCH(,Row!1:1,0,-1)", n(16_384.0)),
        ("=XLOOKUP(,Row!1:1,Row!2:2,\"no\",0)", s("two")),
        ("=XLOOKUP(Row!D5,Row!1:1,Row!2:2,\"no\")", s("two")),
        ("=XMATCH(,Row!1:1,2)", n(2.0)),
        ("=XMATCH(,Row!1:1,2,-1)", n(16_384.0)),
        ("=XLOOKUP(,Row!1:1,Row!2:2,\"no\",2)", s("two")),
    ]);
}

#[test]
fn horizontal_ranges_search_across() {
    let mut book = Book::new();
    book.across("Sheet1", "B1", &[s("aa"), s("ab"), s("ac")])
        .across("Sheet1", "B2", &[n(1.0), n(2.0), n(3.0)])
        .across(
            "Sheet1",
            "B4",
            &[n(1.0), n(2.0), n(3.0), BLANK, n(5.0), n(6.0), n(7.0)],
        );
    book.check(&[
        ("=XMATCH(\"a-b\",Sheet1!B1:D1,-1)", n(2.0)),
        ("=XMATCH(\"a-b\",Sheet1!B1:D1,1,-1)", n(3.0)),
        ("=XLOOKUP(\"a-b\",Sheet1!B1:D1,Sheet1!B2:D2,,1)", n(3.0)),
        ("=XLOOKUP(\"a-b\",Sheet1!B1:D1,Sheet1!B2:D2,,-1,2)", n(2.0)),
        ("=XMATCH(6,Sheet1!B4:H4,1,2)", n(4.0)),
        (
            "=XMATCH(\"b\",{\"c\";\"b\";\"b\";\"b\";\"a\"},1,-2)",
            n(4.0),
        ),
    ]);
}

#[test]
fn arrow_storage_with_an_overlay_cell_searches_both_ways() {
    // Base text k00 .. k39 in chunks of 16; row 30 (k29) edited to "k28z".
    let mut engine = Engine::new(TestWorkbook::new(), arrow_eval_config());
    let mut ingest = engine.begin_bulk_ingest_arrow();
    ingest.add_sheet("Sheet1", 1, 16);
    for i in 0..40 {
        ingest
            .append_row("Sheet1", &[s(&format!("k{i:02}"))])
            .unwrap();
    }
    ingest.finish().unwrap();
    engine.set_cell_value("Sheet1", 30, 1, s("k28z")).unwrap();
    let mut book = Book::with(engine);
    let mut cases = Vec::new();
    for search in [1, -1, 2] {
        cases.push((
            format!("=XMATCH(\"k28y\",Sheet1!A1:A40,1,{search})"),
            n(30.0),
        ));
        cases.push((
            format!("=XMATCH(\"k28y\",Sheet1!A1:A40,-1,{search})"),
            n(29.0),
        ));
        cases.push((
            format!("=XMATCH(\"k05a\",Sheet1!A1:A40,1,{search})"),
            n(7.0),
        ));
        cases.push((
            format!("=XMATCH(\"k05a\",Sheet1!A1:A40,-1,{search})"),
            n(6.0),
        ));
        cases.push((format!("=XMATCH(\"k28z\",Sheet1!A:A,-1,{search})"), n(30.0)));
    }
    // Descending copy of the same order, binary from the end.
    cases.push((
        "=XMATCH(\"k28y\",SORT(Sheet1!A1:A40,,-1),1,-2)".into(),
        n(11.0),
    ));
    cases.push((
        "=XMATCH(\"k28y\",SORT(Sheet1!A1:A40,,-1),-1,-2)".into(),
        n(12.0),
    ));
    let cases: Vec<(&str, LiteralValue)> =
        cases.iter().map(|(f, v)| (f.as_str(), v.clone())).collect();
    book.check(&cases);
}

#[test]
fn spilled_lifted_and_filled_down_lookups() {
    let mut book = issue_book();
    // Out!G1# spills aa, ab, ac from unsorted literals.
    book.down("Out", "G1", &[s("=SORT({\"ac\";\"aa\";\"ab\"})")]);
    // A1:A4 hold lookup values; B1:B4 fill one template down.
    book.down("Sheet1", "A1", &[s("a-b"), s("ab"), s("a"), s("zz")])
        .down(
            "Sheet1",
            "B1",
            &[
                s("=XMATCH(A1,$E$1:$E$3,-1)"),
                s("=XMATCH(A2,$E$1:$E$3,-1)"),
                s("=XMATCH(A3,$E$1:$E$3,-1)"),
                s("=XMATCH(A4,$E$1:$E$3,-1)"),
            ],
        );
    book.check(&[
        ("=XMATCH(\"a-b\",G1#,-1)", n(2.0)),
        ("=XLOOKUP(\"a-b\",G1#,G1#,,1)", s("ac")),
        ("=XMATCH(\"a-b\",G1#,1,2)", n(3.0)),
        (
            "=INDEX(XMATCH({\"a-b\";\"ab\";\"b\"},Sheet1!E1:E3,-1),3)",
            n(3.0),
        ),
        (
            "=SUM(XMATCH({\"a-b\";\"ab\";\"b\"},Sheet1!E1:E3,-1))",
            n(7.0),
        ),
        (
            "=INDEX(XLOOKUP({\"a-b\";\"zz\"},Sheet1!E1:E3,Sheet1!E1:E3,\"none\",1),2)",
            s("none"),
        ),
        (
            "=INDEX(XLOOKUP({\"a-b\";\"zz\"},Sheet1!E1:E3,Sheet1!E1:E3,\"none\",1),1)",
            s("ac"),
        ),
    ]);
    let want = [n(2.0), n(2.0), na(), n(3.0)];
    for (i, want) in want.iter().enumerate() {
        let got = book.get("Sheet1", &format!("B{}", i + 1));
        assert!(
            same(got.as_ref(), want),
            "B{}: want {want:?}, got {got:?}",
            i + 1
        );
    }
}

#[test]
fn xlookup_returns_the_row_or_column_of_a_duplicate_blank_or_error_winner() {
    let mut book = Book::new();
    // K1:K4 = 1, 2, 2, 3 with labels in L:M; K6:K8 = 1, blank, 3 and
    // K10:K12 = 1, #N/A, 3 with labels in L:M.
    book.down("Sheet1", "K1", &[n(1.0), n(2.0), n(2.0), n(3.0)])
        .down("Sheet1", "L1", &[s("l1"), s("l2"), s("l3"), s("l4")])
        .down("Sheet1", "M1", &[s("m1"), s("m2"), s("m3"), s("m4")])
        .down("Sheet1", "K6", &[n(1.0), BLANK, n(3.0)])
        .down("Sheet1", "L6", &[s("l6"), s("l7"), s("l8")])
        .down("Sheet1", "M6", &[s("m6"), s("m7"), s("m8")])
        .down("Sheet1", "K10", &[n(1.0), s("=NA()"), n(3.0)])
        .down("Sheet1", "L10", &[s("l10"), s("l11"), s("l12")])
        .down("Sheet1", "M10", &[s("m10"), s("m11"), s("m12")])
        // Across: 1, #N/A, 3 in row 20 with two label rows below.
        .across("Sheet1", "K20", &[n(1.0), s("=NA()"), n(3.0)])
        .across("Sheet1", "K21", &[s("c1"), s("c2"), s("c3")])
        .across("Sheet1", "K22", &[s("d1"), s("d2"), s("d3")]);
    let rows: &[(&str, [&str; 2])] = &[
        // A duplicate: the first met in the search direction.
        (
            "=XLOOKUP(2.5,Sheet1!K1:K4,Sheet1!L1:M4,\"none\",-1)",
            ["l2", "m2"],
        ),
        (
            "=XLOOKUP(2.5,Sheet1!K1:K4,Sheet1!L1:M4,\"none\",-1,-1)",
            ["l3", "m3"],
        ),
        (
            "=XLOOKUP(2.5,Sheet1!K1:K4,Sheet1!L1:M4,\"none\",-1,2)",
            ["l3", "m3"],
        ),
        // A blank cell and an error cell as next larger values.
        (
            "=XLOOKUP(5,Sheet1!K6:K8,Sheet1!L6:M8,\"none\",1)",
            ["l7", "m7"],
        ),
        (
            "=XLOOKUP(5,Sheet1!K10:K12,Sheet1!L10:M12,\"none\",1)",
            ["l11", "m11"],
        ),
    ];
    // Each formula spills a row from its own row of Out.
    for (i, (formula, _)) in rows.iter().enumerate() {
        book.engine
            .set_cell_formula("Out", 2 * i as u32 + 1, 1, parse(formula).unwrap())
            .unwrap();
    }
    // A whole column from a horizontal lookup, and the fallback.
    book.engine
        .set_cell_formula(
            "Out",
            1,
            5,
            parse("=XLOOKUP(5,Sheet1!K20:M20,Sheet1!K21:M22,\"none\",1)").unwrap(),
        )
        .unwrap();
    book.engine
        .set_cell_formula(
            "Out",
            5,
            5,
            parse("=XLOOKUP(0.5,Sheet1!K1:K4,Sheet1!L1:M4,\"none\",-1)").unwrap(),
        )
        .unwrap();
    book.engine.evaluate_all().unwrap();
    for (i, (formula, want)) in rows.iter().enumerate() {
        let row = 2 * i as u32 + 1;
        for (c, want) in want.iter().enumerate() {
            assert_eq!(
                book.engine.get_cell_value("Out", row, c as u32 + 1),
                Some(s(want)),
                "{formula} column {c}"
            );
        }
    }
    assert_eq!(book.get("Out", "E1"), Some(s("c2")));
    assert_eq!(book.get("Out", "E2"), Some(s("d2")));
    assert_eq!(book.get("Out", "E5"), Some(s("none")));
}
