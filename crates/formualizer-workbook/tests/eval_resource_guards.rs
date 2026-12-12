#![cfg(feature = "xlsx-recalc")]
//! A small workbook or a single formula must not be able to take the process
//! down or hold an evaluation thread for hours. Each group here pins one way
//! that used to be possible:
//!
//! * text that doubles until allocation fails (`=A1&A1` down a column,
//!   `SUBSTITUTE` of every character);
//! * an array within the cell budget whose elements are each 32,767
//!   characters;
//! * defined names (or LAMBDA calls) nested inside deep formulas until the
//!   stack overflows;
//! * `SEARCH` with wildcards re-matching the whole pattern at every position;
//! * a caller-relative defined name whose reference lands past the last row
//!   or column.
//!
//! The failures were aborts and hangs, so every evaluation runs on a worker
//! thread with a deadline: a regression is a test failure, not a stuck or
//! killed test binary. The stack tests run in a child process for the same
//! reason.

use std::io::{Cursor, Read, Write};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use formualizer_common::ExcelErrorKind;
use formualizer_workbook::{
    LiteralValue, LoadStrategy, NativeXlsxAdapter, SpreadsheetReader, Workbook, WorkbookConfig,
    recalculate_xlsx_bytes,
};

/// Excel's limit on the characters in one cell.
const CELL_TEXT_LIMIT: usize = 32_767;

/// Runs `work` on its own thread; panics if it is still running after 60 s.
fn within_deadline<T: Send + 'static>(what: &str, work: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(work());
    });
    match rx.recv_timeout(Duration::from_secs(60)) {
        Ok(value) => value,
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("{what}: still running after 60 s"),
        Err(mpsc::RecvTimeoutError::Disconnected) => panic!("{what}: evaluation panicked"),
    }
}

/// The value of `formula` in an otherwise empty workbook.
fn eval_with(config: WorkbookConfig, formula: &str) -> LiteralValue {
    let text = formula.to_string();
    within_deadline(formula, move || {
        let mut wb = Workbook::new_with_config(config);
        wb.add_sheet("Sheet1").unwrap();
        wb.set_formula("Sheet1", 1, 1, &text).unwrap();
        wb.evaluate_all().unwrap();
        wb.get_value("Sheet1", 1, 1).unwrap_or(LiteralValue::Empty)
    })
}

fn eval(formula: &str) -> LiteralValue {
    eval_with(WorkbookConfig::ephemeral(), formula)
}

#[track_caller]
fn assert_error(value: &LiteralValue, kind: ExcelErrorKind, what: &str) {
    match value {
        LiteralValue::Error(e) => assert_eq!(e.kind, kind, "{what}: {e:?}"),
        other => panic!("{what}: expected {kind:?}, got {}", describe(other)),
    }
}

#[track_caller]
fn assert_number(value: &LiteralValue, expected: f64, what: &str) {
    match value {
        LiteralValue::Number(n) => assert_eq!(*n, expected, "{what}"),
        LiteralValue::Int(n) => assert_eq!(*n as f64, expected, "{what}"),
        other => panic!("{what}: expected {expected}, got {}", describe(other)),
    }
}

/// A value without the megabytes of text a failing assertion would print.
fn describe(value: &LiteralValue) -> String {
    match value {
        LiteralValue::Text(t) => format!("Text({} chars)", t.chars().count()),
        LiteralValue::Array(rows) => {
            format!("Array({}x{})", rows.len(), rows.first().map_or(0, Vec::len))
        }
        other => format!("{other:?}"),
    }
}

/* ───────────────── text is limited to 32,767 characters ───────────────── */

#[test]
fn concat_operator_stops_at_the_cell_text_limit() {
    // 16 characters doubled per row: A11 is 16,384, A12 would be 32,768.
    let values = within_deadline("=A1&A1 chain", || {
        let mut wb = Workbook::new_with_config(WorkbookConfig::ephemeral());
        wb.add_sheet("Sheet1").unwrap();
        wb.set_value(
            "Sheet1",
            1,
            1,
            LiteralValue::Text("0123456789abcdef".into()),
        )
        .unwrap();
        for row in 2..=34 {
            let previous = row - 1;
            wb.set_formula("Sheet1", row, 1, &format!("=A{previous}&A{previous}"))
                .unwrap();
        }
        wb.evaluate_all().unwrap();
        [11, 12, 34].map(|row| wb.get_value("Sheet1", row, 1).unwrap())
    });
    match &values[0] {
        LiteralValue::Text(t) => assert_eq!(t.len(), 16_384),
        other => panic!("A11: {}", describe(other)),
    }
    assert_error(&values[1], ExcelErrorKind::Value, "A12");
    assert_error(&values[2], ExcelErrorKind::Value, "A34");

    assert_error(
        &eval(r#"=LEN(REDUCE("x",SEQUENCE(34),LAMBDA(a,b,a&a)))"#),
        ExcelErrorKind::Value,
        "REDUCE doubling",
    );
    assert_error(
        &eval(r#"=LEN(REPT("x",32767)&REPT("x",32767))"#),
        ExcelErrorKind::Value,
        "two full cells",
    );
    assert_error(
        &eval(r#"=REPT("x",32767)&"x""#),
        ExcelErrorKind::Value,
        "one character over",
    );
}

#[test]
fn text_at_the_limit_is_kept() {
    let limit = CELL_TEXT_LIMIT as f64;
    for formula in [
        r#"=LEN(REPT("x",32767)&"")"#,
        r#"=LEN(REPT("x",32766)&"y")"#,
        // The limit is in characters: 32,767 two-byte characters are 65,534 bytes.
        r#"=LEN(REPT("é",32766)&"é")"#,
        r#"=LEN(SUBSTITUTE(REPT("é",32767),"é","ü"))"#,
        r#"=LEN(CONCATENATE(REPT("a",32766),"b"))"#,
        r#"=LEN(REPLACE(REPT("a",32767),1,1,"b"))"#,
        r#"=LEN(REPLACE(REPT("é",32767),5,2,"üü"))"#,
        // 16,383 two-character replacements, plus one untouched character.
        r#"=LEN(SUBSTITUTE(REPT("a",16383)&"z","a","bb"))"#,
        r#"=LEN(SUBSTITUTE(REPT("a",32766),"a","bb",5))"#,
        // Strict VALUETOTEXT adds two quotes.
        r#"=LEN(VALUETOTEXT(REPT("a",32765),1))"#,
    ] {
        assert_number(&eval(formula), limit, formula);
    }
}

#[test]
fn text_functions_refuse_results_past_the_limit() {
    for formula in [
        // 32,767 matches, each replaced by 32,767 characters: a gigabyte.
        r#"=SUBSTITUTE(REPT("a",32767),"a",REPT("b",32767))"#,
        r#"=LEN(SUBSTITUTE(REPT("a",16384),"a","bb"))"#,
        r#"=LEN(SUBSTITUTE(REPT("a",32767),"a","bb",5))"#,
        r#"=LEN(SUBSTITUTE(REPT("é",32767),"é","üü",32767))"#,
        r#"=LEN(REPLACE(REPT("a",32767),1,0,"b"))"#,
        r#"=LEN(REPLACE(REPT("é",32767),1,1,"üü"))"#,
        r#"=LEN(REPLACEB(REPT("a",32767),1,0,"b"))"#,
        r#"=CONCATENATE(REPT("a",32767),"b")"#,
        r#"=CONCATENATE(REPT("a",20000),REPT("b",20000))"#,
        r#"=LEN(ARRAYTOTEXT(SEQUENCE(1000,100)))"#,
        r#"=LEN(ARRAYTOTEXT(SEQUENCE(1000,100),1))"#,
        r#"=LEN(VALUETOTEXT(REPT("a",32766),1))"#,
    ] {
        assert_error(&eval(formula), ExcelErrorKind::Value, formula);
    }
}

/// The limit counts UTF-16 code units (as `LENB` does, whereas `LEN` counts
/// Unicode code points): "😀" (U+1F600) is one scalar value, two units and four
/// bytes.
#[test]
fn the_text_limit_counts_utf16_units() {
    assert_number(&eval(r#"=LEN("😀")"#), 1.0, "LEN of one emoji");
    assert_number(&eval(r#"=LENB("😀")"#), 2.0, "LENB of one emoji");
    for formula in [
        r#"=LEN(REPT("😀",16384))"#,
        r#"=LEN(REPT("😀",32767))"#,
        r#"=LEN(REPT("😀",16383)&"ab")"#,
        r#"=LEN(REPT("😀",20000)&REPT("😀",12767))"#,
        r#"=LEN(CONCATENATE(REPT("😀",20000),REPT("😀",12767)))"#,
        r#"=LEN(CONCAT(REPT("😀",20000),REPT("😀",12767)))"#,
        r#"=LEN(TEXTJOIN("",TRUE,REPT("😀",20000),REPT("😀",12767)))"#,
        r#"=LEN(SUBSTITUTE(REPT("a",32767),"a","😀"))"#,
        r#"=LEN(SUBSTITUTE(REPT("a",32767),"a","😀",1))"#,
        r#"=LEN(REPLACE(REPT("a",32767),1,1,"😀"))"#,
        r#"=LEN(REPLACE(REPT("😀",16383)&"a",1,0,"b"))"#,
        r#"=LENB(REPLACEB(REPT("😀",16383)&"a",1,0,"b"))"#,
        r#"=LENB(REPLACEB(REPT("😀",16383)&"a",2,1,"bc"))"#,
        r#"=LEN(ARRAYTOTEXT(REPT("😀",32767)))"#,
        r#"=LEN(VALUETOTEXT(REPT("😀",16384)))"#,
    ] {
        assert_error(&eval(formula), ExcelErrorKind::Value, formula);
    }
    for formula in [
        r#"=LENB(REPT("😀",16383)&"a")"#,
        r#"=LENB(REPT("😀",16383)&"a"&"")"#,
        r#"=LENB(CONCATENATE(REPT("😀",16383),"a"))"#,
        r#"=LENB(CONCAT(REPT("😀",16383),"a"))"#,
        r#"=LENB(TEXTJOIN("",TRUE,REPT("😀",16383),"a"))"#,
        r#"=LENB(SUBSTITUTE(REPT("a",16383)&"z","a","😀"))"#,
        r#"=LENB(REPLACE(REPT("😀",16383)&"a",1,1,"😀"))"#,
        r#"=LENB(REPLACE(REPT("a",32766),1,1,"😀"))"#,
        r#"=LENB(REPLACEB(REPT("😀",16383),1,0,"a"))"#,
        r#"=LENB(REPLACEB(REPT("😀",16383)&"a",1,2,"😀"))"#,
        r#"=LENB(ARRAYTOTEXT(REPT("😀",16383)&"a"))"#,
    ] {
        assert_number(&eval(formula), CELL_TEXT_LIMIT as f64, formula);
    }
}

#[test]
fn text_functions_are_unchanged_below_the_limit() {
    for (formula, expected) in [
        (r#"=SUBSTITUTE("a-b-a","a","x")"#, "x-b-x"),
        (
            r#"=SUBSTITUTE("2024-01-2024","2024","FY24",2)"#,
            "2024-01-FY24",
        ),
        (r#"=SUBSTITUTE("aaa","aa","b")"#, "ba"),
        (r#"=SUBSTITUTE("aaaa","aa","b",2)"#, "aab"),
        (r#"=SUBSTITUTE("abc","x","y",1)"#, "abc"),
        (r#"=SUBSTITUTE("abc","","y")"#, "abc"),
        (r#"=SUBSTITUTE("éé","é","")"#, ""),
        (r#"=REPLACE("abcdef",3,2,"ZZ")"#, "abZZef"),
        (r#"=REPLACE("report",1,0,"Q1-")"#, "Q1-report"),
        (r#"=CONCATENATE("a",1,TRUE)"#, "a1TRUE"),
        (r#"=ARRAYTOTEXT(SEQUENCE(2,2))"#, "1, 2, 3, 4"),
        (r#"=ARRAYTOTEXT(SEQUENCE(2,2),1)"#, "{1,2;3,4}"),
        (
            r#"=ARRAYTOTEXT({"a","b";1,TRUE},1)"#,
            "{\"a\",\"b\";1,TRUE}",
        ),
        (r#"=VALUETOTEXT("a",1)"#, "\"a\""),
        (r#"="a"&1&TRUE"#, "a1TRUE"),
    ] {
        assert_eq!(
            eval(formula),
            LiteralValue::Text(expected.into()),
            "{formula}"
        );
    }
}

/* ───────────── arrays are limited in text bytes, not only cells ─────────── */

fn with_text_budget(bytes: u64) -> WorkbookConfig {
    let mut config = WorkbookConfig::ephemeral();
    config
        .eval
        .evaluation_budgets
        .scratch
        .materialized_array_text_bytes = Some(bytes);
    config
}

#[test]
fn a_text_repeated_across_an_array_is_refused_before_it_is_built() {
    // A million cells of 32,767 characters: refused from the operand sizes,
    // under the default 256 MiB budget.
    for formula in [
        r#"=REPT("x",32767)&SEQUENCE(1000,1000)"#,
        r#"=SEQUENCE(1000,1000)&REPT("x",32767)"#,
        r#"=SUM(LEN(REPT("x",32767)&SEQUENCE(1000,1000)))"#,
        r#"=TEXTJOIN("",TRUE,SEQUENCE(1000,1000)&REPT("x",1000))"#,
        r#"=ROWS(EXPAND(SEQUENCE(2,2),4096,4096,REPT("x",32767)))"#,
    ] {
        let started = Instant::now();
        assert_error(&eval(formula), ExcelErrorKind::Num, formula);
        // Unoptimized builds spend most of this generating SEQUENCE.
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "{formula}: took {:?}",
            started.elapsed()
        );
    }
}

#[test]
fn arrays_built_element_by_element_stop_at_the_text_budget() {
    // 8 MiB keeps the test light; each formula would build 32 GiB or more.
    let budget = 8 << 20;
    for formula in [
        r#"=ROWS(MAKEARRAY(4096,4096,LAMBDA(r,c,REPT("x",32767))))"#,
        r#"=ROWS(MAP(SEQUENCE(1000,1000),LAMBDA(v,REPT("x",32767))))"#,
        r#"=SUM(LEN(IF(SEQUENCE(1000,1000)>0,REPT("x",32767))))"#,
        r#"=SUM(LEN(IFERROR(SEQUENCE(1000,1000)/0,REPT("x",32767))))"#,
        r#"=SUM(LEN(REPT("x",SEQUENCE(1000,1000)*0+32767)))"#,
        r#"=SUM(LEN(LEFT(REPT("x",32767),SEQUENCE(1000,1000)*0+32767)))"#,
    ] {
        assert_error(
            &eval_with(with_text_budget(budget), formula),
            ExcelErrorKind::Num,
            formula,
        );
    }
    // A column of long text joined to a row: no single value is repeated, so
    // the product is refused as it is built. The 32 MiB column itself fits.
    let formula = r#"=SUM(LEN((REPT("x",32000)&SEQUENCE(1000))&TRANSPOSE(SEQUENCE(1000))))"#;
    assert_error(
        &eval_with(with_text_budget(48 << 20), formula),
        ExcelErrorKind::Num,
        formula,
    );
}

#[test]
fn arrays_of_text_within_the_budget_are_unchanged() {
    // 1,000 cells of 32,000 characters and their row number: 32 MiB.
    assert_number(
        &eval(r#"=SUM(LEN(REPT("x",32000)&SEQUENCE(1000)))"#),
        32_002_893.0,
        "default budget",
    );
    // The budget is per array and configurable: 20 cells of 10 + 1..2 bytes.
    let formula = r#"=SUM(LEN(REPT("x",10)&SEQUENCE(20)))"#;
    assert_number(&eval_with(with_text_budget(231), formula), 231.0, formula);
    assert_error(
        &eval_with(with_text_budget(230), formula),
        ExcelErrorKind::Num,
        formula,
    );
    // Numbers, booleans and errors are not text: the budget does not apply.
    assert_number(
        &eval_with(with_text_budget(0), "=SUM(SEQUENCE(100,100)*2)"),
        100_010_000.0,
        "numeric array",
    );
    assert_number(
        &eval_with(with_text_budget(0), "=SUM(--(SEQUENCE(100,100)>50))"),
        9_950.0,
        "boolean array",
    );
}

/* ─────────────────────────── SEARCH wildcards ─────────────────────────── */

#[test]
fn search_wildcards_keep_their_meaning() {
    for (formula, expected) in [
        (r#"=SEARCH("world","Hello World")"#, 7.0),
        (r#"=SEARCH("d?ta*","Meta Data Lake")"#, 6.0),
        (r#"=SEARCH("b*d","abcd")"#, 2.0),
        (r#"=SEARCH("*","abc")"#, 1.0),
        (r#"=SEARCH("*c","abc")"#, 1.0),
        (r#"=SEARCH("*c","abc",2)"#, 2.0),
        (r#"=SEARCH("a*c*e","xxabcdexx")"#, 3.0),
        (r#"=SEARCH("?","abc",3)"#, 3.0),
        (r#"=SEARCH("??c","abc")"#, 1.0),
        (r#"=SEARCH("B?D","abcd")"#, 2.0),
        // `~` makes the next `*`, `?` or `~` literal; any other `~` is itself.
        (r#"=SEARCH("~*","a*b")"#, 2.0),
        (r#"=SEARCH("~?","a?b")"#, 2.0),
        (r#"=SEARCH("~~","a~b")"#, 2.0),
        (r#"=SEARCH("a~*?","xa*bc")"#, 2.0),
        (r#"=SEARCH("~b*","a~bc")"#, 2.0),
        (r#"=SEARCH("?z","éz")"#, 1.0),
        (r#"=SEARCH("c?fé","cafés")"#, 1.0),
        (r#"=SEARCHB("d?f","abcDEF")"#, 4.0),
        // Long literal pieces take the linear search.
        (r#"=SEARCH(REPT("ab",20)&"c*z",REPT("ab",40)&"c-z")"#, 41.0),
        (r#"=FIND(REPT("ab",20)&"c",REPT("ab",40)&"c")"#, 41.0),
    ] {
        assert_number(&eval(formula), expected, formula);
    }
    for formula in [
        r#"=SEARCH("b*a","abcd")"#,
        r#"=SEARCH("??","a")"#,
        r#"=SEARCH("a?","xa")"#,
        r#"=SEARCH("~*","abc")"#,
        r#"=SEARCH("*c","abc",4)"#,
        r#"=SEARCH("a*c*e","xxabcdxx")"#,
        r#"=FIND(REPT("ab",20)&"c",REPT("ab",40))"#,
    ] {
        assert_error(&eval(formula), ExcelErrorKind::Value, formula);
    }
}

#[test]
fn search_wildcard_work_does_not_multiply_with_the_start_position() {
    // Each of these re-matched an n-character pattern at every one of up to
    // 32,767 positions: 15 s at n = 2,000, about two hours at the limit.
    let started = Instant::now();
    for formula in [
        r#"=SEARCH("*"&REPT("a",2000)&"b",REPT("a",4000))"#,
        r#"=SEARCH("*"&REPT("a",16000)&"b",REPT("a",32767))"#,
        r#"=SEARCH("a*"&REPT("a",16000)&"b",REPT("a",32767))"#,
        r#"=SEARCH("a*a*a*"&REPT("a",16000)&"b",REPT("a",32767))"#,
        r#"=SEARCH(REPT("a",16000)&"b",REPT("a",32767))"#,
        r#"=FIND(REPT("a",16000)&"b",REPT("a",32767))"#,
    ] {
        assert_error(&eval(formula), ExcelErrorKind::Value, formula);
    }
    assert_number(
        &eval(r#"=SEARCH("*"&REPT("a",16000)&"b",REPT("a",32766)&"b")"#),
        1.0,
        "match at the end",
    );
    assert_number(
        &eval(r#"=SEARCH("a*"&REPT("a",16000)&"b",REPT("a",32766)&"b",100)"#),
        100.0,
        "match from a start position",
    );
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "took {:?}",
        started.elapsed()
    );
}

#[test]
fn search_with_question_marks_observes_the_deadline() {
    // A piece with `?` is compared window by window; that scan is what a
    // deadline has to be able to stop.
    let formula = r#"=SEARCH(REPT("a",16000)&"?b",REPT("a",32767))"#;
    let (result, elapsed) = within_deadline(formula, move || {
        let mut config = WorkbookConfig::ephemeral();
        config.eval.max_eval_time = Some(Duration::from_millis(50));
        let mut wb = Workbook::new_with_config(config);
        wb.add_sheet("Sheet1").unwrap();
        // The deadline covers the whole request: let REPT finish first.
        wb.set_formula("Sheet1", 1, 1, formula).unwrap();
        let started = Instant::now();
        let result = wb.evaluate_all().map(|_| ());
        (result.map_err(|e| e.to_string()), started.elapsed())
    });
    let error = result.expect_err("the deadline must stop the search");
    assert!(error.contains("deadline"), "{error}");
    assert!(
        elapsed < Duration::from_secs(10),
        "stopped after {elapsed:?}"
    );
}

/* ───────────────────── defined names in XLSX packages ─────────────────── */

fn xml_text(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// A one-sheet package: `cells` are `(A1 address, formula or number)` and
/// `names` are workbook-scoped defined names.
fn xlsx(cells: &[(&str, &str)], names: &[(String, String)]) -> Vec<u8> {
    let main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
    let rels = "http://schemas.openxmlformats.org/package/2006/relationships";
    let office = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
    let mut rows: std::collections::BTreeMap<u32, String> = Default::default();
    for (address, content) in cells {
        let row: u32 = address
            .trim_start_matches(|c: char| c.is_ascii_alphabetic())
            .parse()
            .unwrap();
        let cell = match content.strip_prefix('=') {
            Some(formula) => format!(
                "<c r=\"{address}\"><f>{}</f><v>0</v></c>",
                xml_text(formula)
            ),
            None => format!("<c r=\"{address}\"><v>{content}</v></c>"),
        };
        rows.entry(row).or_default().push_str(&cell);
    }
    let sheet_data: String = rows
        .iter()
        .map(|(row, cells)| format!("<row r=\"{row}\">{cells}</row>"))
        .collect();
    let defined_names = if names.is_empty() {
        String::new()
    } else {
        let names: String = names
            .iter()
            .map(|(name, formula)| {
                format!(
                    "<definedName name=\"{name}\">{}</definedName>",
                    xml_text(formula)
                )
            })
            .collect();
        format!("<definedNames>{names}</definedNames>")
    };
    let parts = [
        ("[Content_Types].xml", "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Default Extension=\"xml\" ContentType=\"application/xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/><Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/></Types>".to_string()),
        ("_rels/.rels", format!("<Relationships xmlns=\"{rels}\"><Relationship Id=\"rId1\" Type=\"{office}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>")),
        ("xl/workbook.xml", format!("<workbook xmlns=\"{main}\" xmlns:r=\"{office}\"><sheets><sheet name=\"Sheet1\" sheetId=\"1\" r:id=\"rId1\"/></sheets>{defined_names}</workbook>")),
        ("xl/_rels/workbook.xml.rels", format!("<Relationships xmlns=\"{rels}\"><Relationship Id=\"rId1\" Type=\"{office}/worksheet\" Target=\"worksheets/sheet1.xml\"/></Relationships>")),
        ("xl/worksheets/sheet1.xml", format!("<worksheet xmlns=\"{main}\"><sheetData>{sheet_data}</sheetData></worksheet>")),
    ];
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    for (name, body) in parts {
        zip.start_file(name, options).unwrap();
        zip.write_all(body.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

/// Loads the package and evaluates it; the values of `cells` (row, column).
fn load_and_evaluate(package: &[u8], cells: &[(u32, u32)]) -> Vec<LiteralValue> {
    let adapter = NativeXlsxAdapter::open_bytes(package.to_vec()).unwrap();
    let mut wb =
        Workbook::from_reader(adapter, LoadStrategy::EagerAll, WorkbookConfig::ephemeral())
            .unwrap();
    wb.evaluate_all().unwrap();
    cells
        .iter()
        .map(|&(row, col)| {
            wb.get_value("Sheet1", row, col)
                .unwrap_or(LiteralValue::Empty)
        })
        .collect()
}

/// Recalculates the package's formula caches; the worksheet part it wrote.
fn recalculated_sheet(package: &[u8]) -> String {
    let out = recalculate_xlsx_bytes(package, Default::default())
        .unwrap_or_else(|e| panic!("recalculation failed: {e}"));
    let mut archive = zip::ZipArchive::new(Cursor::new(out.bytes)).unwrap();
    let mut sheet = String::new();
    archive
        .by_name("xl/worksheets/sheet1.xml")
        .unwrap()
        .read_to_string(&mut sheet)
        .unwrap();
    sheet
}

/// The cached value element of `address` in a worksheet part.
fn cached_value<'s>(sheet: &'s str, address: &str) -> &'s str {
    let cell = sheet
        .split("<c ")
        .find(|cell| cell.starts_with(&format!("r=\"{address}\"")))
        .unwrap_or_else(|| panic!("{address} not in {sheet}"));
    let start = cell
        .find("<v>")
        .unwrap_or_else(|| panic!("{address} has no value: {cell}"))
        + 3;
    &cell[start..start + cell[start..].find("</v>").unwrap()]
}

/* ───────── a relative name that lands off the grid is #REF! ───────────── */

#[test]
fn relative_name_shifted_off_the_grid_is_ref_not_a_panic() {
    // A name's relative reference is rebased by the cell that uses it: from
    // B5, `XFD1048576` is one column and four rows past the last cell.
    for (name, formula) in [
        ("Sheet1!XFD1048576", "=EDGE_NM+0"),
        ("Sheet1!A1048576", "=EDGE_NM+0"),
        ("Sheet1!XFD1", "=EDGE_NM+0"),
        ("Sheet1!A1048570:B1048576", "=SUM(EDGE_NM)"),
        ("Sheet1!XFC1:XFD2", "=SUM(EDGE_NM)"),
        ("Sheet1!A1048576", "=IFERROR(EDGE_NM,\"off\")&EDGE_NM"),
    ] {
        let package = xlsx(
            &[("A1", "1"), ("B5", formula)],
            &[("EDGE_NM".to_string(), name.to_string())],
        );
        let what = format!("{name} used as {formula}");
        let loaded = package.clone();
        let values = within_deadline(&what, move || load_and_evaluate(&loaded, &[(5, 2)]));
        assert_error(&values[0], ExcelErrorKind::Ref, &what);

        let sheet = within_deadline(&what, move || recalculated_sheet(&package));
        assert_eq!(cached_value(&sheet, "B5"), "#REF!", "{what}");
    }
}

#[test]
fn relative_name_that_stays_on_the_grid_still_resolves() {
    // From B5 this name is the last cell of the sheet, XFD1048576.
    let package = xlsx(
        &[("A1", "1"), ("B5", "=EDGE_NM+7"), ("C3", "=FIXED_NM*2")],
        &[
            ("EDGE_NM".to_string(), "Sheet1!XFC1048572".to_string()),
            // An absolute reference is not rebased, wherever it is used.
            (
                "FIXED_NM".to_string(),
                "Sheet1!$A$1+Sheet1!$A$1".to_string(),
            ),
        ],
    );
    let values = load_and_evaluate(&package, &[(5, 2), (3, 3)]);
    assert_number(&values[0], 7.0, "last cell is empty");
    assert_number(&values[1], 4.0, "absolute name");
    let sheet = recalculated_sheet(&package);
    assert_eq!(cached_value(&sheet, "B5"), "7");
}

/* ───────────── names and LAMBDA calls share one depth budget ──────────── */

/// `count` workbook names, each a left-deep sum of `terms` relative
/// references whose deepest operand is the next name.
fn relative_name_chain(count: usize, terms: usize) -> Vec<(String, String)> {
    (1..=count)
        .map(|k| {
            let first = if k < count {
                format!("NM_{}", k + 1)
            } else {
                "Sheet1!A3".to_string()
            };
            (
                format!("NM_{k}"),
                format!("{first}{}", "+Sheet1!A3".repeat(terms - 1)),
            )
        })
        .collect()
}

/// `count` LAMBDAs in one LET, each `terms` additions around a call of the
/// previous one.
fn lambda_chain(count: usize, terms: usize) -> String {
    let name = |k: usize| {
        format!(
            "fn{}{}",
            (b'a' + (k / 26) as u8) as char,
            (b'a' + (k % 26) as u8) as char
        )
    };
    let mut bindings = vec![format!("{},LAMBDA(x,x{})", name(1), "+1".repeat(terms))];
    for k in 2..=count {
        bindings.push(format!(
            "{},LAMBDA(x,{}(x){})",
            name(k),
            name(k - 1),
            "+1".repeat(terms)
        ));
    }
    format!("=LET({},{}(1))", bindings.join(","), name(count))
}

/// Stack for the measured thread: what the parser documents for one formula
/// at its default limits (1 MiB in release builds; unoptimized builds keep
/// much larger frames).
const STACK_BYTES: usize = if cfg!(debug_assertions) {
    16 * 1024 * 1024
} else {
    1024 * 1024
};

fn nesting_cases() {
    // The audit's reproducer: 31 names x 250 terms is 7,750 levels, in a
    // 2 KB package. It overflowed an 8 MiB stack on load and on recalc.
    let deep = xlsx(
        &[("A1", "=NM_1+0"), ("A3", "1")],
        &relative_name_chain(31, 250),
    );
    let values = load_and_evaluate(&deep, &[(1, 1)]);
    assert_error(&values[0], ExcelErrorKind::Num, "31 names x 250 terms");
    assert_eq!(cached_value(&recalculated_sheet(&deep), "A1"), "#NUM!");

    // Eight names are enough for a 2 MiB thread, four for a 1 MiB one.
    for (count, terms) in [(8, 250), (4, 250), (31, 60)] {
        let package = xlsx(
            &[("A1", "=NM_1+0"), ("A3", "1")],
            &relative_name_chain(count, terms),
        );
        let values = load_and_evaluate(&package, &[(1, 1)]);
        assert_error(
            &values[0],
            ExcelErrorKind::Num,
            &format!("{count} x {terms}"),
        );
    }

    // Nested names within one formula's depth are unaffected: 4 x 60 terms.
    let shallow = xlsx(
        &[("A1", "=NM_1+0"), ("A3", "1")],
        &relative_name_chain(4, 60),
    );
    let values = load_and_evaluate(&shallow, &[(1, 1)]);
    assert_number(&values[0], 237.0, "4 names x 60 terms");
    assert_eq!(cached_value(&recalculated_sheet(&shallow), "A1"), "237");

    // So is a name as tall as the parser allows, used on its own.
    let tall = xlsx(
        &[("A1", "=NM_1"), ("A3", "1")],
        &relative_name_chain(1, 256),
    );
    let values = load_and_evaluate(&tall, &[(1, 1)]);
    assert_number(&values[0], 256.0, "one name at the parser's height limit");

    // Function calls nest too: 8 names of 12 nested IFs is 96 calls.
    let nested_calls: Vec<(String, String)> = (1..=8)
        .map(|k| {
            let inner = if k < 8 {
                format!("NM_{}+Sheet1!A3", k + 1)
            } else {
                "Sheet1!A3+Sheet1!A3".to_string()
            };
            (
                format!("NM_{k}"),
                format!("{}{inner}{}", "IF(TRUE,".repeat(12), ")".repeat(12)),
            )
        })
        .collect();
    let package = xlsx(&[("A1", "=NM_1+0"), ("A3", "1")], &nested_calls);
    let values = load_and_evaluate(&package, &[(1, 1)]);
    assert_error(
        &values[0],
        ExcelErrorKind::Num,
        "96 nested calls through names",
    );
    let package = xlsx(&[("A1", "=NM_4+0"), ("A3", "1")], &nested_calls[3..]);
    let values = load_and_evaluate(&package, &[(1, 1)]);
    assert_number(&values[0], 6.0, "60 nested calls through 5 names");

    // The same multiplication through LAMBDA calls in a single cell, with no
    // defined name: 60 lambdas x 60 terms overflowed a 2 MiB stack.
    for (count, terms, expected) in [
        (60, 60, None),
        (20, 60, None),
        (4, 60, Some(241.0)),
        (60, 3, Some(181.0)),
    ] {
        let mut wb = Workbook::new_with_config(WorkbookConfig::ephemeral());
        wb.add_sheet("Sheet1").unwrap();
        wb.set_formula("Sheet1", 1, 1, &lambda_chain(count, terms))
            .unwrap();
        wb.evaluate_all().unwrap();
        let value = wb.get_value("Sheet1", 1, 1).unwrap();
        let what = format!("{count} lambdas x {terms} terms");
        match expected {
            Some(expected) => assert_number(&value, expected, &what),
            None => assert_error(&value, ExcelErrorKind::Num, &what),
        }
    }

    // A recursive named LAMBDA keeps working to the depth it did.
    let package = xlsx(
        &[
            ("A1", "=FACT(20)"),
            ("A2", "=FACT(100000)"),
            ("A3", "1"),
            ("A4", "=FACT(30)"),
        ],
        &[(
            "FACT".to_string(),
            "LAMBDA(n,IF(n<=1,1,n*FACT(n-1)))".to_string(),
        )],
    );
    let values = load_and_evaluate(&package, &[(1, 1), (2, 1), (4, 1)]);
    assert_number(&values[0], 2_432_902_008_176_640_000.0, "FACT(20)");
    assert_error(&values[1], ExcelErrorKind::Num, "unbounded recursion");
    match &values[2] {
        LiteralValue::Number(n) => assert!((n / 2.652_528_598_121_91e32 - 1.0).abs() < 1e-12),
        other => panic!("FACT(30): {}", describe(other)),
    }
}

#[test]
fn nested_names_and_lambdas_cannot_exhaust_the_stack() {
    const CHILD: &str = "FORMUALIZER_NESTING_STACK_CHILD";
    if std::env::var_os(CHILD).is_some() {
        std::thread::Builder::new()
            .stack_size(STACK_BYTES)
            .spawn(nesting_cases)
            .unwrap()
            .join()
            .unwrap();
        return;
    }
    // A stack overflow aborts the process: run the cases in a child so a
    // regression is reported as this test failing.
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "nested_names_and_lambdas_cannot_exhaust_the_stack",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .status()
        .unwrap();
    assert!(status.success(), "small-stack subprocess failed: {status}");
}
