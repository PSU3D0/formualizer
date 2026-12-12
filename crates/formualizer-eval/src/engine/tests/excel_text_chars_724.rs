//! #724 (one item of #725). Every value in `excel_probe_*` was measured in
//! desktop Excel 16.0 build 20625, en-GB, through COM.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

const E: &str = "UNICHAR(128512)";
const T: &str = r#"UNICHAR(128512)&"ab""#;
const U: &str = r#""a"&UNICHAR(128512)&"b""#;

fn eval_formulas(config: EvalConfig, formulas: &[String]) -> Vec<LiteralValue> {
    let mut engine = Engine::new(TestWorkbook::new(), config);
    for (idx, formula) in formulas.iter().enumerate() {
        engine
            .set_cell_formula("Sheet1", (idx + 1) as u32, 1, parse(formula).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    (0..formulas.len())
        .map(|idx| {
            engine
                .get_cell_value("Sheet1", (idx + 1) as u32, 1)
                .unwrap_or(LiteralValue::Empty)
        })
        .collect()
}

#[track_caller]
fn assert_int(value: &LiteralValue, expected: i64, context: &str) {
    match value {
        LiteralValue::Int(n) => assert_eq!(*n, expected, "{context}"),
        LiteralValue::Number(n) => assert_eq!(*n, expected as f64, "{context}"),
        other => panic!("{context}: expected {expected}, got {other:?}"),
    }
}

#[track_caller]
fn assert_text(value: &LiteralValue, expected: &str, context: &str) {
    match value {
        LiteralValue::Text(s) => assert_eq!(s, expected, "{context}"),
        other => panic!("{context}: expected {expected:?}, got {other:?}"),
    }
}

#[track_caller]
fn assert_bool(value: &LiteralValue, expected: bool, context: &str) {
    match value {
        LiteralValue::Boolean(b) => assert_eq!(*b, expected, "{context}"),
        other => panic!("{context}: expected {expected}, got {other:?}"),
    }
}

#[track_caller]
fn assert_error(value: &LiteralValue, expected: ExcelErrorKind, context: &str) {
    match value {
        LiteralValue::Error(e) => assert_eq!(e.kind, expected, "{context}: {e:?}"),
        other => panic!("{context}: expected {expected:?}, got {other:?}"),
    }
}

#[derive(Clone, Debug)]
enum Expected {
    Int(i64),
    Text(&'static str),
    Bool(bool),
    Err(ExcelErrorKind),
}

#[track_caller]
fn assert_cases(cases: &[(String, Expected)]) {
    let formulas: Vec<String> = cases.iter().map(|(f, _)| f.clone()).collect();
    let values = eval_formulas(EvalConfig::default(), &formulas);
    for ((formula, expected), actual) in cases.iter().zip(&values) {
        match expected {
            Expected::Int(n) => assert_int(actual, *n, formula),
            Expected::Text(s) => assert_text(actual, s, formula),
            Expected::Bool(b) => assert_bool(actual, *b, formula),
            Expected::Err(k) => assert_error(actual, *k, formula),
        }
    }
}

#[test]
fn excel_probe_len_emoji() {
    // `Engine::new` always enables Arrow-truth storage (ticket 610), so only
    // `EvalConfig::default()` is exercised here.
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Text("😀".into()))
        .unwrap();
    let formulas = [
        "=LEN(A1)",
        r#"=LEN(A1&"a")"#,
        "=LEN(LEFT(A1,1))",
        "=MID(A1,1,1)=A1",
        "=UNICODE(A1)",
    ];
    for (i, formula) in formulas.iter().enumerate() {
        engine
            .set_cell_formula("Sheet1", (i + 1) as u32, 2, parse(formula).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();

    let val = |row| {
        engine
            .get_cell_value("Sheet1", row, 2)
            .unwrap_or(LiteralValue::Empty)
    };
    assert_int(&val(1), 1, "=LEN(A1)");
    assert_int(&val(2), 2, "=LEN(A1&\"a\")");
    assert_int(&val(3), 1, "=LEN(LEFT(A1,1))");
    assert_bool(&val(4), true, "=MID(A1,1,1)=A1");
    assert_int(&val(5), 128_512, "=UNICODE(A1)");
}

#[test]
fn excel_probe_len_code_points() {
    let cases = vec![
        (format!("=LEN({E})"), Expected::Int(1)),
        (format!(r#"=LEN({E}&"a")"#), Expected::Int(2)),
        (format!("=LEN(LEFT({E},1))"), Expected::Int(1)),
        (format!("=UNICODE({E})"), Expected::Int(128_512)),
        (r#"=LEN("e"&UNICHAR(769))"#.into(), Expected::Int(2)),
        (
            "=LEN(UNICHAR(128104)&UNICHAR(8205)&UNICHAR(128105)&UNICHAR(8205)&UNICHAR(128103))"
                .into(),
            Expected::Int(5),
        ),
        (
            "=LEN(UNICHAR(9829)&UNICHAR(65039))".into(),
            Expected::Int(2),
        ),
        (format!("=LENB({E})"), Expected::Int(2)),
        (format!(r#"=LENB({E}&"a")"#), Expected::Int(3)),
        ("=LENB(UNICHAR(233))".into(), Expected::Int(1)),
        (r#"=LENB("e"&UNICHAR(769))"#.into(), Expected::Int(2)),
        (format!(r#"=FIND("a",{E}&"a")"#), Expected::Int(2)),
        (format!(r#"=SEARCH("a",{E}&"a")"#), Expected::Int(2)),
        (format!("=MID({T},2,1)"), Expected::Text("a")),
        (format!(r#"=REPLACE({T},2,1,"x")"#), Expected::Text("😀xb")),
    ];
    assert_cases(&cases);
}

#[test]
fn excel_probe_leftb_rightb() {
    let mut cases = vec![
        // Missing n defaults to 1.
        (format!("=LEFTB({T})"), Expected::Text("😀")),
        (format!("=RIGHTB({T})"), Expected::Text("b")),
        (format!("=LEFTB({U})"), Expected::Text("a")),
        (format!("=RIGHTB({U})"), Expected::Text("b")),
        // n = 0 gives "".
        (format!("=LEFTB({T},0)"), Expected::Text("")),
        (format!("=RIGHTB({T},0)"), Expected::Text("")),
        (format!("=LEFTB({U},0)"), Expected::Text("")),
        (format!("=RIGHTB({U},0)"), Expected::Text("")),
        // n = -1 gives #VALUE!.
        (
            format!("=LEFTB({T},-1)"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!("=RIGHTB({T},-1)"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!("=LEFTB({U},-1)"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!("=RIGHTB({U},-1)"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        // n = 1, 2
        (format!("=LEFTB({T},1)"), Expected::Text("😀")),
        (format!("=RIGHTB({T},1)"), Expected::Text("b")),
        (format!("=LEFTB({U},1)"), Expected::Text("a")),
        (format!("=RIGHTB({U},1)"), Expected::Text("b")),
        (format!("=LEFTB({T},2)"), Expected::Text("😀a")),
        (format!("=RIGHTB({T},2)"), Expected::Text("ab")),
        (format!("=LEFTB({U},2)"), Expected::Text("a😀")),
        (format!("=RIGHTB({U},2)"), Expected::Text("😀b")),
    ];
    for n in 3..=5 {
        cases.push((format!("=LEFTB({T},{n})"), Expected::Text("😀ab")));
        cases.push((format!("=RIGHTB({T},{n})"), Expected::Text("😀ab")));
        cases.push((format!("=LEFTB({U},{n})"), Expected::Text("a😀b")));
        cases.push((format!("=RIGHTB({U},{n})"), Expected::Text("a😀b")));
    }
    assert_cases(&cases);
}

#[test]
fn excel_probe_midb_replaceb() {
    let cases = vec![
        // MIDB on T (non-splitting rows + bounds/errors).
        (
            format!("=MIDB({T},0,1)"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (format!("=MIDB({T},1,0)"), Expected::Text("")),
        (
            format!("=MIDB({T},1,-1)"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (format!("=MIDB({T},1,2)"), Expected::Text("😀")),
        (format!("=MIDB({T},1,3)"), Expected::Text("😀a")),
        (format!("=MIDB({T},3,1)"), Expected::Text("a")),
        (format!("=MIDB({T},3,2)"), Expected::Text("ab")),
        (format!("=MIDB({T},3,3)"), Expected::Text("ab")),
        (format!("=MIDB({T},4,1)"), Expected::Text("b")),
        (format!("=MIDB({T},4,2)"), Expected::Text("b")),
        (format!("=MIDB({T},4,3)"), Expected::Text("b")),
        (format!("=MIDB({T},5,1)"), Expected::Text("")),
        // MIDB on U (non-splitting rows + bounds/errors).
        (
            format!("=MIDB({U},0,1)"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (format!("=MIDB({U},1,1)"), Expected::Text("a")),
        (format!("=MIDB({U},1,3)"), Expected::Text("a😀")),
        (format!("=MIDB({U},2,2)"), Expected::Text("😀")),
        (format!("=MIDB({U},2,3)"), Expected::Text("😀b")),
        (format!("=MIDB({U},4,1)"), Expected::Text("b")),
        (format!("=MIDB({U},4,2)"), Expected::Text("b")),
        (format!("=MIDB({U},4,3)"), Expected::Text("b")),
        (format!("=MIDB({U},5,1)"), Expected::Text("")),
        // REPLACEB on T (non-splitting rows).
        (
            format!(r#"=REPLACEB({T},1,0,"x")"#),
            Expected::Text("x😀ab"),
        ),
        (format!(r#"=REPLACEB({T},1,2,"x")"#), Expected::Text("xab")),
        (
            format!(r#"=REPLACEB({T},3,0,"x")"#),
            Expected::Text("😀xab"),
        ),
        (format!(r#"=REPLACEB({T},3,1,"x")"#), Expected::Text("😀xb")),
        (format!(r#"=REPLACEB({T},3,2,"x")"#), Expected::Text("😀x")),
        (
            format!(r#"=REPLACEB({T},4,0,"x")"#),
            Expected::Text("😀axb"),
        ),
        (format!(r#"=REPLACEB({T},4,1,"x")"#), Expected::Text("😀ax")),
        (format!(r#"=REPLACEB({T},4,2,"x")"#), Expected::Text("😀ax")),
        // REPLACEB on U (non-splitting rows).
        (
            format!(r#"=REPLACEB({U},1,0,"x")"#),
            Expected::Text("xa😀b"),
        ),
        (format!(r#"=REPLACEB({U},1,1,"x")"#), Expected::Text("x😀b")),
        (
            format!(r#"=REPLACEB({U},2,0,"x")"#),
            Expected::Text("ax😀b"),
        ),
        (format!(r#"=REPLACEB({U},2,2,"x")"#), Expected::Text("axb")),
        (
            format!(r#"=REPLACEB({U},4,0,"x")"#),
            Expected::Text("a😀xb"),
        ),
        (format!(r#"=REPLACEB({U},4,1,"x")"#), Expected::Text("a😀x")),
        (format!(r#"=REPLACEB({U},4,2,"x")"#), Expected::Text("a😀x")),
        // Empty splice inside a surrogate pair preserves the emoji; whole-pair reassembly.
        (
            format!(r#"=REPLACEB({T},2,0,"")={T}"#),
            Expected::Bool(true),
        ),
        (format!(r#"=LEN(REPLACEB({T},2,0,""))"#), Expected::Int(3)),
        (
            format!("=MIDB({T},1,2)&MIDB({T},3,2)={T}"),
            Expected::Bool(true),
        ),
        // Past-the-end appends for both REPLACEB and REPLACE.
        (
            format!(r#"=REPLACEB({T},5,0,"x")"#),
            Expected::Text("😀abx"),
        ),
        (
            format!(r#"=REPLACEB({T},6,0,"x")"#),
            Expected::Text("😀abx"),
        ),
        (
            format!(r#"=REPLACEB({T},9,1,"x")"#),
            Expected::Text("😀abx"),
        ),
        (format!(r#"=REPLACE({T},4,0,"x")"#), Expected::Text("😀abx")),
        (format!(r#"=REPLACE({T},5,0,"x")"#), Expected::Text("😀abx")),
        (format!(r#"=REPLACE({T},9,1,"x")"#), Expected::Text("😀abx")),
        // Invalid start / negative count errors.
        (
            format!(r#"=REPLACEB({T},0,1,"x")"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=REPLACEB({T},1,-1,"x")"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=REPLACE({T},0,1,"x")"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=REPLACE({T},1,-1,"x")"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
    ];
    assert_cases(&cases);
}

#[test]
fn excel_probe_findb_searchb() {
    let cases = vec![
        (format!(r#"=FINDB("b",{U})"#), Expected::Int(4)),
        (format!(r#"=SEARCHB("b",{U})"#), Expected::Int(4)),
        (format!(r#"=SEARCHB("B",{U})"#), Expected::Int(4)),
        (format!("=FINDB({E},{U})"), Expected::Int(2)),
        (format!("=SEARCHB({E},{U})"), Expected::Int(2)),
        // A large start position must not wrap back to one on wasm32.
        (
            r#"=FIND("a","a",4294967297)"#.into(),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            r#"=SEARCH("a","a",4294967297)"#.into(),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            r#"=FINDB("a","a",4294967297)"#.into(),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            r#"=SEARCHB("a","a",4294967297)"#.into(),
            Expected::Err(ExcelErrorKind::Value),
        ),
        // start_num = 0 -> #VALUE!
        (
            format!(r#"=FINDB("a",{T},0)"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=SEARCHB("a",{T},0)"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        // FINDB("a", T, s) and SEARCHB("a", T, s) for s = 1..=5 (including s=2 inside emoji).
        (format!(r#"=FINDB("a",{T},1)"#), Expected::Int(3)),
        (format!(r#"=FINDB("a",{T},2)"#), Expected::Int(3)),
        (format!(r#"=FINDB("a",{T},3)"#), Expected::Int(3)),
        (
            format!(r#"=FINDB("a",{T},4)"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=FINDB("a",{T},5)"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (format!(r#"=SEARCHB("a",{T},1)"#), Expected::Int(3)),
        (format!(r#"=SEARCHB("a",{T},2)"#), Expected::Int(3)),
        (format!(r#"=SEARCHB("a",{T},3)"#), Expected::Int(3)),
        (
            format!(r#"=SEARCHB("a",{T},4)"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=SEARCHB("a",{T},5)"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        // Additional start_num probes.
        (
            format!("=FINDB({E},{U},3)"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (format!(r#"=FINDB("b",{U},4)"#), Expected::Int(4)),
        // Wildcard `?` in SEARCHB matches one UTF-16 code unit.
        (format!(r#"=SEARCHB("?b",{U})"#), Expected::Int(3)),
        (
            format!(r#"=SEARCHB("a?b",{U})"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (format!(r#"=SEARCHB("a??b",{U})"#), Expected::Int(1)),
        (format!(r#"=SEARCHB("a*b",{U})"#), Expected::Int(1)),
        // Empty needle at and past the UTF-16 end.
        (format!(r#"=FINDB("",{T},5)"#), Expected::Int(5)),
        (
            format!(r#"=FINDB("",{T},6)"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (format!(r#"=SEARCHB("",{T},4)"#), Expected::Int(4)),
    ];
    assert_cases(&cases);
}

#[test]
fn excel_probe_text_limit_units() {
    let cases = vec![
        (
            format!(r#"=LEN(REPT({E},16383)&"a")"#),
            Expected::Int(16_384),
        ),
        (
            format!("=LEN(REPT({E},16384))"),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=LEN(REPT({E},16384)&"a")"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=LENB(REPLACEB(REPT({E},16383),1,0,"a"))"#),
            Expected::Int(32_767),
        ),
        (
            format!(r#"=LENB(REPLACEB(REPT({E},16383)&"a",1,0,"b"))"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
        (
            format!(r#"=LENB(REPLACEB(REPT({E},16383)&"a",2,1,"bc"))"#),
            Expected::Err(ExcelErrorKind::Value),
        ),
    ];
    assert_cases(&cases);
}

/// Policy test (not measured Excel output):
/// Desktop Excel keeps a lone UTF-16 surrogate half when `MIDB` or `REPLACEB`
/// cuts through an emoji (`LEN(MIDB(T,1,1))` = 0, `UNICODE(MIDB(T,1,1))` = `#VALUE!`,
/// `MIDB(T,1,1)&MIDB(T,2,1)=E` is TRUE). Rust `String` cannot hold lone surrogates,
/// so Formualizer replaces any unpaired surrogate half with U+FFFD (`\u{FFFD}`),
/// which is one UTF-16 unit and preserves `LENB` and downstream UTF-16 positions.
#[test]
fn byte_split_emoji_policy() {
    let cases = vec![
        (format!("=MIDB({T},1,1)"), Expected::Text("\u{FFFD}")),
        (format!("=LENB(MIDB({T},1,1))"), Expected::Int(1)),
        (
            format!(r#"=REPLACEB({T},1,1,"x")"#),
            Expected::Text("x\u{FFFD}ab"),
        ),
    ];
    assert_cases(&cases);
}

#[test]
fn len_spills_per_cell() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Text("😀".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Text("ab".into()))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=LEN(A1:A2)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    assert_int(
        &engine
            .get_cell_value("Sheet1", 1, 2)
            .unwrap_or(LiteralValue::Empty),
        1,
        "B1 spill of =LEN(A1:A2)",
    );
    assert_int(
        &engine
            .get_cell_value("Sheet1", 2, 2)
            .unwrap_or(LiteralValue::Empty),
        2,
        "B2 spill of =LEN(A1:A2)",
    );
}

#[test]
fn len_family_lift_matches_scalar() {
    const ROWS: u32 = 40;
    let run = |config: EvalConfig| {
        let mut engine = Engine::new(TestWorkbook::new(), config);
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Text("😀".into()))
            .unwrap();
        for r in 1..=ROWS {
            engine
                .set_cell_value("Sheet1", r, 3, LiteralValue::Number(r as f64))
                .unwrap();
            engine
                .set_cell_formula("Sheet1", r, 2, parse(format!("=LEN($A$1)+C{r}")).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        let values: Vec<LiteralValue> = (1..=ROWS)
            .map(|r| {
                engine
                    .get_cell_value("Sheet1", r, 2)
                    .unwrap_or(LiteralValue::Empty)
            })
            .collect();
        (values, engine.lifted_members_for_test())
    };

    let (scalar, scalar_lifted) = run(EvalConfig {
        family_execution: false,
        ..EvalConfig::default()
    });
    // `enable_parallel: false` keeps the column as one run (in debug builds the
    // parallel probe can split a short run into 1-cell chunks, which skip lift).
    let (lifted, lifted_members) = run(EvalConfig {
        enable_parallel: false,
        ..EvalConfig::default()
    });
    let (default_values, _) = run(EvalConfig::default());

    assert_eq!(scalar_lifted, 0);
    assert!(
        lifted_members > 0,
        "expected LEN family lift to execute lifted members"
    );
    assert_eq!(lifted, scalar);
    assert_eq!(default_values, scalar);
    for (idx, value) in lifted.iter().enumerate() {
        assert_int(value, (idx as i64) + 2, &format!("row {}", idx + 1));
    }
}
