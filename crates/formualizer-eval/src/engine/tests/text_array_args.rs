//! Text functions handed an array where they take one text value, or an
//! array of delimiters: they read the array's values and never format the
//! array itself as text.
use crate::{
    engine::{Engine, EvalConfig},
    test_workbook::TestWorkbook,
};
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn text(s: &str) -> LiteralValue {
    LiteralValue::Text(s.into())
}

fn engine() -> Engine<TestWorkbook> {
    crate::builtins::load_builtins();
    Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            enable_parallel: false,
            ..super::common::arrow_eval_config()
        },
    )
}

/// Evaluate `formula` in A1 (after writing `cells`) and read `rows` x `cols`
/// cells from A1.
fn spill(
    formula: &str,
    cells: &[(u32, u32, LiteralValue)],
    rows: u32,
    cols: u32,
) -> Vec<Vec<LiteralValue>> {
    let mut engine = engine();
    for (row, col, value) in cells {
        engine
            .set_cell_value("Sheet1", *row, *col, value.clone())
            .unwrap();
    }
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    (1..=rows)
        .map(|row| {
            (1..=cols)
                .map(|col| {
                    engine
                        .get_cell_value("Sheet1", row, col)
                        .unwrap_or(LiteralValue::Empty)
                })
                .collect()
        })
        .collect()
}

fn one(formula: &str) -> LiteralValue {
    spill(formula, &[], 1, 1).remove(0).remove(0)
}

fn texts(rows: &[&[&str]]) -> Vec<Vec<LiteralValue>> {
    rows.iter()
        .map(|row| row.iter().map(|s| text(s)).collect())
        .collect()
}

fn error_kind(value: &LiteralValue) -> Option<ExcelErrorKind> {
    match value {
        LiteralValue::Error(error) => Some(error.kind),
        _ => None,
    }
}

#[test]
fn textsplit_lifts_over_an_array_of_texts() {
    // Each element is split on its own; an element's result contributes its
    // first value (Excel cannot return an array of arrays).
    assert_eq!(
        spill("=TEXTSPLIT(SEQUENCE(2,2)*1,\",\")", &[], 2, 2),
        texts(&[&["1", "2"], &["3", "4"]])
    );
    assert_eq!(
        spill("=TEXTSPLIT(MATCH(SEQUENCE(2,2),),)", &[], 2, 2),
        texts(&[&["1", "1"], &["1", "1"]])
    );
    assert_eq!(
        spill("=TEXTSPLIT({\"a,b\";\"c,d\"},\",\")", &[], 2, 2),
        vec![
            vec![text("a"), LiteralValue::Empty],
            vec![text("c"), LiteralValue::Empty]
        ]
    );
    let cells = [(1, 3, text("x,y")), (2, 3, text("z"))];
    assert_eq!(
        spill("=TEXTSPLIT(C1:C2,\",\")", &cells, 2, 1),
        texts(&[&["x"], &["z"]])
    );
    assert_eq!(
        one("=LEN(TEXTSPLIT(MATCH(SEQUENCE(2,300),),))"),
        LiteralValue::Number(1.0)
    );
    assert_eq!(
        one("=COLUMNS(TEXTSPLIT(MATCH(SEQUENCE(2,300),),))"),
        LiteralValue::Number(300.0)
    );
    assert_eq!(
        spill("=TEXTSPLIT({\"a-b\";\"c_d\"},{\"-\",\"_\"})", &[], 2, 1),
        texts(&[&["a"], &["c"]])
    );
    let row = spill("=TEXTSPLIT(IF({TRUE,FALSE},\"a,b\",1/0),\",\")", &[], 1, 2).remove(0);
    assert_eq!(row[0], text("a"));
    assert_eq!(error_kind(&row[1]), Some(ExcelErrorKind::Div));
}

#[test]
fn textsplit_single_text_is_unchanged() {
    assert_eq!(
        spill("=TEXTSPLIT(\"a,b;c\",\",\",\";\")", &[], 2, 2)[0],
        vec![text("a"), text("b")]
    );
    assert_eq!(
        spill("=TEXTSPLIT(\"a1b2c\",SEQUENCE(1,2))", &[], 1, 3),
        texts(&[&["a", "b", "c"]])
    );
}

#[test]
fn textbefore_and_textafter_lift_over_an_array_of_texts() {
    assert_eq!(
        spill("=TEXTBEFORE({\"a-b\";\"c-d\"},\"-\")", &[], 2, 1),
        texts(&[&["a"], &["c"]])
    );
    assert_eq!(
        spill(
            "=TEXTAFTER(MATCH(SEQUENCE(2,2),SEQUENCE(4))&\"-x\",\"-\")",
            &[],
            2,
            2
        ),
        texts(&[&["x", "x"], &["x", "x"]])
    );
    assert_eq!(
        spill("=TEXTBEFORE(SEQUENCE(1,2)*1&\"-x\",\"-\")", &[], 1, 2),
        texts(&[&["1", "2"]])
    );
    assert_eq!(
        spill("=TEXTBEFORE({\"a-b\",\"cd\"},\"-\",,,,\"none\")", &[], 1, 2),
        texts(&[&["a", "none"]])
    );
    let cells = [(1, 3, text("p.q")), (2, 3, text("r.s"))];
    assert_eq!(
        spill("=TEXTAFTER(C1:C2,\".\")", &cells, 2, 1),
        texts(&[&["q"], &["s"]])
    );
    // A fallback array pairs with the texts.
    assert_eq!(
        spill(
            "=TEXTBEFORE({\"a\",\"b-c\"},\"-\",,,,{\"x\",\"y\"})",
            &[],
            1,
            2
        ),
        texts(&[&["x", "b"]])
    );
    // Several delimiters with an array of texts.
    assert_eq!(
        spill("=TEXTBEFORE({\"a-b\";\"c_d\"},{\"-\",\"_\"})", &[], 2, 1),
        texts(&[&["a"], &["c"]])
    );
    // instance_num lifts too.
    assert_eq!(
        spill("=TEXTAFTER(\"a-b-c\",\"-\",{1,2})", &[], 1, 2),
        texts(&[&["b-c", "c"]])
    );
}

#[test]
fn textbefore_and_textafter_accept_several_delimiters() {
    assert_eq!(one("=TEXTAFTER(\"a-b_c\",{\"_\",\"-\"})"), text("b_c"));
    assert_eq!(one("=TEXTBEFORE(\"a-b_c\",{\"_\",\"-\"},2)"), text("a-b"));
    assert_eq!(one("=TEXTBEFORE(\"a-b_c\",{\"_\",\"-\"},-1)"), text("a-b"));
    assert_eq!(one("=TEXTAFTER(\"A-B_C\",{\"b\",\"x\"},1,1)"), text("_C"));
    assert_eq!(one("=TEXTBEFORE(\"x1y2z\",SEQUENCE(1,2))"), text("x"));
    assert_eq!(one("=TEXTAFTER(\"x1y2z\",SEQUENCE(1,2),2)"), text("z"));
    assert_eq!(
        error_kind(&one("=TEXTBEFORE(\"a-b\",MATCH(SEQUENCE(2,2),))")),
        Some(ExcelErrorKind::Na)
    );
    assert_eq!(
        error_kind(&one("=TEXTBEFORE(\"a-b\",{\"-\",#N/A})")),
        Some(ExcelErrorKind::Na)
    );
    // The fallback stays lazy when the delimiter is found.
    assert_eq!(one("=TEXTBEFORE(\"a-b\",\"-\",,,,1/0)"), text("a"));
}

#[test]
fn textjoin_uses_each_delimiter_of_an_array_in_turn() {
    assert_eq!(
        one("=TEXTJOIN({\",\",\";\"},TRUE,\"a\",\"b\",\"c\")"),
        text("a,b;c")
    );
    assert_eq!(
        one("=TEXTJOIN(SEQUENCE(1,2),TRUE,\"a\",\"b\",\"c\",\"d\")"),
        text("a1b2c1d")
    );
    let cells = [(1, 3, text("+")), (1, 4, text("="))];
    assert_eq!(
        spill("=TEXTJOIN(C1:D1,TRUE,\"1\",\"2\",\"3\")", &cells, 1, 1)[0][0],
        text("1+2=3")
    );
    assert_eq!(
        error_kind(&one("=TEXTJOIN({\",\",#N/A},TRUE,\"a\",\"b\")")),
        Some(ExcelErrorKind::Na)
    );
    assert_eq!(one("=TEXTJOIN(\", \",TRUE,\"a\",\"b\")"), text("a, b"));
}

#[test]
fn no_text_function_formats_an_array_as_debug_text() {
    for formula in [
        "=TEXTSPLIT(SEQUENCE(2,2)*1,)",
        "=TEXTSPLIT(MATCH(SEQUENCE(2,2),),)",
        "=TEXTBEFORE(MATCH(SEQUENCE(2,2),),\"]\")",
        "=TEXTAFTER(MATCH(SEQUENCE(2,2),),\"I\")",
        "=TEXTJOIN(MATCH(SEQUENCE(2,2),),\"a\",\"a\",\"a\")",
    ] {
        let value = one(formula);
        if let LiteralValue::Text(s) = &value {
            assert!(
                !s.contains("Int(") && !s.contains("Number(") && !s.contains('['),
                "{formula}: {value:?}"
            );
        }
    }
}

#[test]
fn text_functions_read_logical_values_as_excel_text() {
    // TRUE and FALSE read as "TRUE" and "FALSE", as CLEAN, MID and UPPER
    // already do, never as Rust's "true" and "false".
    assert_eq!(one("=CODE(TRUE)"), LiteralValue::Number(84.0));
    assert_eq!(one("=LEFT(TRUE,2)"), text("TR"));
    assert_eq!(one("=RIGHT(FALSE,2)"), text("SE"));
    assert_eq!(one("=REPT(TRUE,2)"), text("TRUETRUE"));
    assert_eq!(one("=LEN(FALSE)"), LiteralValue::Number(5.0));
    assert_eq!(one("=MID(TRUE,1,2)"), text("TR"));
    assert_eq!(one("=ASC(TRUE)"), text("TRUE"));
}

#[test]
fn delimiter_search_respects_list_order_and_original_unicode_offsets() {
    assert_eq!(
        error_kind(&one(r#"=TEXTBEFORE(1/0,#N/A,{1,2})"#)),
        Some(ExcelErrorKind::Div)
    );
    for mode in [0, 1] {
        assert_eq!(
            one(&format!(r#"=TEXTAFTER("x--y",{{"-","--"}},1,{mode})"#)),
            text("-y")
        );
        assert_eq!(
            one(&format!(r#"=TEXTAFTER("x--y",{{"--","-"}},1,{mode})"#)),
            text("y")
        );
        assert_eq!(
            one(&format!(r#"=TEXTBEFORE("x-y_z",{{"-","_"}},-2,{mode})"#)),
            text("x")
        );
        assert_eq!(
            one(&format!(r#"=TEXTBEFORE("x-y_z",{{"-","_"}},3,{mode},1)"#)),
            text("x-y_z")
        );
    }
    assert_eq!(one(r#"=TEXTAFTER("xẞz",{"ß","Xx"},1,1)"#), text("z"));
    assert_eq!(one(r#"=TEXTBEFORE("İa!",{"i","!"},1,1)"#), text("İa"));
    assert_eq!(
        one(r#"=TEXTJOIN({"","-"},TRUE,"a","b","c","d")"#),
        text("ab-cd")
    );
}

#[test]
fn volatile_text_arguments_are_read_once_even_on_error() {
    use crate::args::ArgSchema;
    use crate::function::{FnCaps, Function};
    use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
    use formualizer_common::ExcelError;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct Counter(Arc<AtomicUsize>, bool);
    impl Function for Counter {
        fn name(&self) -> &'static str {
            "_DELIMITER_COUNTER"
        }
        fn caps(&self) -> FnCaps {
            FnCaps::VOLATILE
        }
        fn min_args(&self) -> usize {
            0
        }
        fn arg_schema(&self) -> &'static [ArgSchema] {
            &[]
        }
        fn eval<'a, 'b, 'c>(
            &self,
            _: &'c [ArgumentHandle<'a, 'b>],
            _: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            let second = if self.1 {
                LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na))
            } else {
                text("_")
            };
            Ok(CalcValue::Scalar(LiteralValue::Array(vec![vec![
                text("-"),
                second,
            ]])))
        }
    }
    crate::builtins::load_builtins();
    for (formula, fail, expected_calls) in [
        (r#"=TEXTBEFORE(_DELIMITER_COUNTER(),"-")"#, false, 1),
        (r#"=TEXTSPLIT(_DELIMITER_COUNTER(),"-")"#, false, 1),
        (
            r#"=TEXTBEFORE({"a";"b"},"-",,,,_DELIMITER_COUNTER())"#,
            false,
            1,
        ),
        (
            r#"=TEXTBEFORE({"a-b";"c_d"},_DELIMITER_COUNTER())"#,
            false,
            1,
        ),
        (r#"=TEXTAFTER({"a-b";"c_d"},_DELIMITER_COUNTER())"#, true, 1),
        (
            r#"=TEXTSPLIT({"a-b";"c_d"},_DELIMITER_COUNTER())"#,
            false,
            1,
        ),
        (r#"=TEXTSPLIT({"a-b";"c_d"},_DELIMITER_COUNTER())"#, true, 1),
        (
            r#"=TEXTJOIN(_DELIMITER_COUNTER(),TRUE,"a","b","c")"#,
            false,
            1,
        ),
        (
            r#"=TEXTBEFORE("a-b","-",,,,_DELIMITER_COUNTER())"#,
            false,
            0,
        ),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let wb = TestWorkbook::new().with_function(Arc::new(Counter(calls.clone(), fail)));
        let mut engine = Engine::new(wb, EvalConfig::default());
        engine
            .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
            .unwrap();
        let value = engine.evaluate_cell("Sheet1", 1, 1).unwrap().unwrap();
        assert_eq!(
            calls.load(Ordering::Relaxed),
            expected_calls,
            "{formula}: {value:?}"
        );
        if fail {
            assert_eq!(error_kind(&value), Some(ExcelErrorKind::Na), "{formula}");
        } else {
            assert!(
                matches!(value, LiteralValue::Text(_)),
                "{formula}: {value:?}"
            );
        }
    }
}
