use crate::engine::{DateSystem, Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use chrono::NaiveDate;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

#[derive(Clone, Copy, Debug)]
enum Expected {
    Number(f64),
    Boolean(bool),
    Text(&'static str),
    Error(ExcelErrorKind),
}

fn eval_formula(system: DateSystem, formula: &str) -> LiteralValue {
    let mut engine = Engine::new(
        TestWorkbook::new(),
        EvalConfig::default().with_date_system(system),
    );
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 1)
        .unwrap_or(LiteralValue::Empty)
}

fn assert_expected(system: DateSystem, formula: &str, oracle: &str, expected: Expected) {
    let actual = eval_formula(system, formula);
    match expected {
        Expected::Number(value) => {
            assert_eq!(actual, LiteralValue::Number(value), "{formula} ({oracle})")
        }
        Expected::Boolean(value) => {
            assert_eq!(actual, LiteralValue::Boolean(value), "{formula} ({oracle})")
        }
        Expected::Text(value) => assert_eq!(
            actual,
            LiteralValue::Text(value.to_string()),
            "{formula} ({oracle})"
        ),
        Expected::Error(kind) => match actual {
            LiteralValue::Error(error) => assert_eq!(error.kind, kind, "{formula} ({oracle})"),
            other => panic!("{formula} ({oracle}): expected {kind:?}, got {other:?}"),
        },
    }
}

#[test]
fn date_time_text_arithmetic_oracle_table() {
    let cases = [
        (
            "=\"1/1/03\"-\"6/01/2002\"",
            Expected::Number(214.0),
            Expected::Number(214.0),
        ),
        (
            "=\"1/1/2003\"-\"6/1/2002\"",
            Expected::Number(214.0),
            Expected::Number(214.0),
        ),
        (
            "=\"1/1/03\"+0",
            Expected::Number(37_622.0),
            Expected::Number(36_160.0),
        ),
        (
            "=-\"1/1/03\"",
            Expected::Number(-37_622.0),
            Expected::Number(-36_160.0),
        ),
        (
            "=\"1/1/03\"*1",
            Expected::Number(37_622.0),
            Expected::Number(36_160.0),
        ),
        (
            "=\"1/1/03\"/1",
            Expected::Number(37_622.0),
            Expected::Number(36_160.0),
        ),
        (
            "=\"1/1/03\"^1",
            Expected::Number(37_622.0),
            Expected::Number(36_160.0),
        ),
        (
            "=\"1/1/03\"%",
            Expected::Number(376.22),
            Expected::Number(361.6),
        ),
        (
            "=\"12:00\"-\"6:00\"",
            Expected::Number(0.25),
            Expected::Number(0.25),
        ),
        (
            "=\"1/1/03 12:00\"+0",
            Expected::Number(37_622.5),
            Expected::Number(36_160.5),
        ),
        (
            "=\"1-Jan-03\"+0",
            Expected::Number(37_622.0),
            Expected::Number(36_160.0),
        ),
        (
            "=ISNUMBER(\"1/1/03\"+0)",
            Expected::Boolean(true),
            Expected::Boolean(true),
        ),
    ];

    for (formula, expected_1900, expected_1904) in cases {
        assert_expected(
            DateSystem::Excel1900,
            formula,
            "oracle: lo-verified",
            expected_1900,
        );
        assert_expected(
            DateSystem::Excel1904,
            formula,
            "oracle: lo-verified",
            expected_1904,
        );
    }
}

#[test]
fn two_digit_year_window_honors_workbook_date_system_for_every_accepted_format() {
    let cases = [
        ("=\"1/1/29\"+0", 47_119.0, 45_657.0),
        ("=\"1/1/30\"+0", 10_959.0, 9_497.0),
        ("=\"January 1, 29\"+0", 47_119.0, 45_657.0),
        ("=\"January 1, 30\"+0", 10_959.0, 9_497.0),
        ("=\"Jan 1, 29\"+0", 47_119.0, 45_657.0),
        ("=\"Jan 1, 30\"+0", 10_959.0, 9_497.0),
        ("=\"1-Jan-29\"+0", 47_119.0, 45_657.0),
        ("=\"1-Jan-30\"+0", 10_959.0, 9_497.0),
    ];

    for (formula, expected_1900, expected_1904) in cases {
        assert_expected(
            DateSystem::Excel1900,
            formula,
            "oracle: lo-verified",
            Expected::Number(expected_1900),
        );
        assert_expected(
            DateSystem::Excel1904,
            formula,
            "oracle: lo-verified",
            Expected::Number(expected_1904),
        );
    }
}

#[test]
fn invalid_date_time_text_remains_value_error() {
    let cases = [
        "=DATEVALUE(\"13/1/2003\")",
        "=DATEVALUE(\"31/12/2003\")",
        "=DATEVALUE(\"15/01/2003\")",
        "=DATEVALUE(\"15/01/29\")",
        "=DATEVALUE(\"15/01/30\")",
        "=\"13/1/2003\"+0",
        "=\"31/12/2003\"+0",
        "=\"2/30/03\"+0",
        "=\"abc\"+0",
        "=\"\"+0",
        "=\"13/13/13\"+0",
        "=\"123-456\"+0",
        "=\"03-01-01\"+0",
        "=\"15/01/2003\"+0",
        "=\"2003/1/1\"+0",
        "=\"1/1/03T12:00\"+0",
    ];

    for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
        for formula in cases {
            assert_expected(
                system,
                formula,
                "fixed supported formats and US month-first dates",
                Expected::Error(ExcelErrorKind::Value),
            );
        }
    }
}

#[test]
fn datevalue_accepts_month_first_iso_and_month_name_dates() {
    for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
        let expected = LiteralValue::Date(NaiveDate::from_ymd_opt(2003, 1, 13).unwrap());
        for text in [
            "1/13/2003",
            "2003-01-13",
            "13-Jan-2003",
            "Jan 13, 2003",
            "13 January 2003",
        ] {
            assert_eq!(
                eval_formula(system, &format!("=DATEVALUE(\"{text}\")")),
                expected,
                "{system:?}: {text}"
            );
        }
    }
}

#[test]
fn month_day_without_year_and_malformed_time_remain_value_errors() {
    // #290 non-goals, pinned at the eval layer. Month-plus-day-without-year
    // ("Jan-03", "1/03") and the month-name-plus-day form ("Jan 3") must not
    // be filled with a wall-clock year, and "12:00.5" (a single-colon time
    // with a stray dot) must not be silently accepted as 12:00.
    let cases = [
        "=\"Jan-03\"+0",
        "=\"1/03\"+0",
        "=\"Jan 3\"+0",
        "=\"12:00.5\"+0",
    ];

    for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
        for formula in cases {
            assert_expected(
                system,
                formula,
                "oracle: lo-verified",
                Expected::Error(ExcelErrorKind::Value),
            );
        }
    }
}

#[test]
fn date_typed_arithmetic_uses_the_1904_workbook_system() {
    let mut engine = Engine::new(
        TestWorkbook::new(),
        EvalConfig::default().with_date_system(DateSystem::Excel1904),
    );
    engine
        .set_cell_value(
            "Sheet1",
            1,
            1,
            LiteralValue::Date(NaiveDate::from_ymd_opt(2003, 1, 1).unwrap()),
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=A1*1").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 3, parse("=A1%").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(36_160.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(361.6))
    );
}

#[test]
fn known_comparison_and_criteria_divergences_remain_pinned() {
    // Excel ranks types `number < text < boolean` in every relational
    // operator and never coerces across a rank boundary, so a text operand is
    // always greater than a numeric one and `"1/1/03"<37623` is FALSE, which
    // is also what LO returns. (Derived from the rank; the measured anchor for
    // numeric text is `"5"<4` = FALSE.)
    assert_expected(
        DateSystem::Excel1900,
        "=\"1/1/03\"<37623",
        "oracle: lo-verified",
        Expected::Boolean(false),
    );

    // Date text in a criterion is the date's serial, as in Excel (and LO).
    assert_expected(
        DateSystem::Excel1900,
        "=COUNTIF({37622},\"1/1/03\")",
        "oracle: lo-verified; Excel corpus caches",
        Expected::Number(1.0),
    );
}

#[test]
fn non_arithmetic_text_semantics_are_unchanged() {
    let cases = [
        ("=\"5\"+\"3\"", Expected::Number(8.0)),
        ("=\"5\"-\"3\"", Expected::Number(2.0)),
        (
            "=SUM(\"1/1/03\",\"1\")",
            Expected::Error(ExcelErrorKind::Value),
        ),
        ("=N(\"1/1/03\")", Expected::Number(0.0)),
        ("=T(\"1/1/03\")", Expected::Text("1/1/03")),
        ("=\"1/1/03\"&\"\"", Expected::Text("1/1/03")),
        ("=+\"1/1/03\"", Expected::Text("1/1/03")),
        ("=\"1/1/03\"=37622", Expected::Boolean(false)),
    ];

    for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
        for (formula, expected) in cases {
            assert_expected(system, formula, "oracle: lo-verified", expected);
        }
    }
}

#[test]
fn iso_text_with_a_lowercase_t_is_a_date() {
    // As with an uppercase `T` and as in Google Sheets (#576).
    for formula in ["=\"1999-10-26t00:00\"+0", "=\"1999-10-26T00:00\"+0"] {
        assert_expected(
            DateSystem::Excel1900,
            formula,
            "oracle: google-sheets",
            Expected::Number(36_459.0),
        );
    }
}

#[test]
fn text_naming_the_phantom_leap_day_is_serial_60() {
    // The 1900 date system has a fictitious 1900-02-29 at serial 60.
    let cases = [
        ("=\"2/29/1900\"+0", 60.0),
        ("=\"1900-02-29\"*1", 60.0),
        ("=\"29-Feb-1900\"+0", 60.0),
        ("=\"February 29, 1900\"+0", 60.0),
        ("=-\"2/29/1900\"", -60.0),
        ("=\"3/1/1900\"-\"2/29/1900\"", 1.0),
        ("=\"2/29/1900 12:00\"+0", 60.5),
        ("=\"1900-02-29T06:00\"+0", 60.25),
        ("=\"1900-02-29t06:00\"+0", 60.25),
        // `N(..=60)`, as a date-formatted 60 is read back as a calendar date.
        ("=N(DATEVALUE(\"2/29/1900\")=60)", 1.0),
        ("=N(DATEVALUE(\"2/29/1900 10:00 AM\")=60)", 1.0),
        ("=YEAR(\"2/29/1900\")", 1900.0),
        ("=MONTH(\"2/29/1900\")", 2.0),
        ("=DAY(\"2/29/1900\")", 29.0),
        ("=COUNTIF({59,60,61},\"2/29/1900\")", 1.0),
        ("=COUNTIF({59,60,61},\">=2/29/1900\")", 2.0),
        // The neighbouring days and the real leap day of 1904 are unchanged.
        ("=\"2/28/1900\"+0", 59.0),
        ("=\"3/1/1900\"+0", 61.0),
        ("=\"2/29/1904\"+0", 1521.0),
    ];
    for (formula, expected) in cases {
        assert_expected(
            DateSystem::Excel1900,
            formula,
            "1900 date system serial 60",
            Expected::Number(expected),
        );
    }
}

#[test]
fn only_the_1900_system_has_the_phantom_leap_day() {
    let not_dates = [
        "=\"2/29/1901\"+0",
        "=\"2/30/1900\"+0",
        "=\"2/29/19000\"+0",
        "=\"2/29/11900\"+0",
        "=\"1900 2/29/1900\"+0",
        "=\"2/29/1900 25:00\"+0",
        "=DATEVALUE(\"2/30/1900\")",
    ];
    for formula in not_dates {
        assert_expected(
            DateSystem::Excel1900,
            formula,
            "not a day of the 1900 date system",
            Expected::Error(ExcelErrorKind::Value),
        );
    }
    for formula in ["=\"2/29/1900\"+0", "=DATEVALUE(\"2/29/1900\")"] {
        assert_expected(
            DateSystem::Excel1904,
            formula,
            "the 1904 system starts after the phantom day",
            Expected::Error(ExcelErrorKind::Value),
        );
    }
}
