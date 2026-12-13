use chrono::NaiveDate;

use crate::engine::{DateSystem, Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn date(y: i32, m: u32, d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, d).unwrap()
}

fn assert_date_like(v: Option<LiteralValue>, expected: NaiveDate) {
    match v {
        Some(LiteralValue::Date(d)) => assert_eq!(d, expected),
        Some(LiteralValue::DateTime(dt)) => assert_eq!(dt.date(), expected),
        Some(LiteralValue::Number(n)) => {
            let got = NaiveDate::from_ymd_opt(1899, 12, 30).unwrap()
                + chrono::Duration::days(n.trunc() as i64);
            assert_eq!(got, expected, "serial {n} did not map to {expected}");
        }
        other => panic!("expected date-like {expected:?}, got {other:?}"),
    }
}

fn run_edate(start: NaiveDate, months: i64) -> Option<LiteralValue> {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Date(start))
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            2,
            parse(format!("=EDATE($A$1, {months})")).unwrap(),
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    engine.get_cell_value("Sheet1", 1, 2)
}

#[test]
fn edate_with_date_cell_adds_months_preserving_day() {
    assert_date_like(run_edate(date(2025, 2, 4), 15), date(2026, 5, 4));
}

#[test]
fn edate_with_date_cell_clamps_to_month_end() {
    assert_date_like(run_edate(date(2025, 1, 31), 1), date(2025, 2, 28));
}

#[test]
fn edate_with_date_cell_handles_negative_months() {
    assert_date_like(run_edate(date(2025, 3, 15), -3), date(2024, 12, 15));
}

#[test]
fn eomonth_with_date_cell_returns_month_end() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Date(date(2025, 2, 4)))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=EOMONTH($A$1, 0)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_date_like(engine.get_cell_value("Sheet1", 1, 2), date(2025, 2, 28));
}

/// EDATE and EOMONTH return `#NUM!` when the result date is outside the date
/// range, as `DATE` does: serial 0 through 9999-12-31 (2958465 in the 1900
/// system, 2957003 in the 1904 system).
fn eval_in(system: DateSystem, formula: &str) -> LiteralValue {
    let mut engine = Engine::new(
        TestWorkbook::new(),
        EvalConfig::default().with_date_system(system),
    );
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_cell("Sheet1", 1, 1).unwrap().unwrap()
}

fn check_range(system: DateSystem, cases: &[(&str, Option<f64>)]) {
    for &(formula, expected) in cases {
        let got = eval_in(system, formula);
        match (expected, &got) {
            (None, LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Num => {}
            (Some(n), LiteralValue::Number(v)) if *v == n => {}
            _ => panic!(
                "{formula} under {system:?}: expected {expected:?} (None = #NUM!), got {got:?}"
            ),
        }
    }
}

#[test]
fn edate_and_eomonth_outside_the_1900_range_are_num_errors() {
    check_range(
        DateSystem::Excel1900,
        &[
            ("=EDATE(2958465,1)", None),
            ("=EDATE(DATE(9999,12,1),1)", None),
            ("=EDATE(1,-1)", None),
            ("=EDATE(1,-1E6)", None),
            ("=EDATE(1,1E6)", None),
            ("=EOMONTH(2958465,1)", None),
            ("=EOMONTH(1,-2)", None),
            ("=EOMONTH(1,1E6)", None),
            ("=EOMONTH(1,-1E6)", None),
            // A month end before January 1900 is off Excel's calendar: serial 0
            // is "January 0, 1900", never the end of December 1899.
            ("=EOMONTH(1,-1)", None),
            ("=EOMONTH(0,-1)", None),
            // In range: unchanged.
            ("=EDATE(DATE(9999,11,30),1)", Some(2_958_464.0)),
            ("=EDATE(2958465,0)", Some(2_958_465.0)),
            ("=EDATE(DATE(1900,2,1),-1)", Some(1.0)),
            ("=EOMONTH(DATE(9999,12,1),0)", Some(2_958_465.0)),
            ("=EOMONTH(DATE(9999,11,15),1)", Some(2_958_465.0)),
            ("=EOMONTH(1,0)", Some(31.0)),
            // Serial 0 counts as January 1900.
            ("=EOMONTH(0,0)", Some(31.0)),
        ],
    );
}

#[test]
fn edate_and_eomonth_outside_the_1904_range_are_num_errors() {
    check_range(
        DateSystem::Excel1904,
        &[
            ("=EDATE(2957003,1)", None),
            ("=EDATE(0,-1)", None),
            ("=EOMONTH(2957003,1)", None),
            ("=EOMONTH(0,-1)", None),
            ("=EOMONTH(0,1E6)", None),
            // In range: unchanged.
            ("=EDATE(31,-1)", Some(0.0)),
            ("=EDATE(2957003,0)", Some(2_957_003.0)),
            ("=EOMONTH(0,0)", Some(30.0)),
            ("=EOMONTH(DATE(9999,12,1),0)", Some(2_957_003.0)),
        ],
    );
}
