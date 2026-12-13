//! Excel's 1900 date system has a fictitious 1900-02-29 at serial 60. These
//! tests pin how the date builtins count it, and that the 1904 system and
//! ordinary dates are unaffected.

use crate::engine::{DateSystem, Engine, EvalConfig};
use crate::interpreter::Interpreter;
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

use DateSystem::{Excel1900, Excel1904};

fn eval(system: DateSystem, formula: &str) -> LiteralValue {
    crate::builtins::load_builtins();
    let engine = Engine::new(
        TestWorkbook::new(),
        EvalConfig::default().with_date_system(system),
    );
    Interpreter::new(&engine, "Sheet1")
        .evaluate_ast(&parse(formula).expect("formula should parse"))
        .map_or_else(LiteralValue::Error, |value| value.into_literal())
}

fn assert_numbers(cases: &[(DateSystem, &str, f64)]) {
    for &(system, formula, expected) in cases {
        let actual = match eval(system, formula) {
            LiteralValue::Number(n) => n,
            LiteralValue::Int(i) => i as f64,
            other => panic!("{formula} under {system:?}: expected {expected}, got {other:?}"),
        };
        assert!(
            (actual - expected).abs() < 1e-12,
            "{formula} under {system:?}: expected {expected}, got {actual}"
        );
    }
}

#[test]
fn yearfrac_counts_the_phantom_leap_day() {
    assert_numbers(&[
        (Excel1900, "=YEARFRAC(59,60,0)", 1.0 / 360.0),
        (Excel1900, "=YEARFRAC(59,61,0)", 3.0 / 360.0),
        (Excel1900, "=YEARFRAC(60,61,0)", 1.0 / 360.0),
        (Excel1900, "=YEARFRAC(59,60,1)", 1.0 / 366.0),
        (Excel1900, "=YEARFRAC(61,62,1)", 1.0 / 366.0),
        (Excel1900, "=YEARFRAC(1,366,1)", 365.0 / 366.0),
        (Excel1900, "=YEARFRAC(1,367,1)", 1.0),
        (Excel1900, "=YEARFRAC(60,425,1)", 365.0 / 366.0),
        (Excel1900, "=YEARFRAC(1,400,1)", 399.0 / 365.5),
        (Excel1900, "=YEARFRAC(59,60,2)", 1.0 / 360.0),
        (Excel1900, "=YEARFRAC(1,61,2)", 60.0 / 360.0),
        (Excel1900, "=YEARFRAC(59,60,3)", 1.0 / 365.0),
        (Excel1900, "=YEARFRAC(60,59,3)", 1.0 / 365.0),
        (Excel1900, "=YEARFRAC(59,61,3)", 2.0 / 365.0),
        (Excel1900, "=YEARFRAC(59,60,4)", 1.0 / 360.0),
        (Excel1900, "=YEARFRAC(59,61,4)", 3.0 / 360.0),
    ]);
}

#[test]
fn yearfrac_is_unchanged_away_from_the_phantom_leap_day() {
    assert_numbers(&[
        (Excel1900, "=YEARFRAC(60.25,60.75,3)", 0.0),
        (Excel1900, "=YEARFRAC(1,59,3)", 58.0 / 365.0),
        (Excel1900, "=YEARFRAC(61,91,3)", 30.0 / 365.0),
        (Excel1900, "=YEARFRAC(44197,44378,1)", 181.0 / 365.0),
        // 1904: serial 59 is the real 1904-02-29 and serial 60 is March 1.
        (Excel1904, "=YEARFRAC(58,59,0)", 1.0 / 360.0),
        (Excel1904, "=YEARFRAC(59,60,0)", 1.0 / 360.0),
        (Excel1904, "=YEARFRAC(0,366,1)", 1.0),
        (Excel1904, "=YEARFRAC(59,60,3)", 1.0 / 365.0),
        (Excel1904, "=YEARFRAC(59,60,4)", 1.0 / 360.0),
    ]);
}

#[test]
fn days360_reads_serial_60_as_the_last_day_of_february() {
    assert_numbers(&[
        (Excel1900, "=DAYS360(59,60)", 1.0),
        (Excel1900, "=DAYS360(59,61)", 3.0),
        (Excel1900, "=DAYS360(60,61)", 1.0),
        (Excel1900, "=DAYS360(60,59)", -2.0),
        (Excel1900, "=DAYS360(58,59)", 1.0),
        (Excel1900, "=DAYS360(32,60)", 28.0),
        (Excel1900, "=DAYS360(59,60,TRUE)", 1.0),
        (Excel1900, "=DAYS360(59,61,TRUE)", 3.0),
        // Controls: ordinary dates, and 1904 where serial 59 is 1904-02-29.
        (Excel1900, "=DAYS360(40574,40602)", 28.0),
        (Excel1900, "=DAYS360(DATE(2023,2,28),DATE(2023,3,1))", 1.0),
        (Excel1904, "=DAYS360(59,60)", 1.0),
        (Excel1904, "=DAYS360(58,60)", 3.0),
    ]);
}

/// Every unit of a span that touches serial 60 equals that unit for the span
/// with the same month and day endpoints around the real leap day of 2024.
#[test]
fn datedif_reads_the_phantom_leap_day_like_a_real_one() {
    for (start, end, real_start, real_end) in [
        (1, 60, "2024,1,1", "2024,2,29"),
        (29, 60, "2024,1,29", "2024,2,29"),
        (31, 60, "2024,1,31", "2024,2,29"),
        (31, 61, "2024,1,31", "2024,3,1"),
        (32, 60, "2024,2,1", "2024,2,29"),
        (59, 60, "2024,2,28", "2024,2,29"),
        (59, 61, "2024,2,28", "2024,3,1"),
        (60, 61, "2024,2,29", "2024,3,1"),
        (60, 90, "2024,2,29", "2024,3,30"),
        (60, 425, "2024,2,29", "2025,2,28"),
    ] {
        for unit in ["Y", "M", "D", "MD", "YM", "YD"] {
            let phantom = format!("=DATEDIF({start},{end},\"{unit}\")");
            let real = format!("=DATEDIF(DATE({real_start}),DATE({real_end}),\"{unit}\")");
            assert_eq!(
                eval(Excel1900, &phantom),
                eval(Excel1900, &real),
                "{phantom} vs {real}"
            );
        }
    }
    assert_numbers(&[
        (Excel1900, "=DATEDIF(59,61,\"D\")", 2.0),
        (Excel1900, "=DATEDIF(1,60,\"MD\")", 28.0),
        (Excel1900, "=DATEDIF(29,60,\"M\")", 1.0),
        (Excel1900, "=DATEDIF(60,425,\"Y\")", 0.0),
        // Controls: ordinary dates, and 1904 where serial 60 is March 1.
        (Excel1900, "=DATEDIF(44197,44378,\"D\")", 181.0),
        (
            Excel1900,
            "=DATEDIF(DATE(2023,1,31),DATE(2023,3,1),\"MD\")",
            -2.0,
        ),
        (Excel1904, "=DATEDIF(58,60,\"D\")", 2.0),
        (Excel1904, "=DATEDIF(0,60,\"MD\")", 0.0),
    ]);
}

/// Serial weekdays are a day off the real calendar before the phantom leap
/// day (serial 1 is a Sunday in Excel), so ISO weeks must be taken from the
/// serial, as `WEEKNUM(serial, 21)` does.
#[test]
fn isoweeknum_matches_iso_weeknum_on_serial_weekdays() {
    assert_numbers(&[
        (Excel1900, "=ISOWEEKNUM(1)", 52.0),
        (Excel1900, "=ISOWEEKNUM(2)", 1.0),
        (Excel1900, "=ISOWEEKNUM(8)", 1.0),
        (Excel1900, "=ISOWEEKNUM(9)", 2.0),
        (Excel1900, "=ISOWEEKNUM(57)", 8.0),
        (Excel1900, "=ISOWEEKNUM(60)", 9.0),
        (Excel1900, "=ISOWEEKNUM(61)", 9.0),
        (Excel1900, "=ISOWEEKNUM(0)", 52.0),
        (Excel1900, "=ISOWEEKNUM(42370)", 53.0),
        (Excel1900, "=ISOWEEKNUM(45292)", 1.0),
        (Excel1904, "=ISOWEEKNUM(0)", 53.0),
        (Excel1904, "=ISOWEEKNUM(60)", 9.0),
    ]);
    for system in [Excel1900, Excel1904] {
        for serial in (1..=70).chain([366, 367, 1462, 42370, 45292, 2_957_003]) {
            assert_eq!(
                eval(system, &format!("=ISOWEEKNUM({serial})")),
                eval(system, &format!("=WEEKNUM({serial},21)")),
                "serial {serial} under {system:?}"
            );
        }
        assert!(matches!(
            eval(system, "=ISOWEEKNUM(-1)"),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Num
        ));
    }
}

#[test]
fn value_reads_phantom_leap_day_text() {
    assert_numbers(&[
        (Excel1900, "=VALUE(\"1900-02-29\")", 60.0),
        (Excel1900, "=VALUE(\"2/29/1900\")", 60.0),
        (Excel1900, "=VALUE(\"Feb 29, 1900\")", 60.0),
        (Excel1900, "=VALUE(\"1900-02-29 06:00\")", 60.25),
        (Excel1900, "=VALUE(\"2/29/1900 12:00 PM\")", 60.5),
        (Excel1900, "=VALUE(\"2/28/1900\")", 59.0),
        (Excel1900, "=VALUE(\"3/1/1900\")", 61.0),
        (Excel1900, "=VALUE(\"2/29/1904\")", 1521.0),
        (Excel1904, "=VALUE(\"2/29/1904\")", 59.0),
    ]);
    for (system, text) in [
        (Excel1900, "2/30/1900"),
        (Excel1900, "2/29/1901"),
        (Excel1900, "2/29/19000"),
        (Excel1900, "2/29/1900 25:00"),
        (Excel1900, "2/29/1900 1900"),
        // The 1904 system starts after the phantom day.
        (Excel1904, "2/29/1900"),
        (Excel1904, "1900-02-29 06:00"),
    ] {
        let value = eval(system, &format!("=VALUE(\"{text}\")"));
        assert!(
            matches!(&value, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value),
            "{text:?} under {system:?}: {value:?}"
        );
    }
}

#[test]
fn phantom_year_first_slash_datevalue() {
    assert_numbers(&[(Excel1900, "=DATEVALUE(\"1900/02/29\")", 60.0)]);
}

#[test]
fn phantom_month_offsets() {
    assert_numbers(&[
        (Excel1900, "=EDATE(60.75,0)", 60.0),
        (Excel1900, "=EDATE(60,1)", 89.0),
        (Excel1900, "=EDATE(31,1)", 60.0),
        // Excel's EOMONTH ends February 1900 on the 28th, not the phantom
        // 29th: EOMONTH(59,0) and EOMONTH(60,0) are both 59 in Excel.
        (Excel1900, "=EOMONTH(59,0)", 59.0),
        (Excel1900, "=EOMONTH(60,0)", 59.0),
        (Excel1904, "=EOMONTH(59,0)", 59.0),
        (Excel1904, "=EDATE(59,1)", 88.0),
        (Excel1900, "=EDATE(0,0)", 0.0),
        (Excel1900, "=EOMONTH(2958465,0)", 2958465.0),
    ]);
}

#[test]
fn phantom_day_differences() {
    assert_numbers(&[
        (Excel1900, "=DAYS(60.25,59.75)", 1.0),
        (Excel1900, "=DAYS(59,61)", -2.0),
        (Excel1900, "=DAYS(61,60)", 1.0),
        (Excel1904, "=DAYS(61,59)", 2.0),
    ]);
}

#[test]
fn phantom_iso_time_and_text() {
    assert_numbers(&[
        (Excel1900, "=VALUE(\"1900-02-29t06:00\")", 60.25),
        (Excel1900, "=DATEVALUE(\"1900-02-29t06:00\")", 60.0),
        (
            Excel1900,
            "=VALUE(\"1900-02-29T23:59:59\")",
            61.0 - 1.0 / 86400.0,
        ),
    ]);
}

#[test]
fn phantom_text_format() {
    assert_eq!(
        eval(Excel1900, "=TEXT(\"2/29/1900 12:00\",\"yyyy-mm-dd hh:mm\")"),
        LiteralValue::Text("1900-02-29 12:00".into())
    );
}

#[test]
fn phantom_negative_controls() {
    for (system, text) in [
        (Excel1900, "1900/02/30"),
        (Excel1900, "1900-02-29t25:00"),
        (Excel1900, "1900-02-29 12:00.5"),
        (Excel1900, "1900-02-29 12:00 junk"),
        (Excel1904, "1900/02/29"),
        (Excel1904, "1900-02-29t06:00"),
    ] {
        for formula in [
            format!("=DATEVALUE(\"{text}\")"),
            format!("=VALUE(\"{text}\")"),
            format!("=\"{text}\"+0"),
        ] {
            assert!(
                matches!(eval(system, &formula), LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value),
                "{formula} under {system:?}"
            );
        }
    }
    assert_numbers(&[
        (Excel1900, "=DATEVALUE(\"1900/02/28\")", 59.0),
        (Excel1900, "=DATEVALUE(\"1900/03/01\")", 61.0),
        (Excel1904, "=DATEVALUE(\"1904/02/29\")", 59.0),
        (Excel1904, "=VALUE(\"1904-02-29 12:00\")", 59.5),
    ]);
}

#[test]
fn phantom_offsets_preserve_serial_limits() {
    for system in [Excel1900, Excel1904] {
        for formula in [
            "=EDATE(60,1E300)",
            "=EOMONTH(59,-1E300)",
            "=EDATE(-0.5,1)",
            "=EOMONTH(0,-1)",
            "=DAYS(60,-1)",
            "=ISOWEEKNUM(2958466)",
        ] {
            assert!(
                matches!(eval(system,formula), LiteralValue::Error(e) if e.kind == ExcelErrorKind::Num),
                "{formula} under {system:?}"
            );
        }
    }
}
