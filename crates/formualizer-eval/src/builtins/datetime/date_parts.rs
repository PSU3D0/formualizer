//! Date and time component extraction functions

use super::excel_day::{ExcelDay, is_leap_year};
use super::weekday_workday::iso_week_from_serial;
use crate::args::ArgSchema;
use crate::function::Function;
use crate::traits::{ArgumentHandle, FunctionContext};
use chrono::{NaiveDate, Timelike};
use formualizer_common::{
    DateSystem, ExcelError, ExcelErrorKind, LiteralValue, try_serial_to_date_for,
    try_serial_to_datetime_for, try_serial_to_display_date_parts_for,
};
use formualizer_macros::func_caps;

fn coerce_to_serial(arg: &ArgumentHandle, system: DateSystem) -> Result<f64, ExcelError> {
    let v = arg.value()?.into_literal();
    if let LiteralValue::Error(e) = v {
        return Err(e);
    }
    crate::coercion::to_serial_lenient(&v, system).map_err(|_| {
        ExcelError::new_value().with_message("Date/time functions expect a numeric serial value")
    })
}

fn coerce_to_date(arg: &ArgumentHandle, system: DateSystem) -> Result<NaiveDate, ExcelError> {
    let serial = coerce_to_serial(arg, system)?;
    try_serial_to_date_for(system, serial)
}

fn coerce_to_excel_day(arg: &ArgumentHandle, system: DateSystem) -> Result<ExcelDay, ExcelError> {
    ExcelDay::from_serial(system, coerce_to_serial(arg, system)?)
}

fn days_in_year(year: i32) -> f64 {
    if is_leap_year(year) { 366.0 } else { 365.0 }
}

fn next_month(year: i32, month: u32) -> (i32, u32) {
    if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    }
}

/// Day count of YEARFRAC basis 0 (US 30/360) for `start <= end`.
///
/// Excel's rule differs from DAYS360's US method: an end day of 31 only
/// becomes 30 when the start day is 30 or 31, and February month-ends are
/// adjusted only on the start date, or on both dates when both are the last
/// day of February.
fn yearfrac_us_30_360_days(start: ExcelDay, end: ExcelDay) -> i64 {
    let mut sd = start.day;
    let mut ed = end.day;
    let start_last_feb = start.is_last_of_february();
    let end_last_feb = end.is_last_of_february();
    if sd == 31 && ed == 31 {
        sd = 30;
        ed = 30;
    } else if sd == 31 {
        sd = 30;
    } else if sd == 30 && ed == 31 {
        ed = 30;
    } else if start_last_feb && end_last_feb {
        sd = 30;
        ed = 30;
    } else if start_last_feb {
        sd = 30;
    }
    360 * i64::from(end.year - start.year)
        + 30 * i64::from(end.month as i32 - start.month as i32)
        + i64::from(ed as i32 - sd as i32)
}

/// Year length of YEARFRAC basis 1 (actual/actual) for `start < end`.
///
/// Up to one year apart (same year, or the next year on or before the
/// start's month and day), the year has 366 days when the period is inside a
/// leap year or covers a February 29, else 365. Longer periods use the
/// average length of every calendar year they touch.
fn actual_actual_year_length(start: ExcelDay, end: ExcelDay) -> f64 {
    let (sy, ey) = (start.year, end.year);
    let within_a_year =
        sy == ey || (ey == sy + 1 && (start.month, start.day) >= (end.month, end.day));
    if within_a_year {
        let covers_feb_29 = |year: i32| {
            is_leap_year(year)
                && (sy, start.month, start.day) <= (year, 2, 29)
                && (year, 2, 29) <= (ey, end.month, end.day)
        };
        if (sy == ey && is_leap_year(sy)) || covers_feb_29(sy) || covers_feb_29(ey) {
            366.0
        } else {
            365.0
        }
    } else {
        let years = f64::from(ey - sy + 1);
        let days: f64 = (sy..=ey).map(days_in_year).sum();
        days / years
    }
}

fn days_360_between(start: ExcelDay, end: ExcelDay, european: bool) -> i64 {
    let sy = start.year;
    let sm = start.month;
    let mut sd = start.day;

    let mut ey = end.year;
    let mut em = end.month;
    let mut ed = end.day;

    if european {
        if sd == 31 {
            sd = 30;
        }
        if ed == 31 {
            ed = 30;
        }
    } else {
        // US (NASD) method as Excel applies it: a start date on the last day
        // of its month (February included) is the 30th; only an end date on
        // the 31st moves, to the 1st of the next month when the start day is
        // before the 30th and to the 30th otherwise. An end date on the 30th
        // or on February 28/29 stays.
        if sd == 31 || start.is_last_of_month() {
            sd = 30;
        }

        if ed == 31 {
            if sd < 30 {
                let (ny, nm) = next_month(ey, em);
                ey = ny;
                em = nm;
                ed = 1;
            } else {
                ed = 30;
            }
        }
    }

    360 * i64::from(ey - sy)
        + 30 * i64::from(em as i32 - sm as i32)
        + i64::from(ed as i32 - sd as i32)
}

/// Returns the number of whole days between two date serial values.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - Result is `end_date - start_date`; negative results are allowed.
/// - Fractional serial inputs are truncated to their date portion.
/// - Serials are interpreted with the workbook's date system (Excel 1900 or Excel 1904).
/// - In the Excel 1900 system the historical leap-year quirk applies; the Excel 1904 system has no
///   phantom leap day.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Positive day difference"
/// formula: "=DAYS(45366, 45323)"
/// expected: 43
/// ```
///
/// ```yaml,sandbox
/// title: "Negative day difference"
/// formula: "=DAYS(45323, 45366)"
/// expected: -43
/// ```
///
/// ```yaml,docs
/// related:
///   - DATEDIF
///   - DAYS360
///   - NETWORKDAYS
/// faq:
///   - q: "Does DAYS count partial-day time fractions?"
///     a: "No. DAYS truncates both serial inputs to whole dates before subtracting end_date - start_date."
/// ```
#[derive(Debug)]
pub struct DaysFn;

/// [formualizer-docgen:schema:start]
/// Name: DAYS
/// Type: DaysFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: DAYS(arg1: number@scalar, arg2: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for DaysFn {
    func_caps!(PURE, ELEMENTWISE);

    fn name(&self) -> &'static str {
        "DAYS"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static TWO: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::date_serial_scalar(),
                ArgSchema::date_serial_scalar(),
            ]
        });
        &TWO[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let end = coerce_to_date(&args[0], system)?;
        let start = coerce_to_date(&args[1], system)?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(
            (end - start).num_days() as f64,
        )))
    }
}

/// Returns the day count between two dates using a 30/360 convention.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - `method` omitted or `FALSE` uses U.S. (NASD) rules; `TRUE` uses the European 30E/360 method.
/// - U.S. rules as Excel applies them: a start date on the last day of its month becomes the
///   30th; an end date on the 31st becomes the 1st of the next month when the start day is
///   before the 30th, otherwise the 30th. An end date on the 30th or on the last day of
///   February is not adjusted (`DAYS360(DATE(2001,11,24),DATE(2001,11,30))` is 6).
/// - Inputs are coerced to dates by truncating serials to integer days.
/// - Serials are interpreted with the workbook's date system (Excel 1900 or Excel 1904).
///
/// # Examples
/// ```yaml,sandbox
/// title: "U.S. 30/360 method"
/// formula: "=DAYS360(40574, 40602)"
/// expected: 28
/// ```
///
/// ```yaml,sandbox
/// title: "European 30E/360 method"
/// formula: "=DAYS360(40574, 40602, TRUE)"
/// expected: 28
/// ```
///
/// ```yaml,docs
/// related:
///   - DAYS
///   - YEARFRAC
///   - DATEDIF
/// faq:
///   - q: "Why does DAYS360 differ from actual day counts?"
///     a: "DAYS360 applies 30/360 financial conventions, so month-end dates are adjusted by rule instead of using calendar day totals."
/// ```
#[derive(Debug)]
pub struct Days360Fn;

/// [formualizer-docgen:schema:start]
/// Name: DAYS360
/// Type: Days360Fn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: DAYS360(arg1: number@scalar, arg2: number@scalar, arg3...: any@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg3{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for Days360Fn {
    func_caps!(PURE, ELEMENTWISE);

    fn name(&self) -> &'static str {
        "DAYS360"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn variadic(&self) -> bool {
        true
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::date_serial_scalar(),
                ArgSchema::date_serial_scalar(),
                ArgSchema::any(),
            ]
        });
        &SCHEMA[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let start = coerce_to_excel_day(&args[0], system)?;
        let end = coerce_to_excel_day(&args[1], system)?;

        let european = if args.len() >= 3 {
            match args[2].value()?.into_literal() {
                LiteralValue::Boolean(b) => b,
                LiteralValue::Number(n) => n != 0.0,
                LiteralValue::Int(i) => i != 0,
                LiteralValue::Empty => false,
                LiteralValue::Error(e) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                }
                _ => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                        ExcelError::new(ExcelErrorKind::Value),
                    )));
                }
            }
        } else {
            false
        };

        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(
            days_360_between(start, end, european) as f64,
        )))
    }
}

/// Returns the fraction of a year between two dates for a selected day-count basis.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - Supported `basis` values: `0` (US 30/360), `1` (actual/actual), `2` (actual/360), `3` (actual/365), `4` (European 30/360).
/// - The dates are ordered first, so swapping them gives the same positive result.
/// - Basis `0` follows Excel's US 30/360 month-end rules, which differ from `DAYS360`'s:
///   an end day of 31 becomes 30 only when the start day is 30 or 31, and February
///   month-ends are adjusted on the start date (on both dates when both are the last day
///   of February).
/// - Basis `1` divides by 366 or 365 for periods up to a year (366 when the period is in a
///   leap year or covers February 29) and by the average year length otherwise.
/// - Invalid `basis` values return `#NUM!`.
/// - Serial dates are interpreted with the workbook's date system (Excel 1900 or Excel 1904).
///
/// # Examples
/// ```yaml,sandbox
/// title: "Actual/360 convention"
/// formula: "=YEARFRAC(44197, 44378, 2)"
/// expected: 0.5027777778
/// ```
///
/// ```yaml,sandbox
/// title: "Actual/365 convention"
/// formula: "=YEARFRAC(44197, 44378, 3)"
/// expected: 0.4958904110
/// ```
///
/// ```yaml,docs
/// related:
///   - DAYS360
///   - DAYS
///   - DATEDIF
/// faq:
///   - q: "How does the basis argument change YEARFRAC?"
///     a: "Basis selects the day-count convention (actual or 30/360 variants), so the same dates can yield different fractions."
/// ```
#[derive(Debug)]
pub struct YearFracFn;

/// [formualizer-docgen:schema:start]
/// Name: YEARFRAC
/// Type: YearFracFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: YEARFRAC(arg1: number@scalar, arg2: number@scalar, arg3...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for YearFracFn {
    func_caps!(PURE);

    fn name(&self) -> &'static str {
        "YEARFRAC"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn variadic(&self) -> bool {
        true
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::date_serial_scalar(),
                ArgSchema::date_serial_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let start = coerce_to_excel_day(&args[0], system)?;
        let end = coerce_to_excel_day(&args[1], system)?;

        let basis = if args.len() >= 3 {
            match args[2].value()?.into_literal() {
                LiteralValue::Number(n) => n.trunc() as i64,
                LiteralValue::Int(i) => i,
                LiteralValue::Boolean(b) => {
                    if b {
                        1
                    } else {
                        0
                    }
                }
                LiteralValue::Empty => 0,
                LiteralValue::Error(e) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                }
                _ => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                        ExcelError::new(ExcelErrorKind::Value),
                    )));
                }
            }
        } else {
            0
        };

        if !(0..=4).contains(&basis) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Num),
            )));
        }

        if start.serial == end.serial {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(0.0)));
        }

        // Excel orders the dates first, so the result is never negative.
        let (s, e) = if start.serial <= end.serial {
            (start, end)
        } else {
            (end, start)
        };

        let actual_days = (e.serial - s.serial) as f64;
        let frac = match basis {
            0 => yearfrac_us_30_360_days(s, e) as f64 / 360.0,
            1 => actual_days / actual_actual_year_length(s, e),
            2 => actual_days / 360.0,
            3 => actual_days / 365.0,
            4 => {
                let mut days = days_360_between(s, e, true);
                // Excel's 1904 YEARFRAC adjusts February month-ends to day
                // 30. The 1900 variant and DAYS360 keep their usual rule.
                if system == DateSystem::Excel1904 {
                    let adjustment = |date: ExcelDay| {
                        if date.is_last_of_february() {
                            i64::from(30 - date.day)
                        } else {
                            0
                        }
                    };
                    days += adjustment(e) - adjustment(s);
                }
                days as f64 / 360.0
            }
            _ => unreachable!(),
        };

        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(frac)))
    }
}

/// Returns the ISO 8601 week number (`1` to `53`) for a date serial.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - Weeks start on Monday and week 1 is the week containing the first Thursday of the year.
/// - Input serials are truncated to whole dates before evaluation.
/// - Serials are read using the workbook's date system (Excel 1900 or Excel 1904).
///
/// # Examples
/// ```yaml,sandbox
/// title: "ISO week at year start"
/// formula: "=ISOWEEKNUM(45292)"
/// expected: 1
/// ```
///
/// ```yaml,sandbox
/// title: "ISO week crossing year boundary"
/// formula: "=ISOWEEKNUM(42370)"
/// expected: 53
/// ```
///
/// ```yaml,docs
/// related:
///   - WEEKNUM
///   - WEEKDAY
///   - DATE
/// faq:
///   - q: "Can early-January dates return week 52 or 53?"
///     a: "Yes. ISO week numbering can place dates near New Year in the prior ISO week-year."
/// ```
#[derive(Debug)]
pub struct IsoWeekNumFn;

/// [formualizer-docgen:schema:start]
/// Name: ISOWEEKNUM
/// Type: IsoWeekNumFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: ISOWEEKNUM(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for IsoWeekNumFn {
    func_caps!(PURE, ELEMENTWISE);

    fn name(&self) -> &'static str {
        "ISOWEEKNUM"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static ONE: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::date_serial_scalar()]);
        &ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let day = coerce_to_excel_day(&args[0], system)?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
            iso_week_from_serial(system, day.serial)?,
        )))
    }
}

/// Extracts the calendar year from a date serial.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - Fractional time is ignored; only the integer date portion is used.
/// - Input serials are interpreted with the workbook's date system (Excel 1900 or Excel 1904).
/// - Results are Gregorian calendar years.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Extract year from date serial"
/// formula: "=YEAR(44927)"
/// expected: 2023
/// ```
///
/// ```yaml,sandbox
/// title: "Extract year from datetime serial"
/// formula: "=YEAR(45351.75)"
/// expected: 2024
/// ```
///
/// ```yaml,sandbox
/// title: "Extract year from date text"
/// grid:
///   A1: "10/26/1999"
/// formula: "=YEAR(A1)"
/// expected: 1999
/// ```
///
/// ```yaml,docs
/// related:
///   - MONTH
///   - DAY
///   - DATE
/// faq:
///   - q: "Does YEAR use the fractional time part of a serial?"
///     a: "No. YEAR resolves the calendar date and ignores time-of-day fractions."
/// ```
#[derive(Debug)]
pub struct YearFn;

/// [formualizer-docgen:schema:start]
/// Name: YEAR
/// Type: YearFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: YEAR(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for YearFn {
    func_caps!(PURE, ELEMENTWISE);

    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Year)
    }

    fn name(&self) -> &'static str {
        "YEAR"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static ONE: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::date_serial_scalar()]);
        &ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let serial = coerce_to_serial(&args[0], system)?;
        // Serial 0 is "January 0, 1900" and 60 is February 29, 1900.
        let parts = try_serial_to_display_date_parts_for(system, serial)?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
            parts.year as i64,
        )))
    }
}

/// Extracts the month number (`1` to `12`) from a date serial.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - Fractional time is ignored; only the date portion contributes.
/// - Serials are interpreted with the workbook's date system (Excel 1900 or Excel 1904).
/// - The result always uses January=`1` through December=`12`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Extract month from January date"
/// formula: "=MONTH(44927)"
/// expected: 1
/// ```
///
/// ```yaml,sandbox
/// title: "Extract month from leap-day serial"
/// formula: "=MONTH(45351)"
/// expected: 2
/// ```
///
/// ```yaml,docs
/// related:
///   - YEAR
///   - DAY
///   - EOMONTH
/// faq:
///   - q: "Can MONTH return values outside 1 through 12?"
///     a: "No. MONTH always returns an integer from 1 to 12 after serial-to-date conversion."
/// ```
#[derive(Debug)]
pub struct MonthFn;

/// [formualizer-docgen:schema:start]
/// Name: MONTH
/// Type: MonthFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: MONTH(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for MonthFn {
    func_caps!(PURE, ELEMENTWISE);

    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Month)
    }

    fn name(&self) -> &'static str {
        "MONTH"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static ONE: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::date_serial_scalar()]);
        &ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let serial = coerce_to_serial(&args[0], system)?;
        // Serial 0 is "January 0, 1900" and 60 is February 29, 1900.
        let parts = try_serial_to_display_date_parts_for(system, serial)?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
            parts.month as i64,
        )))
    }
}

/// Extracts the day-of-month (`1` to `31`) from a date serial.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - Fractional time is ignored; only the integer serial portion is used.
/// - Serials are interpreted with the workbook's date system (Excel 1900 or Excel 1904).
/// - Output is the day within the month, not day-of-year.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Extract day from first-of-month"
/// formula: "=DAY(44927)"
/// expected: 1
/// ```
///
/// ```yaml,sandbox
/// title: "Extract day from leap date"
/// formula: "=DAY(45351)"
/// expected: 29
/// ```
///
/// ```yaml,docs
/// related:
///   - DATE
///   - MONTH
///   - EOMONTH
/// faq:
///   - q: "Does DAY return day-of-year or day-of-month?"
///     a: "DAY returns the day number within the month (1-31), not the ordinal day of the year."
/// ```
#[derive(Debug)]
pub struct DayFn;

/// [formualizer-docgen:schema:start]
/// Name: DAY
/// Type: DayFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: DAY(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for DayFn {
    func_caps!(PURE, ELEMENTWISE);

    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Day)
    }

    fn name(&self) -> &'static str {
        "DAY"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static ONE: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::date_serial_scalar()]);
        &ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let serial = coerce_to_serial(&args[0], system)?;
        // Serial 0 is "January 0, 1900" and 60 is February 29, 1900.
        let parts = try_serial_to_display_date_parts_for(system, serial)?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
            parts.day as i64,
        )))
    }
}

/// Extracts the hour component (`0` to `23`) from a time or datetime serial.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - For values `>= 1`, only the fractional time part is used.
/// - For values `< 1`, the value is treated directly as a time fraction.
/// - Date-system choice does not affect hour extraction because only the fractional part is used.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Extract hour from noon"
/// formula: "=HOUR(0.5)"
/// expected: 12
/// ```
///
/// ```yaml,sandbox
/// title: "Extract hour from datetime serial"
/// formula: "=HOUR(45351.75)"
/// expected: 18
/// ```
///
/// ```yaml,docs
/// related:
///   - MINUTE
///   - SECOND
///   - TIME
/// faq:
///   - q: "Why is HOUR unchanged across 1900 and 1904 date systems?"
///     a: "HOUR reads only the fractional time component of a serial, so date-system epoch differences do not affect it."
/// ```
#[derive(Debug)]
pub struct HourFn;

/// [formualizer-docgen:schema:start]
/// Name: HOUR
/// Type: HourFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: HOUR(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for HourFn {
    func_caps!(PURE, ELEMENTWISE);

    fn name(&self) -> &'static str {
        "HOUR"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static ONE: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::date_serial_scalar()]);
        &ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let serial = coerce_to_serial(&args[0], system)?;

        // The time of day is rounded to the nearest second first, as for
        // MINUTE and SECOND: 37054.54166666666 is 13:00:00, and a time that
        // rounds to 24:00:00 is hour 0 of the next day.
        let datetime = try_serial_to_datetime_for(system, serial)?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
            datetime.hour() as i64,
        )))
    }
}

/// Extracts the minute component (`0` to `59`) from a time or datetime serial.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - The integer date portion is ignored for minute extraction.
/// - The date portion, when present, is resolved with the workbook's date system.
/// - Time is derived from the fractional serial component.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Extract minute from 15:30:45"
/// formula: "=MINUTE(0.6463541667)"
/// expected: 30
/// ```
///
/// ```yaml,sandbox
/// title: "Extract minute from exact noon"
/// formula: "=MINUTE(0.5)"
/// expected: 0
/// ```
///
/// ```yaml,docs
/// related:
///   - HOUR
///   - SECOND
///   - TIMEVALUE
/// faq:
///   - q: "Does MINUTE round to nearest minute?"
///     a: "No. MINUTE extracts the minute component from the interpreted time value; it does not independently round to minute precision."
/// ```
#[derive(Debug)]
pub struct MinuteFn;

/// [formualizer-docgen:schema:start]
/// Name: MINUTE
/// Type: MinuteFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: MINUTE(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for MinuteFn {
    func_caps!(PURE, ELEMENTWISE);

    fn name(&self) -> &'static str {
        "MINUTE"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static ONE: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::date_serial_scalar()]);
        &ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let serial = coerce_to_serial(&args[0], system)?;

        // Extract time component
        let datetime = try_serial_to_datetime_for(system, serial)?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
            datetime.minute() as i64,
        )))
    }
}

/// Extracts the second component (`0` to `59`) from a time or datetime serial.
///
/// # Remarks
/// - A date argument may be text holding a date or time (`"10/26/1999"`, `"1999-10-26 14:05"`),
///   read as its serial; text that is neither a number nor a date returns `#VALUE!`.
/// - The integer date portion is ignored for second extraction.
/// - The date portion, when present, is resolved with the workbook's date system.
/// - Time is computed from the serial fraction and rounded to whole seconds.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Extract second from 15:30:45"
/// formula: "=SECOND(0.6463541667)"
/// expected: 45
/// ```
///
/// ```yaml,sandbox
/// title: "Extract second from exact noon"
/// formula: "=SECOND(0.5)"
/// expected: 0
/// ```
///
/// ```yaml,docs
/// related:
///   - HOUR
///   - MINUTE
///   - TIMEVALUE
/// faq:
///   - q: "Can SECOND return 60 for leap seconds?"
///     a: "No. SECOND returns values from 0 to 59 based on spreadsheet serial-time interpretation."
/// ```
#[derive(Debug)]
pub struct SecondFn;

/// [formualizer-docgen:schema:start]
/// Name: SECOND
/// Type: SecondFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: SECOND(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for SecondFn {
    func_caps!(PURE, ELEMENTWISE);

    fn name(&self) -> &'static str {
        "SECOND"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static ONE: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::date_serial_scalar()]);
        &ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let system = ctx.date_system();
        let serial = coerce_to_serial(&args[0], system)?;

        // Extract time component
        let datetime = try_serial_to_datetime_for(system, serial)?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
            datetime.second() as i64,
        )))
    }
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(YearFn));
    crate::function_registry::register_builtin(Arc::new(MonthFn));
    crate::function_registry::register_builtin(Arc::new(DayFn));
    crate::function_registry::register_builtin(Arc::new(HourFn));
    crate::function_registry::register_builtin(Arc::new(MinuteFn));
    crate::function_registry::register_builtin(Arc::new(SecondFn));
    crate::function_registry::register_builtin(Arc::new(DaysFn));
    crate::function_registry::register_builtin(Arc::new(Days360Fn));
    crate::function_registry::register_builtin(Arc::new(YearFracFn));
    crate::function_registry::register_builtin(Arc::new(IsoWeekNumFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::{ASTNode, ASTNodeType};
    use std::sync::Arc;

    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    #[test]
    fn test_year_month_day() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(YearFn))
            .with_function(Arc::new(MonthFn))
            .with_function(Arc::new(DayFn));
        let ctx = wb.interpreter();

        // Test with a known date serial number
        // Serial 44927 = 2023-01-01
        let serial = lit(LiteralValue::Number(44927.0));

        let year_fn = ctx.context.get_function("", "YEAR").unwrap();
        let result = year_fn
            .dispatch(
                &[ArgumentHandle::new(&serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Int(2023));

        let month_fn = ctx.context.get_function("", "MONTH").unwrap();
        let result = month_fn
            .dispatch(
                &[ArgumentHandle::new(&serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Int(1));

        let day_fn = ctx.context.get_function("", "DAY").unwrap();
        let result = day_fn
            .dispatch(
                &[ArgumentHandle::new(&serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Int(1));
    }

    #[test]
    fn test_hour_minute_second() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(HourFn))
            .with_function(Arc::new(MinuteFn))
            .with_function(Arc::new(SecondFn));
        let ctx = wb.interpreter();

        // Test with noon (0.5 = 12:00:00)
        let serial = lit(LiteralValue::Number(0.5));

        let hour_fn = ctx.context.get_function("", "HOUR").unwrap();
        let result = hour_fn
            .dispatch(
                &[ArgumentHandle::new(&serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Int(12));

        let minute_fn = ctx.context.get_function("", "MINUTE").unwrap();
        let result = minute_fn
            .dispatch(
                &[ArgumentHandle::new(&serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Int(0));

        let second_fn = ctx.context.get_function("", "SECOND").unwrap();
        let result = second_fn
            .dispatch(
                &[ArgumentHandle::new(&serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Int(0));

        // Test with 15:30:45 = 15.5/24 + 0.75/24/60 = 0.6463541667
        let time_serial = lit(LiteralValue::Number(0.6463541667));

        let hour_result = hour_fn
            .dispatch(
                &[ArgumentHandle::new(&time_serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(hour_result, LiteralValue::Int(15));

        let minute_result = minute_fn
            .dispatch(
                &[ArgumentHandle::new(&time_serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(minute_result, LiteralValue::Int(30));

        let second_result = second_fn
            .dispatch(
                &[ArgumentHandle::new(&time_serial, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(second_result, LiteralValue::Int(45));
    }

    #[test]
    fn test_year_accepts_date_and_datetime_literals() {
        let wb = TestWorkbook::new().with_function(Arc::new(YearFn));
        let ctx = wb.interpreter();
        let year_fn = ctx.context.get_function("", "YEAR").unwrap();

        let date = chrono::NaiveDate::from_ymd_opt(2024, 2, 29).unwrap();
        let date_ast = lit(LiteralValue::Date(date));
        let from_date = year_fn
            .dispatch(
                &[ArgumentHandle::new(&date_ast, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(from_date, LiteralValue::Int(2024));

        let dt = date.and_hms_opt(13, 45, 0).unwrap();
        let dt_ast = lit(LiteralValue::DateTime(dt));
        let from_dt = year_fn
            .dispatch(
                &[ArgumentHandle::new(&dt_ast, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(from_dt, LiteralValue::Int(2024));
    }

    #[test]
    fn test_days_and_days360() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(DaysFn))
            .with_function(Arc::new(Days360Fn));
        let ctx = wb.interpreter();

        let start = chrono::NaiveDate::from_ymd_opt(2021, 2, 1).unwrap();
        let end = chrono::NaiveDate::from_ymd_opt(2021, 3, 15).unwrap();
        let start_ast = lit(LiteralValue::Date(start));
        let end_ast = lit(LiteralValue::Date(end));

        let days_fn = ctx.context.get_function("", "DAYS").unwrap();
        let days = days_fn
            .dispatch(
                &[
                    ArgumentHandle::new(&end_ast, &ctx),
                    ArgumentHandle::new(&start_ast, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(days, LiteralValue::Number(42.0));

        let d360_fn = ctx.context.get_function("", "DAYS360").unwrap();
        let s2 = lit(LiteralValue::Date(
            chrono::NaiveDate::from_ymd_opt(2011, 1, 31).unwrap(),
        ));
        let e2 = lit(LiteralValue::Date(
            chrono::NaiveDate::from_ymd_opt(2011, 2, 28).unwrap(),
        ));
        let us = d360_fn
            .dispatch(
                &[
                    ArgumentHandle::new(&s2, &ctx),
                    ArgumentHandle::new(&e2, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        let eu_flag = lit(LiteralValue::Boolean(true));
        let eu = d360_fn
            .dispatch(
                &[
                    ArgumentHandle::new(&s2, &ctx),
                    ArgumentHandle::new(&e2, &ctx),
                    ArgumentHandle::new(&eu_flag, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        // Excel's US method leaves a February 28 end date alone.
        assert_eq!(us, LiteralValue::Number(28.0));
        assert_eq!(eu, LiteralValue::Number(28.0));
    }

    #[test]
    fn test_yearfrac_and_isoweeknum() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(YearFracFn))
            .with_function(Arc::new(IsoWeekNumFn));
        let ctx = wb.interpreter();

        let start = lit(LiteralValue::Date(
            chrono::NaiveDate::from_ymd_opt(2021, 1, 1).unwrap(),
        ));
        let end = lit(LiteralValue::Date(
            chrono::NaiveDate::from_ymd_opt(2021, 7, 1).unwrap(),
        ));
        let basis2 = lit(LiteralValue::Int(2));

        let yearfrac_fn = ctx.context.get_function("", "YEARFRAC").unwrap();
        let out = yearfrac_fn
            .dispatch(
                &[
                    ArgumentHandle::new(&start, &ctx),
                    ArgumentHandle::new(&end, &ctx),
                    ArgumentHandle::new(&basis2, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();

        match out {
            LiteralValue::Number(v) => assert!((v - (181.0 / 360.0)).abs() < 1e-12),
            other => panic!("expected numeric YEARFRAC, got {other:?}"),
        }

        let iso_fn = ctx.context.get_function("", "ISOWEEKNUM").unwrap();
        let d = lit(LiteralValue::Date(
            chrono::NaiveDate::from_ymd_opt(2016, 1, 1).unwrap(),
        ));
        let iso = iso_fn
            .dispatch(
                &[ArgumentHandle::new(&d, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(iso, LiteralValue::Int(53));
    }

    fn eval_date_part_formula(system: crate::engine::DateSystem, formula: &str) -> LiteralValue {
        use crate::engine::{Engine, EvalConfig};
        use crate::interpreter::Interpreter;
        use formualizer_parse::parser::parse;

        let wb = TestWorkbook::new()
            .with_function(Arc::new(YearFn))
            .with_function(Arc::new(MonthFn))
            .with_function(Arc::new(DayFn));
        let engine = Engine::new(wb, EvalConfig::default().with_date_system(system));
        let interpreter = Interpreter::new(&engine, "Sheet1");
        interpreter
            .evaluate_ast(&parse(formula).expect("formula should parse"))
            .expect("formula should evaluate")
            .into_literal()
    }

    /// The same calendar date is stored 1462 days apart in the two date systems,
    /// but YEAR/MONTH/DAY must report the same calendar fields in both.
    #[test]
    fn year_month_day_follow_workbook_date_system_1900_and_1904() {
        use crate::engine::DateSystem;
        use formualizer_common::date_to_serial_for;

        let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
        assert_eq!(
            date_to_serial_for(DateSystem::Excel1900, &date)
                - date_to_serial_for(DateSystem::Excel1904, &date),
            1462.0
        );

        for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
            let serial = date_to_serial_for(system, &date);
            assert_eq!(
                eval_date_part_formula(system, &format!("=YEAR({serial})")),
                LiteralValue::Int(2024),
                "YEAR({serial}) under {system:?}"
            );
            assert_eq!(
                eval_date_part_formula(system, &format!("=MONTH({serial})")),
                LiteralValue::Int(1),
                "MONTH({serial}) under {system:?}"
            );
            assert_eq!(
                eval_date_part_formula(system, &format!("=DAY({serial})")),
                LiteralValue::Int(15),
                "DAY({serial}) under {system:?}"
            );
        }
    }
}
