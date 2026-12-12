use chrono::{NaiveDate, NaiveTime};
use formualizer_common::{
    DateSystem, ExcelError, ExcelErrorKind, LiteralValue, parse_excel_date_text,
    parse_excel_datetime_text, time_to_fraction,
};

/// Centralized coercion and error policy utilities (Milestone 7).
/// These functions implement invariant, Excel-compatible coercions and
/// numeric sanitization. They should be used by the interpreter, builtins,
/// and evaluation pipelines (map/fold/window) instead of ad-hoc parsing.
/// Strict numeric coercion.
/// - Accepts Number/Int/Boolean/Empty/Date-like serial-bearing variants
/// - Rejects Text (returns #VALUE!)
pub fn to_number_strict(value: &LiteralValue) -> Result<f64, ExcelError> {
    match value {
        LiteralValue::Number(n) => Ok(*n),
        LiteralValue::Int(i) => Ok(*i as f64),
        LiteralValue::Boolean(b) => Ok(if *b { 1.0 } else { 0.0 }),
        LiteralValue::Empty => Ok(0.0),
        // Date/time/duration map to serials
        other if other.as_serial_number().is_some() => Ok(other.as_serial_number().unwrap()),
        LiteralValue::Error(e) => Err(e.clone()),
        _ => Err(ExcelError::new(ExcelErrorKind::Value)
            .with_message("Cannot convert to number (strict)")),
    }
}

/// Lenient numeric coercion.
/// - As strict, but also parses numeric text using ASCII/invariant rules
pub fn to_number_lenient(value: &LiteralValue) -> Result<f64, ExcelError> {
    match value {
        LiteralValue::Text(s) => crate::locale::Locale::invariant()
            .parse_number_invariant(s)
            .ok_or_else(|| {
                ExcelError::new(ExcelErrorKind::Value)
                    .with_message(format!("Cannot convert '{s}' to number"))
            }),
        _ => to_number_strict(value),
    }
}

/// Date or time text as a serial, the way arithmetic, date functions,
/// holiday lists and criteria read a text cell, so `YEAR(A1)` and `A1+0`
/// agree. The text is read uppercased, so that the result does not depend on
/// case: the parser takes only an uppercase ISO `T`, while month names and
/// AM/PM are case-insensitive anyway, and lowercased copies of a cell (as
/// criteria fast paths hold) read alike. So `"1999-10-26t00:00"` is a date,
/// as in Google Sheets.
///
/// Where Excel 2609 errors but Google Sheets reads the text, this follows
/// Sheets (#576): ISO text with a `T` separator (`"1999-10-26T00:00"`) is a
/// date, and a date before the epoch (`"1/1/1899"`) is its negative serial,
/// which the date functions then reject with #NUM! (Excel: #VALUE!).
///
/// Text naming the 1900 date system's fictitious 1900-02-29 is serial 60.
pub(crate) fn date_text_serial(system: DateSystem, text: &str) -> Option<f64> {
    if !text.bytes().any(|b| b.is_ascii_digit()) {
        return None;
    }
    let text = if text.contains('t') {
        std::borrow::Cow::Owned(text.to_ascii_uppercase())
    } else {
        std::borrow::Cow::Borrowed(text)
    };
    formualizer_common::parse_excel_datetime_text_to_serial_for(system, &text)
        .or_else(|| phantom_leap_day_text_serial(system, &text))
}

/// Serial of date text naming the fictitious 1900-02-29 of the 1900 date
/// system (serial 60), plus any time in the text.
///
/// The shared parsers only know real dates, so the text is read again with
/// its year replaced by the leap year 1904: it names the phantom day exactly
/// when that gives 1904-02-29.
pub(crate) fn phantom_leap_day_text_serial(system: DateSystem, text: &str) -> Option<f64> {
    if system != DateSystem::Excel1900 {
        return None;
    }
    let (before, after) = text.split_once("1900")?;
    let is_digit = |c: char| c.is_ascii_digit();
    if before.ends_with(is_digit) || after.starts_with(is_digit) {
        return None;
    }
    let leap_text = format!("{before}1904{after}");
    let datetime = parse_excel_datetime_text(&leap_text)
        .or_else(|| Some(parse_excel_date_text(&leap_text)?.and_time(NaiveTime::MIN)))?;
    (datetime.date() == NaiveDate::from_ymd_opt(1904, 2, 29)?)
        .then(|| 60.0 + time_to_fraction(&datetime.time()))
}

/// Lenient serial coercion for arguments that Excel reads as a date.
///
/// As [`to_number_lenient`], except that date-bearing literals are converted
/// to serials in the workbook's date system, and text that is not a number is
/// parsed as date/time text (`"10/26/1999"`, `"1999-10-27"`), as Excel's date
/// functions do (`YEAR("10/26/1999")` is 1999). The text parse is the one the
/// arithmetic operators use, so `YEAR(A1)` and `A1+0` agree on what a date
/// text cell means.
pub fn to_serial_lenient(value: &LiteralValue, system: DateSystem) -> Result<f64, ExcelError> {
    match value {
        LiteralValue::Date(_)
        | LiteralValue::DateTime(_)
        | LiteralValue::Time(_)
        | LiteralValue::Duration(_) => value.as_serial_number_for(system).ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Value)
                .with_message("Cannot convert to date/time serial")
        }),
        LiteralValue::Text(s) => crate::locale::Locale::invariant()
            .parse_number_invariant(s)
            .or_else(|| date_text_serial(system, s))
            .ok_or_else(|| {
                ExcelError::new(ExcelErrorKind::Value)
                    .with_message(format!("Cannot convert '{s}' to a date serial"))
            }),
        _ => to_number_lenient(value),
    }
}

/// Strict numeric coercion that resolves temporal values in a date system.
///
/// Identical to [`to_number_strict`] except that date-bearing literals are
/// converted to serials using the workbook's date system instead of the
/// implicit Excel-1900 default. Unlike [`to_serial_lenient`] it does **not**
/// parse numeric text, so callers that reject text today keep rejecting it.
///
/// This is the coercion financial builtins want for arguments Excel treats as
/// plain numbers on the sheet: a date cell *is* a number there, so a
/// `Date`/`DateTime`/`Time`/`Duration` literal must become its serial rather
/// than being dropped or rejected.
pub(crate) fn to_serial_strict(
    value: &LiteralValue,
    system: DateSystem,
) -> Result<f64, ExcelError> {
    match value {
        LiteralValue::Date(_)
        | LiteralValue::DateTime(_)
        | LiteralValue::Time(_)
        | LiteralValue::Duration(_) => value.as_serial_number_for(system).ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Value)
                .with_message("Cannot convert to date/time serial")
        }),
        _ => to_number_strict(value),
    }
}

/// Context-aware lenient numeric coercion using locale.
pub fn to_number_lenient_with_locale(
    value: &LiteralValue,
    loc: &crate::locale::Locale,
) -> Result<f64, ExcelError> {
    match value {
        LiteralValue::Text(s) => loc.parse_number_invariant(s).ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Value)
                .with_message(format!("Cannot convert '{s}' to number"))
        }),
        _ => to_number_strict(value),
    }
}

/// Numeric coercion for arithmetic operators.
///
/// This deliberately extends only the operator boundary: numeric text is
/// parsed first using the engine's invariant locale, then date/time text is
/// parsed by `formualizer-common` and encoded in the workbook's date system.
/// Aggregate arguments, comparisons, criteria, and functions such as `N`
/// continue to use their existing coercion policies.
pub(crate) fn to_arithmetic_number_with_locale(
    value: &LiteralValue,
    loc: &crate::locale::Locale,
    system: DateSystem,
) -> Result<f64, ExcelError> {
    match value {
        LiteralValue::Text(s) => loc
            .parse_formatted_number(s)
            .or_else(|| date_text_serial(system, s))
            .ok_or_else(|| {
                ExcelError::new(ExcelErrorKind::Value)
                    .with_message(format!("Cannot convert '{s}' to arithmetic operand"))
            }),
        LiteralValue::Date(_)
        | LiteralValue::DateTime(_)
        | LiteralValue::Time(_)
        | LiteralValue::Duration(_) => value.as_serial_number_for(system).ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Value)
                .with_message("Cannot convert date/time to arithmetic operand")
        }),
        _ => to_number_strict(value),
    }
}

/// Logical coercion.
/// - Accepts Boolean
/// - Numbers: nonzero → true, zero → false
/// - Text: "TRUE"/"FALSE" (ASCII case-insensitive)
pub fn to_logical(value: &LiteralValue) -> Result<bool, ExcelError> {
    match value {
        LiteralValue::Boolean(b) => Ok(*b),
        LiteralValue::Number(n) => Ok(*n != 0.0),
        LiteralValue::Int(i) => Ok(*i != 0),
        LiteralValue::Text(s) => match s.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(ExcelError::new(ExcelErrorKind::Value)
                .with_message("Cannot convert text to logical")),
        },
        LiteralValue::Empty => Ok(false),
        LiteralValue::Error(e) => Err(e.clone()),
        _ => Err(ExcelError::new(ExcelErrorKind::Value).with_message("Cannot convert to logical")),
    }
}

/// A number as Excel writes it into text: rounded to 15 significant digits,
/// so `0.1+0.2` is `0.3`, not `0.30000000000000004`. Magnitudes from `1E+20`
/// up and from `1E-19` down are written in scientific notation.
pub(crate) fn number_to_text(n: f64) -> String {
    if !n.is_finite() {
        return n.to_string();
    }
    if n == 0.0 {
        return "0".to_string();
    }
    if n.abs() < 1e15 && n.fract() == 0.0 {
        return (n as i64).to_string();
    }
    let (mut coefficient, mut exponent) =
        crate::builtins::math::numeric::fifteen_digit_view(n.abs(), true);
    while coefficient % 10 == 0 {
        coefficient /= 10;
        exponent += 1;
    }
    let digits = coefficient.to_string();
    let scientific_exponent = digits.len() as i64 + exponent - 1;
    // Excel preserves decimal notation through 20 integer digits and down to
    // 18 leading zeros after the point: 1E+19 and 1E-18 are written out,
    // 1E+20 and 1E-19 are not.
    if !(-18..20).contains(&scientific_exponent) {
        let (leading, trailing) = digits.split_at(1);
        let sign = if n < 0.0 { "-" } else { "" };
        let point = if trailing.is_empty() { "" } else { "." };
        let exponent_sign = if scientific_exponent < 0 { '-' } else { '+' };
        let magnitude = scientific_exponent.unsigned_abs();
        return format!("{sign}{leading}{point}{trailing}E{exponent_sign}{magnitude}");
    }
    let mut out = String::with_capacity(digits.len() + exponent.unsigned_abs() as usize + 3);
    if n < 0.0 {
        out.push('-');
    }
    if exponent >= 0 {
        out.push_str(&digits);
        out.extend(std::iter::repeat_n('0', exponent as usize));
    } else {
        let point = digits.len() as i64 + exponent;
        if point > 0 {
            out.push_str(&digits[..point as usize]);
            out.push('.');
            out.push_str(&digits[point as usize..]);
        } else {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-point) as usize));
            out.push_str(&digits);
        }
    }
    out
}

/// Invariant textification for comparisons/concatenation.
pub fn to_text_invariant(value: &LiteralValue) -> String {
    match value {
        LiteralValue::Text(s) => s.clone(),
        LiteralValue::Number(n) => number_to_text(*n),
        LiteralValue::Int(i) => i.to_string(),
        LiteralValue::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.into(),
        LiteralValue::Error(e) => e.to_string(),
        LiteralValue::Empty => "".into(),
        // Dates/times/durations are stored as serial numbers in spreadsheet engines.
        // Use invariant numeric serialization so downstream consumers (e.g., criteria strings
        // like ">="&A1) parse consistently.
        LiteralValue::Date(_)
        | LiteralValue::DateTime(_)
        | LiteralValue::Time(_)
        | LiteralValue::Duration(_) => value.as_serial_number().unwrap_or(0.0).to_string(),
        other => format!("{other:?}"),
    }
}

/// Numeric sanitization: NaN/Inf → #NUM!, `-0.0` → `+0.0` (Excel never exposes negative zero).
pub fn sanitize_numeric(n: f64) -> Result<f64, ExcelError> {
    if n.is_nan() || n.is_infinite() {
        return Err(ExcelError::new_num());
    }
    Ok(if n == 0.0 { 0.0 } else { n })
}

/// Coerce to Excel serial (date/time/duration) or error.
pub fn to_datetime_serial(value: &LiteralValue) -> Result<f64, ExcelError> {
    match value.as_serial_number() {
        Some(n) => Ok(n),
        None => Err(ExcelError::new(ExcelErrorKind::Value)
            .with_message("Cannot convert to date/time serial")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn number_to_text_uses_15_significant_digits() {
        assert_eq!(number_to_text(0.1 + 0.2), "0.3");
        assert_eq!(number_to_text(1.1 * 1.1), "1.21");
        assert_eq!(number_to_text(1.0 / 3.0), "0.333333333333333");
        assert_eq!(number_to_text(5.0), "5");
        assert_eq!(number_to_text(-2.5), "-2.5");
    }

    #[test]
    fn number_to_text_edge_values() {
        assert_eq!(number_to_text(-0.0), "0");
        assert_eq!(number_to_text(1e20), "1E+20");
        assert_eq!(number_to_text(f64::MAX), "1.79769313486232E+308");
        assert_eq!(number_to_text(f64::MIN), "-1.79769313486232E+308");
    }

    #[test]
    fn number_to_text_writes_small_magnitudes_in_scientific_notation() {
        // Excel writes 1E-18 in decimal and 1E-19 in scientific notation.
        assert_eq!(number_to_text(1e-15), "0.000000000000001");
        assert_eq!(number_to_text(-1e-15), "-0.000000000000001");
        assert_eq!(number_to_text(1e-18), "0.000000000000000001");
        assert_eq!(number_to_text(1e-19), "1E-19");
        assert_eq!(number_to_text(-1e-19), "-1E-19");
        assert_eq!(number_to_text(1e-20), "1E-20");
        assert_eq!(number_to_text(1.23456789012345e-19), "1.23456789012345E-19");
        assert_eq!(number_to_text(1.5e-19), "1.5E-19");
        assert_eq!(number_to_text(1.0 / 3.0 * 1e-20), "3.33333333333333E-21");
        assert_eq!(number_to_text(1e-300), "1E-300");
        assert_eq!(number_to_text(f64::MIN_POSITIVE), "2.2250738585072E-308");
        // The decision follows the 15-digit rounding.
        assert_eq!(
            number_to_text(9.999999999999999e-19),
            "0.000000000000000001"
        );
    }

    #[test]
    fn number_lenient_parses_text_and_booleans() {
        assert_eq!(
            to_number_lenient(&LiteralValue::Text(" 42 ".into())).unwrap(),
            42.0
        );
        assert_eq!(
            to_number_lenient(&LiteralValue::Boolean(true)).unwrap(),
            1.0
        );
        assert_eq!(to_number_lenient(&LiteralValue::Empty).unwrap(), 0.0);
    }

    #[test]
    fn number_lenient_parses_percent_text() {
        assert_eq!(
            to_number_lenient(&LiteralValue::Text("90%".into())).unwrap(),
            0.9
        );
        assert_eq!(
            to_number_lenient(&LiteralValue::Text(" 90.5% ".into())).unwrap(),
            0.905
        );
        assert!(to_number_lenient(&LiteralValue::Text("abc%".into())).is_err());
    }

    #[test]
    fn number_strict_rejects_text() {
        assert!(to_number_strict(&LiteralValue::Text("1".into())).is_err());
    }

    #[test]
    fn logical_from_number_and_text() {
        assert!(to_logical(&LiteralValue::Int(5)).unwrap());
        assert!(!to_logical(&LiteralValue::Number(0.0)).unwrap());
        assert!(to_logical(&LiteralValue::Text("TRUE".into())).unwrap());
        assert!(to_logical(&LiteralValue::Text("true".into())).unwrap());
        assert!(to_logical(&LiteralValue::Text(" True ".into())).is_err());
    }

    #[test]
    fn sanitize_numeric_nan_inf() {
        assert!(sanitize_numeric(f64::NAN).is_err());
        assert!(sanitize_numeric(f64::INFINITY).is_err());
        assert_eq!(sanitize_numeric(1.5).unwrap(), 1.5);
    }
}
