use super::{super::utils::ARG_ANY_ONE, scalar_text_value};
use crate::args::ArgSchema;
use crate::function::Function;
use crate::traits::{ArgumentHandle, FunctionContext};
use chrono::{Datelike, NaiveTime};
use formualizer_common::{
    DateSystem, ExcelError, ExcelErrorKind, LiteralValue, parse_excel_date_text,
    parse_excel_datetime_text, parse_excel_datetime_text_to_serial_for, time_to_fraction,
};
use formualizer_macros::func_caps;

fn scalar_like_value(arg: &ArgumentHandle<'_, '_>) -> Result<LiteralValue, ExcelError> {
    Ok(match arg.value()? {
        crate::traits::CalcValue::Scalar(v) | crate::traits::CalcValue::AnnotatedScalar(v, _) => v,
        crate::traits::CalcValue::Range(rv) => rv.get_cell(0, 0),
        crate::traits::CalcValue::Callable(_) => LiteralValue::Error(
            ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
        ),
    })
}

fn to_text<'a, 'b>(a: &ArgumentHandle<'a, 'b>) -> Result<String, ExcelError> {
    let v = scalar_text_value(a)?;
    Ok(match v {
        LiteralValue::Text(s) => s,
        LiteralValue::Empty => String::new(),
        LiteralValue::Boolean(b) => {
            if b {
                "TRUE".into()
            } else {
                "FALSE".into()
            }
        }
        LiteralValue::Int(i) => i.to_string(),
        LiteralValue::Number(f) => crate::coercion::number_to_text(f),
        LiteralValue::Error(e) => return Err(e),
        other => other.to_string(),
    })
}

/// Serial of date text naming the fictitious 1900-02-29 of the 1900 date
/// system (serial 60), with an optional time.
///
/// The shared parsers only know real dates, so the text is read again with
/// its year replaced by the leap year 1904: it names the phantom day exactly
/// when that gives 1904-02-29.
fn phantom_leap_day_serial(system: DateSystem, text: &str) -> Option<f64> {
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
    ((datetime.year(), datetime.month(), datetime.day()) == (1904, 2, 29))
        .then(|| 60.0 + time_to_fraction(&datetime.time()))
}

// VALUE(text) - parse number
#[derive(Debug)]
pub struct ValueFn;
/// Converts text that represents a number into a numeric value.
///
/// # Remarks
/// - Parsing uses locale-aware invariant number parsing from the function context.
/// - Date and time text becomes its serial (`VALUE("12/31/00")` is 36891; two-digit years 00-29 are 2000-2029, 30-99 are 1930-1999).
/// - Other non-numeric text, and `NaN`/`inf` spellings, return `#VALUE!`.
/// - Booleans and numbers are first coerced to text, then parsed.
/// - Errors are propagated unchanged.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Parse decimal text"
/// formula: '=VALUE("12.5")'
/// expected: 12.5
/// ```
///
/// ```yaml,sandbox
/// title: "Invalid numeric text"
/// formula: '=VALUE("abc")'
/// expected: "#VALUE!"
/// ```
///
/// ```yaml,docs
/// related:
///   - TEXT
///   - N
///   - ISNUMBER
/// faq:
///   - q: "Does VALUE coerce arbitrary text like TRUE/FALSE?"
///     a: "VALUE parses numeric, date and time text only; other strings return #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: VALUE
/// Type: ValueFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: VALUE(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for ValueFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "VALUE"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        // An empty cell is 0 (`VALUE(A1)` with A1 empty); empty text is not a
        // number (`VALUE("")` is #VALUE!).
        if matches!(scalar_text_value(&args[0])?, LiteralValue::Empty) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(0.0)));
        }
        let s = to_text(&args[0])?;
        // Text in a date or time format is a number too (`VALUE("12/31/00")`
        // is 36891).
        let system = ctx.date_system();
        let Some(n) = ctx
            .locale()
            .parse_formatted_number(&s)
            .or_else(|| parse_excel_datetime_text_to_serial_for(system, &s))
            .or_else(|| phantom_leap_day_serial(system, &s))
        else {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        };
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(n)))
    }
}

/// Converts locale-delimited text to a number.
///
/// Parses text using explicit decimal and group separators, independent of the
/// workbook's invariant locale.
///
/// # Remarks
/// - The decimal separator defaults to `.`.
/// - The group separator defaults to `,`.
/// - Percent suffixes are supported and scale the result by 100 per suffix.
///
/// ```yaml,sandbox
/// title: "Parse with explicit separators"
/// formula: '=NUMBERVALUE("1.234,56",",",".")'
/// expected: 1234.56
/// ```
///
/// ```yaml,sandbox
/// title: "Parse percent suffix"
/// formula: '=NUMBERVALUE("12.5%")'
/// expected: 0.125
/// ```
///
/// ```yaml,docs
/// related:
///   - VALUE
///   - TEXT
///   - DOLLAR
/// faq:
///   - q: "Does NUMBERVALUE use the global locale?"
///     a: "No. Decimal and group separators are passed explicitly as arguments."
/// ```
#[derive(Debug)]
pub struct NumberValueFn;

/// [formualizer-docgen:schema:start]
/// Name: NUMBERVALUE
/// Type: NumberValueFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: NUMBERVALUE(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for NumberValueFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "NUMBERVALUE"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.is_empty() || args.len() > 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let text = to_text(&args[0])?.replace(' ', "");
        let decimal = args.get(1).filter(|arg| !arg.is_omitted());
        let group = args.get(2).filter(|arg| !arg.is_omitted());
        let decimal_text = decimal.map(to_text).transpose()?;
        let group_text = group.map(to_text).transpose()?;
        let decimal = decimal_text.as_deref().unwrap_or(".").chars().next();
        let group = match group_text.as_deref() {
            Some(text) => text.chars().next(),
            None => Some(',').filter(|c| Some(*c) != decimal),
        };
        let invalid =
            || crate::traits::CalcValue::Scalar(LiteralValue::Error(ExcelError::new_value()));
        let Some(decimal) = decimal.filter(|c| Some(*c) != group) else {
            return Ok(invalid());
        };

        let text = text.trim();
        if text.is_empty() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(0.0)));
        }
        let number = text.trim_end_matches('%');
        let percent_count = text.len() - number.len();
        let integral_end = number.find([decimal, 'e', 'E']).unwrap_or(number.len());
        let (integral, fractional) = number.split_at(integral_end);
        if group.is_some_and(|c| fractional.contains(c))
            || (decimal != '.' && number.contains('.') && group != Some('.'))
        {
            return Ok(invalid());
        }
        let mut normalized = match group {
            Some(group) => integral.replace(group, ""),
            None => integral.to_owned(),
        };
        normalized.push_str(&fractional.replace(decimal, "."));
        let Some(mut n) = normalized.parse::<f64>().ok().filter(|n| n.is_finite()) else {
            return Ok(invalid());
        };
        for _ in 0..percent_count {
            n /= 100.0;
        }
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(n)))
    }
}

/// Final TEXT support outcome, independent of its preserved computed value.
/// Parser rejection is distinct from an unresolved coercion or legacy renderer.
enum TextOutcome {
    Covered(LiteralValue),
    Invalid,
    Unverified {
        value: LiteralValue,
        mode: &'static str,
    },
}

impl TextOutcome {
    fn finish<'ctx>(self, ctx: &dyn FunctionContext<'ctx>) -> crate::traits::CalcValue<'ctx> {
        let value = match self {
            Self::Covered(value) => value,
            Self::Invalid => LiteralValue::Error(ExcelError::new_value()),
            Self::Unverified { value, mode } => {
                ctx.report_unavailable_operation(
                    crate::operation_diagnostics::UnavailableOperation::UnverifiedFunctionMode {
                        name: "TEXT".into(),
                        mode,
                    },
                );
                value
            }
        };
        crate::traits::CalcValue::Scalar(value)
    }
}

// TEXT(value, format_text): number formats in `number_format`, limited dates and times
#[derive(Debug)]
pub struct TextFn;
/// Formats a value as text using a format pattern.
///
/// Number, date and time formats are rendered like Excel (en-US).
///
/// # Remarks
/// - Requires exactly two arguments: value and format text.
/// - Numeric, date and time text is parsed before formatting. Text that is *clearly*
///   non-numeric (no digits) passes through when a fourth section is absent.
///   Digit-bearing text outside the supported numeric and date formats returns `#VALUE!`.
/// - Error inputs are propagated unchanged.
/// - Number formats support `0` and `#` placeholders, the decimal point, thousands
///   grouping, trailing-comma scaling, `%`, quoted, escaped or bare literal text, colour
///   tags and up to three `;` sections (positive, negative, zero). Digits are rounded half
///   away from zero on the 15-significant-digit value, as `ROUND` does.
/// - Excel's `#VALUE!` cases are reproduced: a result longer than 255 characters, and a
///   date, time or exponent letter (`b d e g h m n s y`) left unquoted beside a digit
///   placeholder, such as `=TEXT(5,"0 kg")`.
/// - Date and time codes: `d`, `dd`, `ddd`, `dddd`, `m` to `mmmmm`, `yy`, `yyyy`, `h`,
///   `hh`, `m`/`mm` as minutes (after `h` or before `s`), `s`, `ss`, `ss.00`, `AM/PM`,
///   `A/P` and elapsed `[h]`, `[m]`, `[s]`. The value is rounded to the shown seconds
///   precision before it is split, so `23:59:59.6` is the next day's `00:00:00`;
///   minutes are not rounded on their own (`h:mm` of `10:29:45` is `10:29`). A negative
///   value or one past 9999-12-31 is `#VALUE!`.
/// - Numeric sections support scientific notation, variable-denominator fractions and
///   conditions. The fourth section can insert text with `@`.
/// - Fill and padding codes, era years and system date tags keep a simplified rendering.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Fixed decimal formatting"
/// formula: '=TEXT(12.3, "0.00")'
/// expected: "12.30"
/// ```
///
/// ```yaml,sandbox
/// title: "Percent formatting"
/// formula: '=TEXT(0.256, "0%")'
/// expected: "26%"
/// ```
///
/// ```yaml,sandbox
/// title: "Weekday name"
/// formula: '=TEXT(45306, "dddd")'
/// expected: "Monday"
/// ```
///
/// ```yaml,docs
/// related:
///   - VALUE
///   - FIXED
///   - DOLLAR
/// faq:
///   - q: "How complete is format_text support?"
///     a: "Number formats built from 0, #, the decimal point, grouping, %, literals and sections follow Excel. Date and time codes follow Excel too. Scientific, fraction and conditional number sections are supported."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: TEXT
/// Type: TextFn
/// Min args: 2
/// Max args: 1
/// Variadic: false
/// Signature: TEXT(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for TextFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "TEXT"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() != 2 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let val = scalar_like_value(&args[0])?;
        if let LiteralValue::Error(e) = val {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        let fmt = to_text(&args[1])?;
        if fmt.is_empty() {
            // An empty format is an empty literal section, which still shows
            // a negative number's minus sign (`TEXT(-5,"")` is `-`).
            let negative = match val {
                LiteralValue::Number(n) => n < 0.0,
                LiteralValue::Int(i) => i < 0,
                _ => false,
            };
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(
                if negative { "-".into() } else { String::new() },
            )));
        }
        let num = match val {
            LiteralValue::Number(f) if args[0].is_numeric_literal() => entered_number(f),
            LiteralValue::Number(f) => f,
            LiteralValue::Int(i) => i as f64,
            LiteralValue::Text(t) => {
                use super::number_format::{Fallback, format_number, format_text_section};

                match format_text_section(&t, &fmt) {
                    Ok(Some(text)) => {
                        return Ok(TextOutcome::Covered(LiteralValue::Text(text)).finish(ctx));
                    }
                    Err(Fallback::Invalid) => return Ok(TextOutcome::Invalid.finish(ctx)),
                    _ => {}
                }
                match ctx.locale().parse_number_invariant(&t).or_else(|| {
                    formualizer_common::parse_excel_datetime_text_to_serial_for(
                        ctx.date_system(),
                        &t,
                    )
                }) {
                    Some(n) => n,
                    None if t.chars().any(|c| c.is_ascii_digit()) => {
                        return Ok(TextOutcome::Unverified {
                            value: LiteralValue::Error(ExcelError::new_value()),
                            mode: "input_coercion",
                        }
                        .finish(ctx));
                    }
                    None => {
                        let value = LiteralValue::Text(t);
                        let outcome = match format_number(0.0, &fmt) {
                            Ok(_) => TextOutcome::Covered(value),
                            Err(_) => TextOutcome::Unverified {
                                value,
                                mode: "final_format_heuristic",
                            },
                        };
                        return Ok(outcome.finish(ctx));
                    }
                }
            }
            LiteralValue::Boolean(b) => {
                if b {
                    1.0
                } else {
                    0.0
                }
            }
            LiteralValue::Empty => 0.0,
            LiteralValue::Error(e) => {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
            }
            _ => 0.0,
        };
        Ok(format_text_number(ctx.date_system(), num, &fmt).finish(ctx))
    }
}

/// Excel discards digits after the fifteenth in an entered number. Calculated
/// values instead use the rounded decimal view inside the renderer.
fn entered_number(value: f64) -> f64 {
    if !value.is_finite() || value == 0.0 {
        return value;
    }
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific notation");
    let digits = mantissa.replace('.', "");
    if digits.len() <= 15 {
        return value;
    }
    let exponent = exponent.parse::<i32>().expect("decimal exponent") - 14;
    format!("{}e{exponent}", &digits[..15])
        .parse::<f64>()
        .expect("truncated decimal")
        .copysign(value)
}

fn format_text_number(system: crate::engine::DateSystem, num: f64, fmt: &str) -> TextOutcome {
    match super::number_format::format_number(num, fmt) {
        Ok(text) => {
            return TextOutcome::Covered(LiteralValue::Text(text));
        }
        Err(super::number_format::Fallback::Invalid) => {
            return TextOutcome::Invalid;
        }
        Err(super::number_format::Fallback::Unsupported) => {}
    }
    match super::date_format::format_datetime_outcome(system, num, fmt) {
        Ok(super::date_format::DateFormatOutcome::Covered(text)) => {
            return TextOutcome::Covered(LiteralValue::Text(text));
        }
        Ok(super::date_format::DateFormatOutcome::UnverifiedConditionalInvalid) => {
            return TextOutcome::Unverified {
                value: LiteralValue::Error(ExcelError::new_value()),
                mode: "conditional_routing",
            };
        }
        Ok(super::date_format::DateFormatOutcome::UnverifiedConditionalRouting(text)) => {
            return TextOutcome::Unverified {
                value: LiteralValue::Text(text),
                mode: "conditional_routing",
            };
        }
        Ok(super::date_format::DateFormatOutcome::UnverifiedLocale(text)) => {
            return TextOutcome::Unverified {
                value: LiteralValue::Text(text),
                mode: "locale_format",
            };
        }
        Err(super::number_format::Fallback::Invalid) => {
            return TextOutcome::Invalid;
        }
        // The less common number and date codes keep the previous
        // rendering below.
        Err(super::number_format::Fallback::Unsupported) => {}
    }
    let out = if fmt.contains('%') {
        format_percent(num)
    } else if fmt.contains('#') && fmt.contains(',') {
        // Handle formats like #,##0 or #,##0.00
        format_with_thousands(num, fmt)
    } else if fmt.contains("0.00") {
        format!("{num:.2}")
    } else if fmt.contains("0") {
        if fmt.contains(".00") {
            format!("{num:.2}")
        } else {
            format_number_basic(num)
        }
    } else {
        // Date-token parsing is intentionally limited here; conversion still
        // follows the workbook's shared Excel serial semantics.
        if fmt.contains("yyyy") || fmt.contains("dd") || fmt.contains("mm") {
            match format_serial_date(system, num, fmt) {
                Ok(text) => text,
                Err(_) => {
                    return TextOutcome::Unverified {
                        value: LiteralValue::Error(ExcelError::new_value()),
                        mode: "final_format_heuristic",
                    };
                }
            }
        } else {
            num.to_string()
        }
    };
    TextOutcome::Unverified {
        value: LiteralValue::Text(out),
        mode: "final_format_heuristic",
    }
}

fn format_percent(n: f64) -> String {
    format!("{:.0}%", n * 100.0)
}
fn format_number_basic(n: f64) -> String {
    if n.fract() == 0.0 {
        format!("{n:.0}")
    } else {
        n.to_string()
    }
}

fn format_with_thousands(n: f64, fmt: &str) -> String {
    // Determine decimal places from format
    let decimal_places = if fmt.contains(".00") {
        2
    } else if fmt.contains(".0") {
        1
    } else {
        0
    };

    let abs_n = n.abs();
    let formatted = if decimal_places > 0 {
        format!("{:.prec$}", abs_n, prec = decimal_places)
    } else {
        format!("{:.0}", abs_n)
    };

    // Split into integer and decimal parts
    let parts: Vec<&str> = formatted.split('.').collect();
    let int_part = parts[0];
    let dec_part = parts.get(1);

    // Add thousands separators to integer part
    let int_with_commas: String = int_part
        .chars()
        .rev()
        .enumerate()
        .flat_map(|(i, c)| {
            if i > 0 && i % 3 == 0 {
                vec![',', c]
            } else {
                vec![c]
            }
        })
        .collect::<String>()
        .chars()
        .rev()
        .collect();

    // Combine with decimal part
    let result = if let Some(dec) = dec_part {
        format!("{}.{}", int_with_commas, dec)
    } else {
        int_with_commas
    };

    // Handle negative numbers
    if n < 0.0 {
        format!("-{}", result)
    } else {
        result
    }
}

fn format_serial_date(
    system: crate::engine::DateSystem,
    n: f64,
    fmt: &str,
) -> Result<String, ExcelError> {
    use formualizer_common::try_serial_to_display_date_parts_for;

    let mut out = fmt.to_string();

    // Resolve the already-supported time token before `mm` is interpreted as
    // the month token. Minute rounding can advance the displayed calendar day.
    let (display_serial, rounded_minutes) = if out.contains("hh:mm") {
        let total_minutes = (n.fract() * 1_440.0).round() as i64;
        if total_minutes == 1_440 {
            (n.trunc() + 1.0, Some(0))
        } else {
            (n, Some(total_minutes))
        }
    } else {
        (n, None)
    };
    let parts = try_serial_to_display_date_parts_for(system, display_serial)?;

    if let Some(total_minutes) = rounded_minutes {
        let hours = total_minutes / 60;
        let minutes = total_minutes % 60;
        out = out.replace("hh:mm", &format!("{hours:02}:{minutes:02}"));
    }

    out = out.replace("yyyy", &format!("{:04}", parts.year));
    out = out.replace("mm", &format!("{:02}", parts.month));
    out = out.replace("dd", &format!("{:02}", parts.day));
    Ok(out)
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(ValueFn));
    crate::function_registry::register_builtin(Arc::new(NumberValueFn));
    crate::function_registry::register_builtin(Arc::new(TextFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_common::{ExcelErrorKind, LiteralValue};
    use formualizer_parse::parser::{ASTNode, ASTNodeType};
    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }
    #[test]
    fn value_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(ValueFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "VALUE").unwrap();
        let s = lit(LiteralValue::Text("12.5".into()));
        let out = f
            .dispatch(
                &[ArgumentHandle::new(&s, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(out, LiteralValue::Number(12.5));
    }

    #[test]
    fn value_of_an_empty_cell_is_zero_but_empty_text_is_not_a_number() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(ValueFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "VALUE").unwrap();
        let value = |v: LiteralValue| {
            let node = lit(v);
            f.dispatch(
                &[ArgumentHandle::new(&node, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal()
        };
        assert_eq!(value(LiteralValue::Empty), LiteralValue::Number(0.0));
        assert!(matches!(
            value(LiteralValue::Text(String::new())),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value
        ));
    }

    #[test]
    fn value_percent_text() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(ValueFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "VALUE").unwrap();
        let s = lit(LiteralValue::Text("90%".into()));
        let out = f
            .dispatch(
                &[ArgumentHandle::new(&s, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(out, LiteralValue::Number(0.9));
    }

    #[test]
    fn numbervalue_supports_explicit_separators_and_percent() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(NumberValueFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "NUMBERVALUE").unwrap();
        let text = lit(LiteralValue::Text(" 1.234,50%% ".into()));
        let dec = lit(LiteralValue::Text(",".into()));
        let grp = lit(LiteralValue::Text(".".into()));
        let out = f
            .dispatch(
                &[
                    ArgumentHandle::new(&text, &ctx),
                    ArgumentHandle::new(&dec, &ctx),
                    ArgumentHandle::new(&grp, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(out, LiteralValue::Number(0.12345));
    }

    #[test]
    fn numbervalue_rejects_bad_separators_and_multiple_decimals() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(NumberValueFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "NUMBERVALUE").unwrap();
        let text = lit(LiteralValue::Text("1.2.3".into()));
        let out = f
            .dispatch(
                &[ArgumentHandle::new(&text, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert!(matches!(out, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value));

        let sep = lit(LiteralValue::Text(".".into()));
        let out = f
            .dispatch(
                &[
                    ArgumentHandle::new(&lit(LiteralValue::Text("1.2".into())), &ctx),
                    ArgumentHandle::new(&sep, &ctx),
                    ArgumentHandle::new(&sep, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert!(matches!(out, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value));
    }

    #[test]
    fn text_basic_number() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(TextFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "TEXT").unwrap();
        let n = lit(LiteralValue::Number(12.34));
        let fmt = lit(LiteralValue::Text("0.00".into()));
        let out = f
            .dispatch(
                &[
                    ArgumentHandle::new(&n, &ctx),
                    ArgumentHandle::new(&fmt, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(out, LiteralValue::Text("12.34".into()));
    }

    #[test]
    fn text_clearly_non_numeric_text_passes_through() {
        // Excel returns the text argument unchanged when it is *clearly* not a
        // number (no digits): =TEXT("abc","00") -> "abc" (not #VALUE!). A numeric
        // format does not coerce arbitrary letters.
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(TextFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "TEXT").unwrap();
        for input in ["abc", "N/A", "hello world"] {
            let v = lit(LiteralValue::Text(input.into()));
            let fmt = lit(LiteralValue::Text("00".into()));
            let out = f
                .dispatch(
                    &[
                        ArgumentHandle::new(&v, &ctx),
                        ArgumentHandle::new(&fmt, &ctx),
                    ],
                    &ctx.function_context(None),
                )
                .unwrap()
                .into_literal();
            assert_eq!(
                out,
                LiteralValue::Text(input.into()),
                "TEXT({input:?},\"00\")"
            );
        }
    }

    #[test]
    fn text_digit_bearing_text_still_errors() {
        // Text that contains digits may be a number/date/currency/fraction that
        // Excel would coerce and format. Until a shared TEXT/VALUE coercion exists
        // we keep returning #VALUE! rather than passing it through unformatted,
        // and we must not change the locale-ambiguous "1.234,56" case.
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(TextFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "TEXT").unwrap();
        for input in ["3-1", "10-", "1.234,56", "$5", "1/2"] {
            let v = lit(LiteralValue::Text(input.into()));
            let fmt = lit(LiteralValue::Text("00".into()));
            let out = f
                .dispatch(
                    &[
                        ArgumentHandle::new(&v, &ctx),
                        ArgumentHandle::new(&fmt, &ctx),
                    ],
                    &ctx.function_context(None),
                )
                .unwrap()
                .into_literal();
            match out {
                LiteralValue::Error(e) => {
                    assert_eq!(e.to_string(), "#VALUE!", "TEXT({input:?},\"00\")")
                }
                other => panic!("expected #VALUE! for TEXT({input:?},\"00\"), got {other:?}"),
            }
        }
    }
}
