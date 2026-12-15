//! Extended text functions: CLEAN, UNICHAR, UNICODE, TEXTBEFORE, TEXTAFTER, TEXTSPLIT, DOLLAR, FIXED

use super::{
    super::utils::{ARG_ANY_ONE, coerce_num},
    delimiter_texts, delimiters_value, first_element, scalar_text_value, value_text,
};
use crate::args::{ArgSchema, ShapeKind};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ArgKind, CoercionPolicy, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;

/// Largest number of decimals FIXED and DOLLAR accept (either sign), as in Excel.
const MAX_FORMAT_DECIMALS: i32 = 127;

fn scalar_like_value(arg: &ArgumentHandle<'_, '_>) -> Result<LiteralValue, ExcelError> {
    Ok(match arg.value()? {
        CalcValue::Scalar(LiteralValue::Array(rows))
        | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => first_element(rows),
        CalcValue::Scalar(v) | CalcValue::AnnotatedScalar(v, _) => v,
        CalcValue::Range(rv) => rv.get_cell(0, 0),
        CalcValue::Callable(_) => LiteralValue::Error(
            ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
        ),
    })
}

// ============================================================================
// CLEAN - Remove non-printable characters (ASCII 0-31)
// ============================================================================

#[derive(Debug)]
pub struct CleanFn;
/// Removes non-printable ASCII control characters from text.
///
/// # Remarks
/// - Characters with codes `0..31` are removed.
/// - Printable whitespace like regular spaces is preserved.
/// - Non-text inputs are coerced to text before cleaning.
/// - Errors are propagated unchanged.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Strip control characters"
/// formula: '=CLEAN("A"&CHAR(10)&"B")'
/// expected: "AB"
/// ```
///
/// ```yaml,sandbox
/// title: "Printable spaces remain"
/// formula: '=CLEAN("A B")'
/// expected: "A B"
/// ```
///
/// ```yaml,docs
/// related:
///   - TRIM
///   - CHAR
///   - SUBSTITUTE
/// faq:
///   - q: "Does CLEAN remove normal spaces or only control characters?"
///     a: "It removes only ASCII control characters (0-31); regular printable spaces remain."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: CLEAN
/// Type: CleanFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: CLEAN(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for CleanFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "CLEAN"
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
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let v = scalar_text_value(&args[0])?;
        let text = match v {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => value_text(&other),
        };

        // Remove non-printable characters (ASCII 0-31)
        let cleaned: String = text.chars().filter(|&c| c as u32 >= 32).collect();
        Ok(CalcValue::Scalar(LiteralValue::Text(cleaned)))
    }
}

// ============================================================================
// UNICHAR - Return Unicode character from code point
// ============================================================================

#[derive(Debug)]
pub struct UnicharFn;
/// Returns the Unicode character for a given code point.
///
/// # Remarks
/// - Input is truncated to an integer code point.
/// - Code point `0` and values above `0x10FFFF` return `#VALUE!`.
/// - A surrogate code point (`0xD800` to `0xDFFF`) returns `#N/A`, as in Excel.
/// - Errors are propagated unchanged.
/// - Non-numeric inputs are coerced with numeric coercion rules.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Basic Unicode code point"
/// formula: '=UNICHAR(9731)'
/// expected: "☃"
/// ```
///
/// ```yaml,sandbox
/// title: "Invalid code point"
/// formula: '=UNICHAR(0)'
/// expected: "#VALUE!"
/// ```
///
/// ```yaml,docs
/// related:
///   - UNICODE
///   - CHAR
///   - CODE
/// faq:
///   - q: "Which code points are invalid?"
///     a: "0 and anything above 0x10FFFF return #VALUE!; a surrogate value (0xD800 to 0xDFFF) returns #N/A."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: UNICHAR
/// Type: UnicharFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: UNICHAR(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for UnicharFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "UNICHAR"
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
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let v = scalar_like_value(&args[0])?;
        let n = match v {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };

        let code = n.trunc() as u32;

        if code == 0 || code > 0x10FFFF {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        // A lone surrogate is a number in range that is not a character:
        // Excel returns #N/A for it ("If Unicode numbers are partial
        // surrogates and data types are not valid, UNICHAR returns #N/A").
        if (0xD800..=0xDFFF).contains(&code) {
            return Ok(CalcValue::Scalar(LiteralValue::Error(ExcelError::new_na())));
        }

        match char::from_u32(code) {
            Some(c) => Ok(CalcValue::Scalar(LiteralValue::Text(c.to_string()))),
            None => Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            ))),
        }
    }
}

// ============================================================================
// UNICODE - Return Unicode code point of first character
// ============================================================================

#[derive(Debug)]
pub struct UnicodeFn;
/// Returns the Unicode code point of the first character in text.
///
/// # Remarks
/// - Only the first character is evaluated.
/// - Empty text returns `#VALUE!`.
/// - Non-text inputs are coerced to text before inspection.
/// - Errors are propagated unchanged.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Code point for letter A"
/// formula: '=UNICODE("A")'
/// expected: 65
/// ```
///
/// ```yaml,sandbox
/// title: "Code point for emoji"
/// formula: '=UNICODE("😀")'
/// expected: 128512
/// ```
///
/// ```yaml,docs
/// related:
///   - UNICHAR
///   - CODE
///   - CHAR
/// faq:
///   - q: "If text has multiple characters, which one is used?"
///     a: "UNICODE inspects only the first character and ignores the rest."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: UNICODE
/// Type: UnicodeFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: UNICODE(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for UnicodeFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "UNICODE"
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
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let v = scalar_text_value(&args[0])?;
        let text = match v {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => value_text(&other),
        };

        if text.is_empty() {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let code = text.chars().next().unwrap() as u32;
        Ok(CalcValue::Scalar(LiteralValue::Number(code as f64)))
    }
}

// ============================================================================
// TEXTBEFORE - Return text before a delimiter
// ============================================================================

fn arg_text_delimiter() -> Vec<ArgSchema> {
    (0..6)
        .map(|i| ArgSchema {
            required: i < 2,
            ..ArgSchema::any()
        })
        .collect()
}

/// TEXTBEFORE and TEXTAFTER parameters with the delimiter marked as taking
/// an array: a lifted call is lifted over every other argument.
static TEXT_DELIMITER_LIFT: std::sync::LazyLock<Vec<ArgSchema>> = std::sync::LazyLock::new(|| {
    let mut schema = arg_text_delimiter();
    schema[1].shape = ShapeKind::Range;
    schema
});

/// The arguments whose several cells lift a call: the fallback is left out,
/// so that a call that is not lifted evaluates it only when it is needed.
static TEXT_DELIMITER_LIFT_TRIGGER: std::sync::LazyLock<Vec<ArgSchema>> =
    std::sync::LazyLock::new(|| {
        let mut schema = TEXT_DELIMITER_LIFT.clone();
        schema[5].shape = ShapeKind::Range;
        schema
    });

fn eval_text_delimiter<'a, 'b, F: Function + ?Sized>(
    function: &F,
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
    before: bool,
) -> Result<CalcValue<'b>, ExcelError> {
    if !(2..=6).contains(&args.len()) {
        return Err(ExcelError::new_value());
    }
    // A text, instance or mode argument of several cells evaluates once per
    // element (with the fallback's element, when it has several cells too).
    // The delimiters are read once for all of them.
    if crate::lift::has_multi_cell_scalar_argument(args, &TEXT_DELIMITER_LIFT_TRIGGER) {
        let delimiters = delimiters_value(&args[1], ctx)?;
        let lifted: Vec<ArgumentHandle<'a, 'b>> = args
            .iter()
            .enumerate()
            .map(|(index, arg)| match index {
                1 => arg.with_fixed_value(Ok(delimiters.clone())),
                _ => arg.with_fixed_value(arg.value()),
            })
            .collect();
        if let Some(result) = crate::lift::lift_scalar_arguments(
            function,
            function.caps(),
            &lifted,
            &TEXT_DELIMITER_LIFT,
            ctx,
        ) {
            return result;
        }
    }

    let text = match scalar_text_value(&args[0])? {
        LiteralValue::Error(error) => return Err(error),
        value => value_text(&value),
    };
    let mut delimiters = delimiter_texts(&args[1], ctx, false)?;
    let optional_number =
        |index: usize, default| match args.get(index).filter(|arg| !arg.is_omitted()) {
            Some(arg) => coerce_num(&scalar_like_value(arg)?),
            None => Ok(default),
        };
    let instance = optional_number(2, 1.0)?.trunc() as i64;
    let match_mode = optional_number(3, 0.0)?.trunc();
    let match_end = optional_number(4, 0.0)?.trunc();
    if instance == 0 || !matches!(match_mode, 0.0 | 1.0) || !matches!(match_end, 0.0 | 1.0) {
        return Err(ExcelError::new_value());
    }

    let from_end = instance < 0;
    let nth = usize::try_from(instance.unsigned_abs() - 1).unwrap_or(usize::MAX);
    let edge = (match_end == 1.0).then_some({
        if from_end {
            (0, 0)
        } else {
            (text.len(), text.len())
        }
    });
    let position = if delimiters.is_empty() {
        let start = if from_end { text.len() } else { 0 };
        (nth == 0).then_some((start, start))
    } else {
        let mut poll = super::super::utils::WorkPoll::new(ctx.cancellation_token());
        if match_mode == 1.0 {
            super::array_text::fold_delimiters(
                &mut delimiters,
                &mut poll,
                ctx.materialized_array_text_bytes(),
            )?;
        }
        let mut count = 0;
        let mut found = None;
        let mut reverse = std::collections::VecDeque::new();
        super::array_text::visit_matches(
            &text,
            &delimiters,
            match_mode == 1.0,
            &mut poll,
            |start, end| {
                if from_end {
                    // Retain only the requested suffix. Avoid nth + 1 overflow.
                    if reverse.len() > nth {
                        reverse.pop_front();
                    }
                    reverse.push_back((start, end));
                } else if count == nth {
                    found = Some((start, end));
                    return false;
                }
                count += 1;
                true
            },
        )?;
        if from_end {
            reverse.into_iter().rev().chain(edge).nth(nth)
        } else {
            found.or(if count == nth { edge } else { None })
        }
    };

    match position {
        Some((start, end)) => Ok(CalcValue::Scalar(LiteralValue::Text(
            if before { &text[..start] } else { &text[end..] }.to_owned(),
        ))),
        None => match args.get(5).filter(|arg| !arg.is_omitted()) {
            Some(arg) => arg.value(),
            None => Ok(CalcValue::Scalar(LiteralValue::Error(ExcelError::new_na()))),
        },
    }
}

#[derive(Debug)]
pub struct TextBeforeFn;
/// Returns text that appears before a delimiter.
///
/// # Remarks
/// - Delimiter matching is case-sensitive by default. Set `match_mode` to 1 to ignore case.
/// - `instance_num` defaults to `1`; negative instances search from the end.
/// - `instance_num=0` returns `#VALUE!`.
/// - Set `match_end` to 1 to count the edge of the text as a delimiter.
/// - The delimiter may be a range or array; any of its non-empty values matches.
/// - A range or array of texts, instances or modes returns one result per element.
/// - If the occurrence is missing, returns `if_not_found` or `#N/A` when omitted.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Text before first delimiter"
/// formula: '=TEXTBEFORE("a-b-c", "-")'
/// expected: "a"
/// ```
///
/// ```yaml,sandbox
/// title: "Text before last delimiter"
/// formula: '=TEXTBEFORE("a-b-c", "-", -1)'
/// expected: "a-b"
/// ```
///
/// ```yaml,docs
/// related:
///   - TEXTAFTER
///   - FIND
///   - SEARCH
/// faq:
///   - q: "What happens when the delimiter is missing?"
///     a: "TEXTBEFORE returns the supplied if_not_found value or #N/A when it is omitted."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: TEXTBEFORE
/// Type: TextBeforeFn
/// Min args: 2
/// Max args: 6
/// Variadic: false
/// Signature: TEXTBEFORE(arg1: any@scalar, arg2: any@scalar, arg3?: any@scalar, arg4?: any@scalar, arg5?: any@scalar, arg6?: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg4{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg5{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg6{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, SHORT_CIRCUIT
/// [formualizer-docgen:schema:end]
impl Function for TextBeforeFn {
    func_caps!(PURE, SHORT_CIRCUIT);
    fn name(&self) -> &'static str {
        "TEXTBEFORE"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_text_delimiter);
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_text_delimiter(self, args, ctx, true)
    }
}

// ============================================================================
// TEXTAFTER - Return text after a delimiter
// ============================================================================

#[derive(Debug)]
pub struct TextAfterFn;
/// Returns text that appears after a delimiter.
///
/// # Remarks
/// - Delimiter matching is case-sensitive by default. Set `match_mode` to 1 to ignore case.
/// - `instance_num` defaults to `1`; negative instances search from the end.
/// - `instance_num=0` returns `#VALUE!`.
/// - Set `match_end` to 1 to count the edge of the text as a delimiter.
/// - The delimiter may be a range or array; any of its non-empty values matches.
/// - A range or array of texts, instances or modes returns one result per element.
/// - If the occurrence is missing, returns `if_not_found` or `#N/A` when omitted.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Text after first delimiter"
/// formula: '=TEXTAFTER("a-b-c", "-")'
/// expected: "b-c"
/// ```
///
/// ```yaml,sandbox
/// title: "Text after last delimiter"
/// formula: '=TEXTAFTER("a-b-c", "-", -1)'
/// expected: "c"
/// ```
///
/// ```yaml,docs
/// related:
///   - TEXTBEFORE
///   - FIND
///   - SEARCH
/// faq:
///   - q: "Is matching case-sensitive?"
///     a: "Yes by default. Set match_mode to 1 for case-insensitive matching."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: TEXTAFTER
/// Type: TextAfterFn
/// Min args: 2
/// Max args: 6
/// Variadic: false
/// Signature: TEXTAFTER(arg1: any@scalar, arg2: any@scalar, arg3?: any@scalar, arg4?: any@scalar, arg5?: any@scalar, arg6?: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg4{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg5{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg6{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, SHORT_CIRCUIT
/// [formualizer-docgen:schema:end]
impl Function for TextAfterFn {
    func_caps!(PURE, SHORT_CIRCUIT);
    fn name(&self) -> &'static str {
        "TEXTAFTER"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_text_delimiter);
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_text_delimiter(self, args, ctx, false)
    }
}

// ============================================================================
// DOLLAR - Format number as currency
// ============================================================================

fn arg_dollar() -> Vec<ArgSchema> {
    vec![
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Number],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: None,
        },
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Number],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: Some(LiteralValue::Number(2.0)),
        },
    ]
}

#[derive(Debug)]
pub struct DollarFn;
/// Formats a number as currency text.
///
/// # Remarks
/// - Default decimal places is `2` when omitted.
/// - Negative values are rendered in parentheses, such as `($1,234.00)`.
/// - Uses comma group separators and dollar symbol.
/// - Input coercion failures or propagated errors return an error.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Default currency formatting"
/// formula: '=DOLLAR(1234.5)'
/// expected: "$1,234.50"
/// ```
///
/// ```yaml,sandbox
/// title: "Negative value with zero decimals"
/// formula: '=DOLLAR(-999.4, 0)'
/// expected: "($999)"
/// ```
///
/// ```yaml,docs
/// related:
///   - FIXED
///   - TEXT
///   - VALUE
/// faq:
///   - q: "How are negative numbers displayed?"
///     a: "Negative results are formatted in parentheses, for example ($1,234.00)."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: DOLLAR
/// Type: DollarFn
/// Min args: 1
/// Max args: 2
/// Variadic: false
/// Signature: DOLLAR(arg1: number@scalar, arg2?: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for DollarFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "DOLLAR"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_dollar);
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let v = scalar_like_value(&args[0])?;
        let num = match v {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };

        let decimals = if args.len() >= 2 {
            match scalar_like_value(&args[1])? {
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                other => coerce_num(&other)?.trunc() as i32,
            }
        } else {
            2
        };
        // Excel accepts at most 127 decimals; beyond that it returns #VALUE!.
        // This also keeps the `format!` precision below its u16 limit.
        if !(-MAX_FORMAT_DECIMALS..=MAX_FORMAT_DECIMALS).contains(&decimals) {
            return Ok(CalcValue::Scalar(LiteralValue::Error(ExcelError::new(
                ExcelErrorKind::Value,
            ))));
        }

        // Round to specified decimals
        let factor = 10f64.powi(decimals);
        let rounded = (num * factor).round() / factor;

        // Format with thousands separator and currency symbol
        let abs_val = rounded.abs();
        let decimals_usize = decimals.max(0) as usize;

        let formatted = if decimals >= 0 {
            format!("{:.prec$}", abs_val, prec = decimals_usize)
        } else {
            format!("{:.0}", abs_val)
        };

        // Add thousands separators
        let parts: Vec<&str> = formatted.split('.').collect();
        let int_part = parts[0];
        let dec_part = parts.get(1);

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
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();

        let result = if let Some(dec) = dec_part {
            if rounded < 0.0 {
                format!("(${}.{})", int_with_commas, dec)
            } else {
                format!("${}.{}", int_with_commas, dec)
            }
        } else if rounded < 0.0 {
            format!("(${})", int_with_commas)
        } else {
            format!("${}", int_with_commas)
        };

        Ok(CalcValue::Scalar(LiteralValue::Text(result)))
    }
}

// ============================================================================
// FIXED - Format number with fixed decimals
// ============================================================================

fn arg_fixed() -> Vec<ArgSchema> {
    vec![
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Number],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: None,
        },
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Number],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: Some(LiteralValue::Number(2.0)),
        },
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Logical],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::Logical,
            max: None,
            repeating: None,
            default: Some(LiteralValue::Boolean(false)),
        },
    ]
}

#[derive(Debug)]
pub struct FixedFn;
/// Formats a number as text with fixed decimal places.
///
/// # Remarks
/// - Default decimal places is `2` when omitted.
/// - Third argument controls comma grouping (`TRUE` disables commas).
/// - Values are rounded to the requested decimal precision.
/// - Numeric coercion failures return `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Fixed with commas"
/// formula: '=FIXED(12345.678, 1, FALSE)'
/// expected: "12,345.7"
/// ```
///
/// ```yaml,sandbox
/// title: "Fixed without commas"
/// formula: '=FIXED(12345.678, 1, TRUE)'
/// expected: "12345.7"
/// ```
///
/// ```yaml,docs
/// related:
///   - DOLLAR
///   - TEXT
///   - VALUE
/// faq:
///   - q: "What does the third argument control?"
///     a: "Set it to TRUE to suppress thousands separators; FALSE keeps comma grouping."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: FIXED
/// Type: FixedFn
/// Min args: 1
/// Max args: 3
/// Variadic: false
/// Signature: FIXED(arg1: number@scalar, arg2?: number@scalar, arg3?: logical@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg3{kinds=logical,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for FixedFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "FIXED"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_fixed);
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let v = scalar_like_value(&args[0])?;
        let num = match v {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };

        let decimals = if args.len() >= 2 {
            match scalar_like_value(&args[1])? {
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                other => coerce_num(&other)?.trunc() as i32,
            }
        } else {
            2
        };
        // Excel accepts at most 127 decimals; beyond that it returns #VALUE!.
        // This also keeps the `format!` precision below its u16 limit.
        if !(-MAX_FORMAT_DECIMALS..=MAX_FORMAT_DECIMALS).contains(&decimals) {
            return Ok(CalcValue::Scalar(LiteralValue::Error(ExcelError::new(
                ExcelErrorKind::Value,
            ))));
        }

        let no_commas = if args.len() >= 3 {
            match scalar_like_value(&args[2])? {
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                LiteralValue::Boolean(b) => b,
                other => coerce_num(&other)? != 0.0,
            }
        } else {
            false
        };

        // Round to specified decimals
        let factor = 10f64.powi(decimals);
        let rounded = (num * factor).round() / factor;

        let decimals_usize = decimals.max(0) as usize;

        let formatted = if decimals >= 0 {
            format!("{:.prec$}", rounded.abs(), prec = decimals_usize)
        } else {
            format!("{:.0}", rounded.abs())
        };

        let result = if no_commas {
            if rounded < 0.0 {
                format!("-{}", formatted)
            } else {
                formatted
            }
        } else {
            // Add thousands separators
            let parts: Vec<&str> = formatted.split('.').collect();
            let int_part = parts[0];
            let dec_part = parts.get(1);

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
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();

            if let Some(dec) = dec_part {
                if rounded < 0.0 {
                    format!("-{}.{}", int_with_commas, dec)
                } else {
                    format!("{}.{}", int_with_commas, dec)
                }
            } else if rounded < 0.0 {
                format!("-{}", int_with_commas)
            } else {
                int_with_commas
            }
        };

        Ok(CalcValue::Scalar(LiteralValue::Text(result)))
    }
}

// ============================================================================
// Registration
// ============================================================================

pub fn register_builtins() {
    use crate::function_registry::register_builtin;
    use std::sync::Arc;

    register_builtin(Arc::new(CleanFn));
    register_builtin(Arc::new(UnicharFn));
    register_builtin(Arc::new(UnicodeFn));
    register_builtin(Arc::new(TextBeforeFn));
    register_builtin(Arc::new(TextAfterFn));
    register_builtin(Arc::new(DollarFn));
    register_builtin(Arc::new(FixedFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_parse::parser::{ASTNode, ASTNodeType};

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    fn make_text_ast(s: &str) -> ASTNode {
        ASTNode::new(
            ASTNodeType::Literal(LiteralValue::Text(s.to_string())),
            None,
        )
    }

    fn make_num_ast(n: f64) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(LiteralValue::Number(n)), None)
    }

    #[test]
    fn test_clean() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CleanFn));
        let ctx = interp(&wb);
        let clean = ctx.context.get_function("", "CLEAN").unwrap();

        let input = make_text_ast("Hello\x00\x01\x1FWorld");
        let args = vec![ArgumentHandle::new(&input, &ctx)];
        match clean
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "HelloWorld"),
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_unichar_unicode() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(UnicharFn))
            .with_function(std::sync::Arc::new(UnicodeFn));
        let ctx = interp(&wb);

        // UNICHAR
        let unichar = ctx.context.get_function("", "UNICHAR").unwrap();
        let code = make_num_ast(65.0);
        let args = vec![ArgumentHandle::new(&code, &ctx)];
        match unichar
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "A"),
            v => panic!("unexpected {v:?}"),
        }

        for (code, expected) in [
            (0.0, ExcelErrorKind::Value),
            (55296.0, ExcelErrorKind::Na),
            (57343.0, ExcelErrorKind::Na),
            (1114112.0, ExcelErrorKind::Value),
        ] {
            let code = make_num_ast(code);
            let args = vec![ArgumentHandle::new(&code, &ctx)];
            match unichar
                .dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal()
            {
                LiteralValue::Error(e) => assert_eq!(e.kind, expected),
                v => panic!("unexpected {v:?}"),
            }
        }

        // UNICODE
        let unicode = ctx.context.get_function("", "UNICODE").unwrap();
        let text = make_text_ast("A");
        let args = vec![ArgumentHandle::new(&text, &ctx)];
        match unicode
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Number(n) => assert_eq!(n, 65.0),
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_textbefore_textafter() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(TextBeforeFn))
            .with_function(std::sync::Arc::new(TextAfterFn));
        let ctx = interp(&wb);

        let textbefore = ctx.context.get_function("", "TEXTBEFORE").unwrap();
        let text = make_text_ast("hello-world-test");
        let delim = make_text_ast("-");
        let args = vec![
            ArgumentHandle::new(&text, &ctx),
            ArgumentHandle::new(&delim, &ctx),
        ];
        match textbefore
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "hello"),
            v => panic!("unexpected {v:?}"),
        }

        let textafter = ctx.context.get_function("", "TEXTAFTER").unwrap();
        match textafter
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "world-test"),
            v => panic!("unexpected {v:?}"),
        }
    }
}
