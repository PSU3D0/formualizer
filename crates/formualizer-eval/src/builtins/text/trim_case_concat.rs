use super::{super::utils::ARG_ANY_ONE, scalar_text_value, value_text};
use crate::args::{ArgSchema, ShapeKind};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext, ResolvedArgument};
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;
use std::sync::LazyLock;

static ARG_ANY_RANGE_ONE: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
    vec![{
        let mut schema = ArgSchema::any();
        schema.shape = ShapeKind::Range;
        schema
    }]
});

static TEXTJOIN_ARGS: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
    vec![ArgSchema::any(), ArgSchema::any(), {
        let mut schema = ArgSchema::any();
        schema.shape = ShapeKind::Range;
        schema.repeating = Some(1);
        schema
    }]
});

use crate::text_limit::MAX_CELL_TEXT_CHARS as MAX_CONCAT_RESULT_CHARS;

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
    literal_to_text(&scalar_text_value(a)?)
}

fn literal_to_text(v: &LiteralValue) -> Result<String, ExcelError> {
    Ok(match v {
        LiteralValue::Text(s) => s.clone(),
        LiteralValue::Empty => String::new(),
        LiteralValue::Boolean(b) => {
            if *b {
                "TRUE".into()
            } else {
                "FALSE".into()
            }
        }
        LiteralValue::Int(i) => i.to_string(),
        LiteralValue::Number(f) => crate::coercion::number_to_text(*f),
        LiteralValue::Error(e) => return Err(e.clone()),
        other => value_text(other),
    })
}

fn legacy_scalar_value(arg: &ArgumentHandle<'_, '_>) -> Result<LiteralValue, ExcelError> {
    Ok(match arg.value_for_text()? {
        crate::traits::CalcValue::Scalar(LiteralValue::Array(rows)) => rows
            .first()
            .and_then(|row| row.first())
            .cloned()
            .unwrap_or(LiteralValue::Empty),
        crate::traits::CalcValue::Scalar(value)
        | crate::traits::CalcValue::AnnotatedScalar(value, _) => value,
        crate::traits::CalcValue::Range(view) => view.get_cell(0, 0),
        crate::traits::CalcValue::Callable(_) => LiteralValue::Error(
            ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
        ),
    })
}

fn append_with_limit(
    out: &mut String,
    current_chars: &mut usize,
    text: &str,
) -> Result<(), ExcelError> {
    let next_chars = current_chars
        .checked_add(crate::text_limit::utf16_len(text))
        .ok_or_else(ExcelError::new_value)?;
    if next_chars > MAX_CONCAT_RESULT_CHARS {
        return Err(ExcelError::new_value());
    }
    out.push_str(text);
    *current_chars = next_chars;
    Ok(())
}

fn for_each_expanded_value(
    arg: &ArgumentHandle<'_, '_>,
    visitor: &mut dyn FnMut(&LiteralValue) -> Result<(), ExcelError>,
) -> Result<(), ExcelError> {
    match arg.resolve_once_for_text()? {
        ResolvedArgument::Range(view) | ResolvedArgument::Value(CalcValue::Range(view)) => {
            view.for_each_cell(visitor)
        }
        ResolvedArgument::ReferenceError(error) => visitor(&LiteralValue::Error(error)),
        ResolvedArgument::Value(CalcValue::Scalar(LiteralValue::Array(rows))) => {
            for row in &rows {
                for value in row {
                    visitor(value)?;
                }
            }
            Ok(())
        }
        ResolvedArgument::Value(
            CalcValue::Scalar(value) | CalcValue::AnnotatedScalar(value, _),
        ) => visitor(&value),
        ResolvedArgument::Value(CalcValue::Callable(_)) => visitor(&LiteralValue::Error(
            ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
        )),
    }
}

#[derive(Debug)]
pub struct TrimFn;
/// Removes leading and trailing spaces and collapses internal runs to single spaces.
///
/// # Remarks
/// - Leading and trailing ASCII spaces (code 32) are removed.
/// - Consecutive ASCII spaces inside the text are collapsed to one.
/// - Tabs, line breaks, no-break spaces and other Unicode spaces are kept.
/// - Non-text inputs are coerced to text before trimming.
/// - Errors are propagated unchanged.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Normalize spacing"
/// formula: '=TRIM("  alpha   beta  ")'
/// expected: "alpha beta"
/// ```
///
/// ```yaml,sandbox
/// title: "Already clean text"
/// formula: '=TRIM("report")'
/// expected: "report"
/// ```
///
/// ```yaml,docs
/// related:
///   - CLEAN
///   - TEXTJOIN
///   - SUBSTITUTE
/// faq:
///   - q: "Why does TRIM leave some spaces in place?"
///     a: "It only handles the ASCII space. Replace others first, for example `TRIM(SUBSTITUTE(A1,UNICHAR(160),\" \"))` for no-break spaces."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: TRIM
/// Type: TrimFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: TRIM(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for TrimFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "TRIM"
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
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let s = to_text(&args[0])?;
        let mut out = String::new();
        let mut prev_space = false;
        // Excel's TRIM only knows the ASCII space: tabs, line breaks and
        // no-break spaces are ordinary characters to it.
        for ch in s.chars() {
            if ch == ' ' {
                prev_space = true;
            } else {
                if prev_space && !out.is_empty() {
                    out.push(' ');
                }
                out.push(ch);
                prev_space = false;
            }
        }
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(out)))
    }
}

// Excel uses one-to-one case mappings, leaving characters whose mappings
// expand to multiple code points unchanged.
fn single_case_mapping(original: char, mut mapping: impl Iterator<Item = char>) -> char {
    let mapped = mapping.next().unwrap_or(original);
    if mapping.next().is_some() {
        original
    } else {
        mapped
    }
}

/// Excel's UPPER leaves `ſ`, `µ` and the small roman numerals alone (their uppercase does not map back).
fn excel_upper(ch: char) -> char {
    if matches!(ch, 'ſ' | '\u{B5}' | '\u{2170}'..='\u{217F}') {
        return ch;
    }
    single_case_mapping(ch, ch.to_uppercase())
}

/// Excel's LOWER maps `İ` to a plain `i`, where Unicode lowercase is two code points.
fn excel_lower(ch: char) -> char {
    if ch == 'İ' {
        return 'i';
    }
    single_case_mapping(ch, ch.to_lowercase())
}

#[derive(Debug)]
pub struct UpperFn;
/// Converts text to uppercase.
///
/// # Remarks
/// - Uses single-character Unicode uppercase mappings.
/// - Numbers and booleans are first converted to text.
/// - Errors are propagated unchanged.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Uppercase letters"
/// formula: '=UPPER("Quarterly report")'
/// expected: "QUARTERLY REPORT"
/// ```
///
/// ```yaml,sandbox
/// title: "Number coerced to text"
/// formula: '=UPPER(123)'
/// expected: "123"
/// ```
///
/// ```yaml,docs
/// related:
///   - LOWER
///   - PROPER
///   - EXACT
/// faq:
///   - q: "Is uppercasing fully Unicode-aware?"
///     a: "Accented letters are uppercased, and letters such as ß with multi-character uppercase mappings are preserved."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: UPPER
/// Type: UpperFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: UPPER(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for UpperFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "UPPER"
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
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(
            to_text(&args[0])?.chars().map(excel_upper).collect(),
        )))
    }
}
#[derive(Debug)]
pub struct LowerFn;
/// Converts text to lowercase.
///
/// # Remarks
/// - Uses single-character Unicode lowercase mappings.
/// - Numbers and booleans are first converted to text.
/// - Errors are propagated unchanged.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Lowercase letters"
/// formula: '=LOWER("Data PIPELINE")'
/// expected: "data pipeline"
/// ```
///
/// ```yaml,sandbox
/// title: "Boolean coerced to text"
/// formula: '=LOWER(TRUE)'
/// expected: "true"
/// ```
///
/// ```yaml,docs
/// related:
///   - UPPER
///   - PROPER
///   - EXACT
/// faq:
///   - q: "How are booleans handled by LOWER?"
///     a: "Inputs are coerced to text first, so TRUE/FALSE become lowercase string values."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: LOWER
/// Type: LowerFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: LOWER(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for LowerFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "LOWER"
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
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(
            to_text(&args[0])?.chars().map(excel_lower).collect(),
        )))
    }
}
#[derive(Debug)]
pub struct ProperFn;
/// Capitalizes the first letter of each word.
///
/// # Remarks
/// - Word boundaries are reset by non-letter characters.
/// - Internal letters in each word are lowercased.
/// - Non-text inputs are coerced to text.
/// - Errors are propagated unchanged.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Title case simple phrase"
/// formula: '=PROPER("hello world")'
/// expected: "Hello World"
/// ```
///
/// ```yaml,sandbox
/// title: "Hyphen-separated words"
/// formula: '=PROPER("north-east REGION")'
/// expected: "North-East Region"
/// ```
///
/// ```yaml,docs
/// related:
///   - UPPER
///   - LOWER
///   - TRIM
/// faq:
///   - q: "How are word boundaries determined?"
///     a: "Any non-letter character starts a new word boundary for capitalization."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: PROPER
/// Type: ProperFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: PROPER(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for ProperFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "PROPER"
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
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let s = to_text(&args[0])?;
        let mut out = String::new();
        let mut new_word = true;
        for ch in s.chars() {
            out.push(if new_word {
                single_case_mapping(ch, ch.to_uppercase())
            } else {
                single_case_mapping(ch, ch.to_lowercase())
            });
            new_word = !ch.is_alphabetic();
        }
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(out)))
    }
}

// CONCAT(text1, text2, ...)
#[derive(Debug)]
pub struct ConcatFn;
/// Concatenates multiple values into one text string.
///
/// # Remarks
/// - Accepts one or more arguments.
/// - Ranges and arrays are flattened in row-major order.
/// - Blank values contribute an empty string.
/// - Numbers and booleans are coerced to text.
/// - Errors are propagated as soon as encountered.
/// - Results longer than 32,767 characters return `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Join text pieces"
/// formula: '=CONCAT("Q", 1, "-", "2026")'
/// expected: "Q1-2026"
/// ```
///
/// ```yaml,sandbox
/// title: "Concatenate with blanks"
/// formula: '=CONCAT("A", "", "B")'
/// expected: "AB"
/// ```
///
/// ```yaml,docs
/// related:
///   - CONCATENATE
///   - TEXTJOIN
///   - VALUE
/// faq:
///   - q: "Do blank arguments add separators or characters?"
///     a: "No. CONCAT appends each value directly, and blanks contribute an empty string."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: CONCAT
/// Type: ConcatFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: CONCAT(arg1...: any@range)
/// Arg schema: arg1{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ConcatFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "CONCAT"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_RANGE_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let mut out = String::new();
        let mut out_chars = 0;
        for arg in args {
            for_each_expanded_value(arg, &mut |value| {
                append_with_limit(&mut out, &mut out_chars, &literal_to_text(value)?)
            })?;
        }
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(out)))
    }
}
// CONCATENATE (legacy scalar semantics)
#[derive(Debug)]
pub struct ConcatenateFn;
/// Legacy function that joins multiple scalar values as text.
///
/// # Remarks
/// - Range and array arguments use only their top-left value.
/// - Blank values contribute an empty string.
/// - Numbers and booleans are coerced to text.
/// - Errors are propagated as soon as encountered.
/// - Results longer than 32,767 characters return `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Legacy concatenate behavior"
/// formula: '=CONCATENATE("Jan", "-", 2026)'
/// expected: "Jan-2026"
/// ```
///
/// ```yaml,sandbox
/// title: "Boolean coercion"
/// formula: '=CONCATENATE("Flag:", TRUE)'
/// expected: "Flag:TRUE"
/// ```
///
/// ```yaml,docs
/// related:
///   - CONCAT
///   - TEXTJOIN
///   - VALUE
/// faq:
///   - q: "Is CONCATENATE behavior different from CONCAT here?"
///     a: "Yes. CONCAT expands ranges and arrays, while legacy CONCATENATE uses only the top-left value."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: CONCATENATE
/// Type: ConcatenateFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: CONCATENATE(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ConcatenateFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "CONCATENATE"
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
        _: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        // Excel limits the result to 32,767 characters, as for CONCAT.
        let mut out = String::new();
        let mut chars = 0usize;
        for arg in args {
            let piece = literal_to_text(&legacy_scalar_value(arg)?)?;
            append_with_limit(&mut out, &mut chars, &piece)?;
        }
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(out)))
    }
}

// TEXTJOIN(delimiter, ignore_empty, text1, [text2, ...])
#[derive(Debug)]
pub struct TextJoinFn;
/// Joins text values using a delimiter, with optional empty-value filtering.
///
/// `TEXTJOIN(delimiter, ignore_empty, text1, ...)` is useful for building labels and lists.
///
/// # Remarks
/// - `ignore_empty=TRUE` skips empty strings and empty cells.
/// - `ignore_empty=FALSE` includes empty items, which can produce adjacent delimiters.
/// - Text ranges and arrays are flattened in row-major order.
/// - Delimiter and values are coerced to text.
/// - A delimiter range or array supplies one delimiter per join, used in turn and then repeated.
/// - Any error in inputs propagates immediately.
/// - Results longer than 32,767 characters return `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Ignore empty entries"
/// formula: '=TEXTJOIN(",", TRUE, "a", "", "c")'
/// expected: "a,c"
/// ```
///
/// ```yaml,sandbox
/// title: "Keep empty entries"
/// formula: '=TEXTJOIN("-", FALSE, "a", "", "c")'
/// expected: "a--c"
/// ```
///
/// ```yaml,docs
/// related:
///   - CONCAT
///   - CONCATENATE
///   - TEXTSPLIT
/// faq:
///   - q: "What does ignore_empty change?"
///     a: "TRUE skips empty values; FALSE keeps them, which can create adjacent delimiters."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: TEXTJOIN
/// Type: TextJoinFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: TEXTJOIN(arg1: any@scalar, arg2: any@scalar, arg3...: any@range)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=Some(1),default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for TextJoinFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "TEXTJOIN"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &TEXTJOIN_ARGS[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        // Get delimiter
        let mut poll = super::super::utils::WorkPoll::new(ctx.cancellation_token());
        let delimiters = super::delimiter_texts(&args[0], ctx, true)?;
        let mut cycle = delimiters.iter().cycle();
        let mut append_delimiter = |out: &mut String, out_chars: &mut usize| {
            append_with_limit(out, out_chars, cycle.next().map_or("", String::as_str))
        };

        // Get ignore_empty flag (Excel defaults an omitted 2nd argument `,,` to TRUE,
        // whereas an explicit reference to a blank cell evaluates to Empty -> FALSE).
        let ignore_empty = if args[1].is_omitted() {
            true
        } else {
            match scalar_like_value(&args[1])? {
                LiteralValue::Boolean(b) => b,
                LiteralValue::Int(i) => i != 0,
                LiteralValue::Number(f) => f != 0.0,
                // Text is a logical only when it reads TRUE or FALSE; any
                // other text is #VALUE!, as Excel coerces logical arguments.
                LiteralValue::Text(t) if t.eq_ignore_ascii_case("TRUE") => true,
                LiteralValue::Text(t) if t.eq_ignore_ascii_case("FALSE") => false,
                LiteralValue::Text(_) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                        ExcelError::new_value(),
                    )));
                }
                LiteralValue::Empty => false,
                LiteralValue::Error(e) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                }
                _ => false,
            }
        };

        let mut out = String::new();
        let mut out_chars = 0;
        let mut has_item = false;
        for arg in args.iter().skip(2) {
            let mut cell_error = None;
            let visit_result = for_each_expanded_value(arg, &mut |value| {
                poll.tick()?;
                match value {
                    LiteralValue::Error(e) => {
                        cell_error = Some(e.clone());
                        return Err(e.clone());
                    }
                    LiteralValue::Empty => {
                        if !ignore_empty {
                            if has_item {
                                append_delimiter(&mut out, &mut out_chars)?;
                            }
                            has_item = true;
                        }
                    }
                    value => {
                        let s = match value {
                            LiteralValue::Text(t) => t.clone(),
                            LiteralValue::Boolean(b) => {
                                if *b {
                                    "TRUE".to_string()
                                } else {
                                    "FALSE".to_string()
                                }
                            }
                            LiteralValue::Int(i) => i.to_string(),
                            LiteralValue::Number(f) => crate::coercion::number_to_text(*f),
                            _ => value_text(value),
                        };
                        if !ignore_empty || !s.is_empty() {
                            if has_item {
                                append_delimiter(&mut out, &mut out_chars)?;
                            }
                            append_with_limit(&mut out, &mut out_chars, &s)?;
                            has_item = true;
                        }
                    }
                }
                Ok(())
            });
            if let Some(error) = cell_error {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
            }
            visit_result?;
        }

        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(out)))
    }
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(TrimFn));
    crate::function_registry::register_builtin(Arc::new(UpperFn));
    crate::function_registry::register_builtin(Arc::new(LowerFn));
    crate::function_registry::register_builtin(Arc::new(ProperFn));
    crate::function_registry::register_builtin(Arc::new(ConcatFn));
    crate::function_registry::register_builtin(Arc::new(ConcatenateFn));
    crate::function_registry::register_builtin(Arc::new(TextJoinFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_common::LiteralValue;
    use formualizer_parse::parser::{ASTNode, ASTNodeType, ReferenceType};
    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    fn range_ref(original: &str, sr: u32, sc: u32, er: u32, ec: u32) -> ASTNode {
        ASTNode::new(
            ASTNodeType::Reference {
                original: original.into(),
                reference: ReferenceType::range(None, Some(sr), Some(sc), Some(er), Some(ec)),
            },
            None,
        )
    }
    #[test]
    fn trim_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(TrimFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "TRIM").unwrap();
        let s = lit(LiteralValue::Text("  a   b  ".into()));
        let out = f
            .dispatch(
                &[ArgumentHandle::new(&s, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap();
        assert_eq!(out, LiteralValue::Text("a b".into()));
    }

    /// Results of desktop Excel 16.105.3 for Mac (en_US).
    #[test]
    fn trim_keeps_every_space_but_the_ascii_one() {
        crate::builtins::load_builtins();
        let wb = TestWorkbook::new();
        let ctx = wb.interpreter();
        let eval = |formula: String| {
            ctx.evaluate_ast(&formualizer_parse::parser::parse(&formula).unwrap())
                .unwrap()
                .into_literal()
        };
        let text = LiteralValue::Text;
        // Tab, line breaks, next line, no-break, em, zero-width and ideographic spaces.
        for code in [9, 10, 11, 12, 13, 133, 160, 8195, 8203, 12288] {
            let c = char::from_u32(code).unwrap();
            for (argument, expected) in [
                (format!("\"a\"&UNICHAR({code})&\"b\""), format!("a{c}b")),
                (
                    format!("UNICHAR({code})&\"a\"&UNICHAR({code})"),
                    format!("{c}a{c}"),
                ),
                (
                    format!("\"a  \"&UNICHAR({code})&\"  b\""),
                    format!("a {c} b"),
                ),
            ] {
                let formula = format!("=TRIM({argument})");
                assert_eq!(eval(formula.clone()), text(expected), "{formula}");
            }
        }
        assert_eq!(eval("=TRIM(\"   \")".into()), text(String::new()));
    }

    #[test]
    fn upper_and_lower_preserve_fullwidth_and_mathematical_digits() {
        use formualizer_parse::parser::parse;

        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(UpperFn))
            .with_function(std::sync::Arc::new(LowerFn))
            .with_cell("Sheet1", 1, 1, LiteralValue::Text("a１𝟏B".into()));
        let ctx = wb.interpreter();
        for (formula, expected) in [
            (r#"=LOWER("１𝟏")"#, "１𝟏"),
            (r#"=UPPER("１𝟏")"#, "１𝟏"),
            ("=UPPER(A1)", "A１𝟏B"),
            ("=LOWER(A1)", "a１𝟏b"),
        ] {
            let result = ctx.evaluate_ast(&parse(formula).unwrap()).unwrap();
            assert_eq!(
                result.into_literal(),
                LiteralValue::Text(expected.into()),
                "{formula}"
            );
        }
    }

    #[test]
    fn concat_variants() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(ConcatFn))
            .with_function(std::sync::Arc::new(ConcatenateFn));
        let ctx = wb.interpreter();
        let c = ctx.context.get_function("", "CONCAT").unwrap();
        let ce = ctx.context.get_function("", "CONCATENATE").unwrap();
        let a = lit(LiteralValue::Text("a".into()));
        let b = lit(LiteralValue::Text("b".into()));
        assert_eq!(
            c.dispatch(
                &[ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Text("ab".into())
        );
        assert_eq!(
            ce.dispatch(
                &[ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Text("ab".into())
        );
    }

    #[test]
    fn textjoin_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(TextJoinFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "TEXTJOIN").unwrap();
        let delim = lit(LiteralValue::Text(",".into()));
        let ignore = lit(LiteralValue::Boolean(true));
        let a = lit(LiteralValue::Text("a".into()));
        let b = lit(LiteralValue::Text("b".into()));
        let c = lit(LiteralValue::Empty);
        let d = lit(LiteralValue::Text("d".into()));
        let out = f
            .dispatch(
                &[
                    ArgumentHandle::new(&delim, &ctx),
                    ArgumentHandle::new(&ignore, &ctx),
                    ArgumentHandle::new(&a, &ctx),
                    ArgumentHandle::new(&b, &ctx),
                    ArgumentHandle::new(&c, &ctx),
                    ArgumentHandle::new(&d, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap();
        assert_eq!(out, LiteralValue::Text("a,b,d".into()));
    }

    #[test]
    fn textjoin_no_ignore() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(TextJoinFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "TEXTJOIN").unwrap();
        let delim = lit(LiteralValue::Text("-".into()));
        let ignore = lit(LiteralValue::Boolean(false));
        let a = lit(LiteralValue::Text("a".into()));
        let b = lit(LiteralValue::Empty);
        let c = lit(LiteralValue::Text("c".into()));
        let out = f
            .dispatch(
                &[
                    ArgumentHandle::new(&delim, &ctx),
                    ArgumentHandle::new(&ignore, &ctx),
                    ArgumentHandle::new(&a, &ctx),
                    ArgumentHandle::new(&b, &ctx),
                    ArgumentHandle::new(&c, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap();
        assert_eq!(out, LiteralValue::Text("a--c".into()));
    }

    #[test]
    fn concat_and_textjoin_flatten_2d_range_row_major() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(ConcatFn))
            .with_function(std::sync::Arc::new(TextJoinFn))
            .with_range(
                "Sheet1",
                1,
                1,
                vec![
                    vec![
                        LiteralValue::Text("a".into()),
                        LiteralValue::Text("b".into()),
                    ],
                    vec![
                        LiteralValue::Text("c".into()),
                        LiteralValue::Text("d".into()),
                    ],
                ],
            );
        let ctx = wb.interpreter();
        let range = range_ref("A1:B2", 1, 1, 2, 2);
        let concat = ctx.context.get_function("", "CONCAT").unwrap();
        let concat_out = concat
            .dispatch(
                &[ArgumentHandle::new(&range, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(concat_out, LiteralValue::Text("abcd".into()));

        let textjoin = ctx.context.get_function("", "TEXTJOIN").unwrap();
        let delimiter = lit(LiteralValue::Text("|".into()));
        let ignore = lit(LiteralValue::Boolean(true));
        let textjoin_out = textjoin
            .dispatch(
                &[
                    ArgumentHandle::new(&delimiter, &ctx),
                    ArgumentHandle::new(&ignore, &ctx),
                    ArgumentHandle::new(&range, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(textjoin_out, LiteralValue::Text("a|b|c|d".into()));
    }

    #[test]
    fn concat_and_textjoin_flatten_array_values_row_major() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(ConcatFn))
            .with_function(std::sync::Arc::new(TextJoinFn));
        let ctx = wb.interpreter();
        let array = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(1), LiteralValue::Int(2)],
            vec![LiteralValue::Int(3), LiteralValue::Int(4)],
        ]));

        let concat = ctx.context.get_function("", "CONCAT").unwrap();
        let concat_out = concat
            .dispatch(
                &[ArgumentHandle::new(&array, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(concat_out, LiteralValue::Text("1234".into()));

        let textjoin = ctx.context.get_function("", "TEXTJOIN").unwrap();
        let delimiter = lit(LiteralValue::Text("-".into()));
        let ignore = lit(LiteralValue::Boolean(true));
        let textjoin_out = textjoin
            .dispatch(
                &[
                    ArgumentHandle::new(&delimiter, &ctx),
                    ArgumentHandle::new(&ignore, &ctx),
                    ArgumentHandle::new(&array, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(textjoin_out, LiteralValue::Text("1-2-3-4".into()));
    }

    #[test]
    fn concatenate_uses_top_left_of_literal_arrays_in_ast_evaluation() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(ConcatenateFn));
        let ctx = wb.interpreter();
        let concatenate = ctx.context.get_function("", "CONCATENATE").unwrap();
        let suffix = lit(LiteralValue::Text("!".into()));

        for (rows, expected) in [
            (
                vec![
                    vec![LiteralValue::Text("top".into()), LiteralValue::Int(2)],
                    vec![LiteralValue::Int(3)],
                ],
                "top!",
            ),
            (Vec::new(), "!"),
            (vec![Vec::new(), vec![LiteralValue::Int(9)]], "!"),
        ] {
            let array = lit(LiteralValue::Array(rows));
            let out = concatenate
                .dispatch(
                    &[
                        ArgumentHandle::new(&array, &ctx),
                        ArgumentHandle::new(&suffix, &ctx),
                    ],
                    &ctx.function_context(None),
                )
                .unwrap()
                .into_literal();
            assert_eq!(out, LiteralValue::Text(expected.into()));
        }
    }

    #[test]
    fn concat_and_textjoin_enforce_character_limit_at_boundary() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(ConcatFn))
            .with_function(std::sync::Arc::new(TextJoinFn));
        let ctx = wb.interpreter();

        let concat = ctx.context.get_function("", "CONCAT").unwrap();
        let concat_exact = lit(LiteralValue::Text("é".repeat(MAX_CONCAT_RESULT_CHARS)));
        let concat_out = concat
            .dispatch(
                &[ArgumentHandle::new(&concat_exact, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(
            concat_out,
            LiteralValue::Text("é".repeat(MAX_CONCAT_RESULT_CHARS))
        );

        let one_more = lit(LiteralValue::Text("x".into()));
        let concat_error = concat
            .dispatch(
                &[
                    ArgumentHandle::new(&concat_exact, &ctx),
                    ArgumentHandle::new(&one_more, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap_err();
        assert_eq!(concat_error, ExcelError::new_value());

        let textjoin = ctx.context.get_function("", "TEXTJOIN").unwrap();
        let delimiter = lit(LiteralValue::Text("|".into()));
        let ignore = lit(LiteralValue::Boolean(true));
        let tail = lit(LiteralValue::Text("z".into()));
        for (prefix_len, expect_error) in [(32_765, false), (32_766, true)] {
            let prefix = lit(LiteralValue::Text("x".repeat(prefix_len)));
            let result = textjoin.dispatch(
                &[
                    ArgumentHandle::new(&delimiter, &ctx),
                    ArgumentHandle::new(&ignore, &ctx),
                    ArgumentHandle::new(&prefix, &ctx),
                    ArgumentHandle::new(&tail, &ctx),
                ],
                &ctx.function_context(None),
            );
            if expect_error {
                assert_eq!(result.unwrap_err(), ExcelError::new_value());
            } else {
                let value = result.unwrap().into_literal();
                let LiteralValue::Text(text) = value else {
                    panic!("expected text result, got {value:?}");
                };
                assert_eq!(text.chars().count(), MAX_CONCAT_RESULT_CHARS);
                assert!(text.ends_with("|z"));
            }
        }
    }

    #[test]
    fn expanded_array_preserves_error_after_first_cell() {
        // An error in a non-first cell must still abort the join. Only the
        // error *kind* is asserted: materializing an array argument goes
        // through the shared Arrow-backed range view, which encodes error
        // kinds rather than their diagnostic messages, so message erasure here
        // is engine-wide behavior and not specific to CONCAT/TEXTJOIN.
        let expected = ExcelError::new(ExcelErrorKind::Ref).with_message("later cell failed");
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(ConcatFn))
            .with_function(std::sync::Arc::new(TextJoinFn));
        let ctx = wb.interpreter();
        let array = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Text("ok".into()),
            LiteralValue::Error(expected.clone()),
            LiteralValue::Text("unreached".into()),
        ]]));

        let concat = ctx.context.get_function("", "CONCAT").unwrap();
        let concat_error = concat
            .dispatch(
                &[ArgumentHandle::new(&array, &ctx)],
                &ctx.function_context(None),
            )
            .unwrap_err();
        assert_eq!(concat_error.kind, expected.kind);

        let textjoin = ctx.context.get_function("", "TEXTJOIN").unwrap();
        let delimiter = lit(LiteralValue::Text(",".into()));
        let ignore = lit(LiteralValue::Boolean(true));
        let textjoin_out = textjoin
            .dispatch(
                &[
                    ArgumentHandle::new(&delimiter, &ctx),
                    ArgumentHandle::new(&ignore, &ctx),
                    ArgumentHandle::new(&array, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        match textjoin_out {
            LiteralValue::Error(error) => assert_eq!(error.kind, expected.kind),
            other => panic!("expected an error value, got {other:?}"),
        }
    }

    #[test]
    fn textjoin_range_blanks_obey_both_ignore_settings() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(TextJoinFn))
            .with_range(
                "Sheet1",
                1,
                1,
                vec![vec![
                    LiteralValue::Text("a".into()),
                    LiteralValue::Empty,
                    LiteralValue::Text(String::new()),
                    LiteralValue::Text("d".into()),
                ]],
            );
        let ctx = wb.interpreter();
        let textjoin = ctx.context.get_function("", "TEXTJOIN").unwrap();
        let delimiter = lit(LiteralValue::Text("-".into()));
        let range = range_ref("A1:D1", 1, 1, 1, 4);

        for (ignore_empty, expected) in [(true, "a-d"), (false, "a---d")] {
            let ignore = lit(LiteralValue::Boolean(ignore_empty));
            let out = textjoin
                .dispatch(
                    &[
                        ArgumentHandle::new(&delimiter, &ctx),
                        ArgumentHandle::new(&ignore, &ctx),
                        ArgumentHandle::new(&range, &ctx),
                    ],
                    &ctx.function_context(None),
                )
                .unwrap()
                .into_literal();
            assert_eq!(out, LiteralValue::Text(expected.into()));
        }
    }

    #[test]
    fn concatenate_keeps_legacy_top_left_range_behavior() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(ConcatenateFn))
            .with_range(
                "Sheet1",
                1,
                1,
                vec![vec![
                    LiteralValue::Text("top".into()),
                    LiteralValue::Text("ignored".into()),
                ]],
            );
        let ctx = wb.interpreter();
        let concatenate = ctx.context.get_function("", "CONCATENATE").unwrap();
        let range = range_ref("A1:B1", 1, 1, 1, 2);
        let suffix = lit(LiteralValue::Text("!".into()));
        let out = concatenate
            .dispatch(
                &[
                    ArgumentHandle::new(&range, &ctx),
                    ArgumentHandle::new(&suffix, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(out, LiteralValue::Text("top!".into()));
    }

    #[test]
    fn concat_textjoin_and_concatenate_publish_matching_shapes() {
        assert_eq!(ConcatFn.arg_schema()[0].shape, ShapeKind::Range);
        assert_eq!(ConcatenateFn.arg_schema()[0].shape, ShapeKind::Scalar);
        assert_eq!(TextJoinFn.arg_schema()[0].shape, ShapeKind::Scalar);
        assert_eq!(TextJoinFn.arg_schema()[1].shape, ShapeKind::Scalar);
        assert_eq!(TextJoinFn.arg_schema()[2].shape, ShapeKind::Range);
        assert_eq!(TextJoinFn.arg_schema()[2].repeating, Some(1));
    }

    #[test]
    fn textjoin_omitted_ignore_empty_defaults_to_true() {
        use crate::engine::{Engine, EvalConfig};
        use formualizer_parse::parser::parse;

        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        // B1 is intentionally left blank to contrast an explicit blank reference against omitted `,,`.
        engine
            .set_cell_formula(
                "Sheet1",
                1,
                1,
                parse(r#"=TEXTJOIN("|",,"a","","b")"#).unwrap(),
            )
            .unwrap();
        engine
            .set_cell_formula("Sheet1", 2, 1, parse(r#"=TEXTJOIN("|",,"","")"#).unwrap())
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                3,
                1,
                parse(r#"=TEXTJOIN("|",B1,"a","","b")"#).unwrap(),
            )
            .unwrap();

        engine.evaluate_all().unwrap();

        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Text("a|b".into()))
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", 2, 1),
            Some(LiteralValue::Text(String::new()))
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", 3, 1),
            Some(LiteralValue::Text("a||b".into()))
        );
    }
}
