use super::units::TextUnit;
use super::{super::utils::ARG_ANY_ONE, scalar_text_value, value_text};
use crate::args::ArgSchema;
use crate::function::Function;
use crate::traits::{ArgumentHandle, FunctionContext};
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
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

// MID(text, start_num, num_chars)
#[derive(Debug)]
pub struct MidFn;
/// Returns text extracted from a string starting at a 1-based position.
///
/// # Remarks
/// - `start_num` is 1-based; values below `1` return `#VALUE!`.
/// - `num_chars` must be non-negative; negatives return `#VALUE!`.
/// - If start is beyond the end of the text, returns an empty string.
/// - Non-text inputs are coerced to text.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Extract middle segment"
/// formula: '=MID("spreadsheet", 3, 5)'
/// expected: "reads"
/// ```
///
/// ```yaml,sandbox
/// title: "Start past end returns empty"
/// formula: '=MID("abc", 10, 2)'
/// expected: ""
/// ```
///
/// ```yaml,docs
/// related:
///   - LEFT
///   - RIGHT
///   - REPLACE
/// faq:
///   - q: "How does MID handle out-of-range start positions?"
///     a: "If start_num is beyond the text length, MID returns an empty string."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: MID
/// Type: MidFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: MID(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for MidFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "MID"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_mid::<char>(args, ctx)
    }
}

pub(super) fn eval_mid<'a, 'b, T: TextUnit>(
    args: &[ArgumentHandle<'a, 'b>],
    _ctx: &dyn FunctionContext<'b>,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    if args.len() != 3 {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value(),
        )));
    }
    let s = to_text(&args[0])?;
    let start = number_like(&args[1])?;
    let count = number_like(&args[2])?;
    if start < 1 || count < 0 {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value(),
        )));
    }
    let units = T::split(&s);
    // Checked/saturating conversions prevent 32-bit (`wasm32`) truncation of
    // large `start_num` or `num_chars` values (e.g., `2^32` wrapping to `0`).
    let Ok(start_idx) = usize::try_from(start - 1) else {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(
            String::new(),
        )));
    };
    if start_idx >= units.len() {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(
            String::new(),
        )));
    }
    let end = start_idx
        .saturating_add(usize::try_from(count).unwrap_or(usize::MAX))
        .min(units.len());
    Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(
        T::join(&units[start_idx..end]),
    )))
}

// SUBSTITUTE(text, old_text, new_text, [instance_num]) - limited semantics
#[derive(Debug)]
pub struct SubstituteFn;
/// Replaces matching text within a string.
///
/// `SUBSTITUTE` can replace all occurrences or only a specific instance.
///
/// # Remarks
/// - Matching is case-sensitive.
/// - If `old_text` is empty, the original text is returned unchanged.
/// - With `instance_num`, only that 1-based occurrence is replaced.
/// - Non-positive `instance_num` returns `#VALUE!`.
/// - Results longer than 32,767 characters return `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Replace all matches"
/// formula: '=SUBSTITUTE("a-b-a", "a", "x")'
/// expected: "x-b-x"
/// ```
///
/// ```yaml,sandbox
/// title: "Replace only second match"
/// formula: '=SUBSTITUTE("2024-01-2024", "2024", "FY24", 2)'
/// expected: "2024-01-FY24"
/// ```
///
/// ```yaml,docs
/// related:
///   - REPLACE
///   - TEXTBEFORE
///   - TEXTAFTER
/// faq:
///   - q: "Is SUBSTITUTE case-sensitive?"
///     a: "Yes. It matches old_text with exact case and replaces either all or the requested instance."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: SUBSTITUTE
/// Type: SubstituteFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: SUBSTITUTE(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for SubstituteFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "SUBSTITUTE"
    }
    fn min_args(&self) -> usize {
        3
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
        if args.len() < 3 || args.len() > 4 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let text = to_text(&args[0])?;
        let old = to_text(&args[1])?;
        let new = to_text(&args[2])?;
        if old.is_empty() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(text)));
        }
        if args.len() == 4 {
            let instance = number_like(&args[3])?;
            if instance <= 0 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            // Occurrences do not overlap: the search resumes after each one.
            let nth = usize::try_from(instance - 1).unwrap_or(usize::MAX);
            let Some((at, _)) = text.match_indices(old.as_str()).nth(nth) else {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(text)));
            };
            if let Some(error) = substituted_too_long(&text, &old, &new, 1) {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
            }
            let mut out = String::with_capacity(text.len() - old.len() + new.len());
            out.push_str(&text[..at]);
            out.push_str(&new);
            out.push_str(&text[at + old.len()..]);
            Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(out)))
        } else {
            // Each occurrence can grow the text by `new - old`. Only when the
            // most occurrences `text` has room for could pass the limit are
            // they counted, and the result is refused before `replace`
            // allocates it: 32,767 one-character matches replaced by 32,767
            // characters each is a gigabyte.
            if new.len() > old.len() {
                let most = text.len() / old.len();
                let ceiling = text
                    .len()
                    .saturating_add(most.saturating_mul(new.len() - old.len()));
                if ceiling > crate::text_limit::MAX_CELL_TEXT_CHARS {
                    let occurrences = text.matches(old.as_str()).count();
                    if let Some(error) = substituted_too_long(&text, &old, &new, occurrences) {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                    }
                }
            }
            Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(
                text.replace(&old, &new),
            )))
        }
    }
}

/// `#VALUE!` when replacing `occurrences` of `old` in `text` by `new` gives a
/// text longer than a cell can hold. Computed from the lengths alone.
fn substituted_too_long(
    text: &str,
    old: &str,
    new: &str,
    occurrences: usize,
) -> Option<ExcelError> {
    let limit = crate::text_limit::MAX_CELL_TEXT_CHARS;
    // Bytes bound UTF-16 units from above: a result within the limit in bytes
    // needs no count.
    let bytes = (text.len() - occurrences * old.len())
        .saturating_add(occurrences.saturating_mul(new.len()));
    if bytes <= limit {
        return None;
    }
    let units = (crate::text_limit::utf16_len(text)
        - occurrences * crate::text_limit::utf16_len(old))
    .saturating_add(occurrences.saturating_mul(crate::text_limit::utf16_len(new)));
    (units > limit).then(crate::text_limit::text_too_long)
}

// REPLACE(old_text, start_num, num_chars, new_text)
#[derive(Debug)]
pub struct ReplaceFn;
/// Returns text with part of a string replaced by 1-based position.
///
/// `REPLACE(old_text, start_num, num_chars, new_text)` works by character index.
///
/// # Remarks
/// - `start_num` is 1-based and must be at least `1`.
/// - `num_chars` must be non-negative.
/// - If `start_num` is past the end of `old_text`, `new_text` is appended to the end.
/// - Non-text inputs are coerced to text.
/// - Results longer than 32,767 UTF-16 code units return `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Replace middle segment"
/// formula: '=REPLACE("abcdef", 3, 2, "ZZ")'
/// expected: "abZZef"
/// ```
///
/// ```yaml,sandbox
/// title: "Insert at start"
/// formula: '=REPLACE("report", 1, 0, "Q1-")'
/// expected: "Q1-report"
/// ```
///
/// ```yaml,docs
/// related:
///   - SUBSTITUTE
///   - MID
///   - LEFT
/// faq:
///   - q: "Does REPLACE match text patterns?"
///     a: "No. REPLACE is position-based and replaces by start_num and num_chars, not by searching old text."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: REPLACE
/// Type: ReplaceFn
/// Min args: 4
/// Max args: 1
/// Variadic: false
/// Signature: REPLACE(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for ReplaceFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "REPLACE"
    }
    fn min_args(&self) -> usize {
        4
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_replace::<char>(args, ctx)
    }
}

pub(super) fn eval_replace<'a, 'b, T: TextUnit>(
    args: &[ArgumentHandle<'a, 'b>],
    _ctx: &dyn FunctionContext<'b>,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    if args.len() != 4 {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value(),
        )));
    }
    let text = to_text(&args[0])?;
    let start = number_like(&args[1])?;
    let num = number_like(&args[2])?;
    let new = to_text(&args[3])?;
    if start < 1 || num < 0 {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value(),
        )));
    }
    let mut units = T::split(&text);
    let len = units.len();
    let start_idx = usize::try_from(start - 1).unwrap_or(usize::MAX).min(len);
    // `num as usize` can truncate on 32-bit targets; saturate the sum.
    let end_idx = start_idx
        .saturating_add(usize::try_from(num).unwrap_or(usize::MAX))
        .min(len);
    let new_units = T::split(&new);
    // Excel limits the result to 32,767 UTF-16 units. Because UTF-8 byte
    // length upper-bounds UTF-16 code units, exact counting runs only when the
    // UTF-8 byte upper bound cannot rule out exceeding the limit.
    if text.len().saturating_add(new.len()) > crate::text_limit::MAX_CELL_TEXT_CHARS {
        let total = T::utf16_len(&units[..start_idx])
            .saturating_add(T::utf16_len(&new_units))
            .saturating_add(T::utf16_len(&units[end_idx..]));
        if total > crate::text_limit::MAX_CELL_TEXT_CHARS {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                crate::text_limit::text_too_long(),
            )));
        }
    }
    units.splice(start_idx..end_idx, new_units);
    Ok(crate::traits::CalcValue::Scalar(LiteralValue::Text(
        T::join(&units),
    )))
}

fn to_text<'a, 'b>(arg: &ArgumentHandle<'a, 'b>) -> Result<String, ExcelError> {
    let v = scalar_text_value(arg)?;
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
        LiteralValue::Number(f) => crate::coercion::number_to_text(f),
        LiteralValue::Int(i) => i.to_string(),
        LiteralValue::Error(e) => return Err(e),
        other => value_text(&other),
    })
}
fn number_like<'a, 'b>(arg: &ArgumentHandle<'a, 'b>) -> Result<i64, ExcelError> {
    let v = scalar_like_value(arg)?;
    Ok(match v {
        LiteralValue::Int(i) => i,
        LiteralValue::Number(f) => f as i64,
        LiteralValue::Text(t) => t.parse::<i64>().unwrap_or(0),
        LiteralValue::Boolean(b) => {
            if b {
                1
            } else {
                0
            }
        }
        LiteralValue::Empty => 0,
        LiteralValue::Error(e) => return Err(e),
        other => other.to_string().parse::<i64>().unwrap_or(0),
    })
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(MidFn));
    crate::function_registry::register_builtin(Arc::new(SubstituteFn));
    crate::function_registry::register_builtin(Arc::new(ReplaceFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_common::LiteralValue;
    use formualizer_parse::parser::{ASTNode, ASTNodeType};
    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }
    #[test]
    fn mid_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(MidFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "MID").unwrap();
        let s = lit(LiteralValue::Text("hello".into()));
        let start = lit(LiteralValue::Int(2));
        let cnt = lit(LiteralValue::Int(3));
        let out = f
            .dispatch(
                &[
                    ArgumentHandle::new(&s, &ctx),
                    ArgumentHandle::new(&start, &ctx),
                    ArgumentHandle::new(&cnt, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(out, LiteralValue::Text("ell".into()));
    }
    #[test]
    fn mid_large_count_and_start_do_not_truncate() {
        // Portability regression: 2^32 must not truncate to 0 on 32-bit targets (wasm32).
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(MidFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "MID").unwrap();
        let eval_mid_call = |text: &str, start: LiteralValue, count: LiteralValue| {
            let s = lit(LiteralValue::Text(text.into()));
            let st = lit(start);
            let cnt = lit(count);
            f.dispatch(
                &[
                    ArgumentHandle::new(&s, &ctx),
                    ArgumentHandle::new(&st, &ctx),
                    ArgumentHandle::new(&cnt, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal()
        };
        assert_eq!(
            eval_mid_call(
                "ab",
                LiteralValue::Int(1),
                LiteralValue::Number(4_294_967_296.0)
            ),
            LiteralValue::Text("ab".into())
        );
        assert_eq!(
            eval_mid_call("ab", LiteralValue::Int(1), LiteralValue::Int(i64::MAX)),
            LiteralValue::Text("ab".into())
        );
        assert_eq!(
            eval_mid_call(
                "ab",
                LiteralValue::Number(4_294_967_297.0),
                LiteralValue::Int(2)
            ),
            LiteralValue::Text(String::new())
        );
    }
    #[test]
    fn substitute_all() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SubstituteFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "SUBSTITUTE").unwrap();
        let text = lit(LiteralValue::Text("a_b_a".into()));
        let old = lit(LiteralValue::Text("_".into()));
        let new = lit(LiteralValue::Text("-".into()));
        let out = f
            .dispatch(
                &[
                    ArgumentHandle::new(&text, &ctx),
                    ArgumentHandle::new(&old, &ctx),
                    ArgumentHandle::new(&new, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(out, LiteralValue::Text("a-b-a".into()));
    }
    #[test]
    fn replace_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(ReplaceFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "REPLACE").unwrap();
        let text = lit(LiteralValue::Text("hello".into()));
        let start = lit(LiteralValue::Int(2));
        let num = lit(LiteralValue::Int(2));
        let new = lit(LiteralValue::Text("YY".into()));
        let out = f
            .dispatch(
                &[
                    ArgumentHandle::new(&text, &ctx),
                    ArgumentHandle::new(&start, &ctx),
                    ArgumentHandle::new(&num, &ctx),
                    ArgumentHandle::new(&new, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();
        assert_eq!(out, LiteralValue::Text("hYYlo".into()));
    }
}
