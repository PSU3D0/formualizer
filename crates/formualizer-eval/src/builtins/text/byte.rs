//! Byte-oriented (`*B`) text functions for non-DBCS locales.
//!
//! Measured in desktop Excel 16.0 build 20625 (en-GB, non-DBCS):
//! - `LENB`, `MIDB`, `REPLACEB`, `FINDB` and `SEARCHB` count UTF-16 code units,
//!   so a supplementary character (such as `😀`) counts as two units and `?` in
//!   `SEARCHB` matches one UTF-16 unit. Because Rust strings cannot hold a lone
//!   surrogate half, a `MIDB` or `REPLACEB` cut through an emoji produces `U+FFFD`
//!   (one UTF-16 unit).
//! - `LEFTB` and `RIGHTB` count characters (Unicode code points) and keep
//!   delegating to `LEFT` and `RIGHT`, matching Excel's measured behavior (for
//!   example `LEFTB("😀ab", 1)` returns `"😀"` rather than splitting the emoji).
//!   This difference is intentional and matches Excel, not an oversight.

use super::find_search_exact::{SearchMode, eval_find};
use super::len_left_right::eval_len;
use super::mid_sub_replace::{eval_mid, eval_replace};
use super::{LeftFn, RightFn};
use crate::args::ArgSchema;
use crate::builtins::utils::ARG_ANY_ONE;
use crate::function::Function;
use crate::traits::{ArgumentHandle, FunctionContext};
use formualizer_common::ExcelError;
use formualizer_macros::func_caps;

/// Finds text within text using 1-based UTF-16 code unit positions.
///
/// In a non-DBCS locale, `FINDB` matches case-sensitively and counts UTF-16 code
/// units (measured in Excel 16.0 build 20625, en-GB), so a supplementary
/// character such as `😀` occupies two positions.
///
/// ```yaml,sandbox
/// title: "Find byte-compatible text"
/// formula: '=FINDB("CD","abcDEFCD")'
/// expected: 7
/// ```
///
/// ```yaml,docs
/// related:
///   - FIND
///   - SEARCHB
///   - LENB
/// faq:
///   - q: "What unit does FINDB count in a non-DBCS locale?"
///     a: "FINDB counts UTF-16 code units, so BMP characters count as 1 and supplementary characters like emoji count as 2. DBCS locale byte weighting is not currently applied."
/// ```
#[derive(Debug)]
pub struct FindBFn;
/// [formualizer-docgen:schema:start]
/// Name: FINDB
/// Type: FindBFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: FINDB(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for FindBFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "FINDB"
    }
    fn min_args(&self) -> usize {
        2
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
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_find::<u16>(args, ctx)
    }
}

/// Returns the leftmost characters in a non-DBCS locale.
///
/// Measured in Excel 16.0 build 20625 (en-GB, non-DBCS), `LEFTB` counts
/// characters (Unicode code points) rather than UTF-16 code units and delegates
/// to `LEFT`, so it never splits a supplementary character such as `😀`.
///
/// ```yaml,sandbox
/// title: "Left byte-compatible characters"
/// formula: '=LEFTB("hello",2)'
/// expected: "he"
/// ```
///
/// ```yaml,docs
/// related:
///   - LEFT
///   - RIGHTB
///   - MIDB
/// faq:
///   - q: "Does LEFTB count UTF-16 units or split emoji?"
///     a: "No. In a non-DBCS locale, Excel's LEFTB counts characters (code points) and matches LEFT, so an emoji counts as one character and is never split."
/// ```
#[derive(Debug)]
pub struct LeftBFn;
/// [formualizer-docgen:schema:start]
/// Name: LEFTB
/// Type: LeftBFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: LEFTB(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for LeftBFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "LEFTB"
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
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        LeftFn.eval(args, ctx)
    }
}

/// Returns a numeric value for the UTF-16 code unit length of text in a non-DBCS locale.
///
/// Measured in Excel 16.0 build 20625 (en-GB, non-DBCS), `LENB` counts UTF-16
/// code units, so a supplementary character such as `😀` counts as two while
/// `LEN` counts it as one.
///
/// ```yaml,sandbox
/// title: "Length of text"
/// formula: '=LENB("abc")'
/// expected: 3
/// ```
///
/// ```yaml,docs
/// related:
///   - LEN
///   - LEFTB
///   - RIGHTB
/// faq:
///   - q: "How does LENB differ from LEN in a non-DBCS locale?"
///     a: "LENB counts UTF-16 code units (an emoji counts as 2), whereas LEN counts Unicode code points (an emoji counts as 1). Both agree on BMP characters."
/// ```
#[derive(Debug)]
pub struct LenBFn;
/// [formualizer-docgen:schema:start]
/// Name: LENB
/// Type: LenBFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: LENB(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for LenBFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "LENB"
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
        eval_len::<u16>(args, ctx)
    }
}

/// Extracts a substring by 1-based UTF-16 code unit position and length.
///
/// In a non-DBCS locale, `MIDB` indexes UTF-16 code units (measured in Excel
/// 16.0 build 20625, en-GB), so a supplementary character such as `😀` occupies
/// two units. Cutting through the middle of a supplementary character produces
/// `U+FFFD` in Formualizer's UTF-8 strings.
///
/// ```yaml,sandbox
/// title: "Middle byte-compatible characters"
/// formula: '=MIDB("abcdef",2,3)'
/// expected: "bcd"
/// ```
///
/// ```yaml,docs
/// related:
///   - MID
///   - LEFTB
///   - RIGHTB
/// faq:
///   - q: "How are positions and lengths interpreted in MIDB?"
///     a: "In a non-DBCS locale, start_num and num_bytes count UTF-16 code units, so an emoji takes two units. A slice that splits a surrogate pair yields U+FFFD."
/// ```
#[derive(Debug)]
pub struct MidBFn;
/// [formualizer-docgen:schema:start]
/// Name: MIDB
/// Type: MidBFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: MIDB(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for MidBFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "MIDB"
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
        eval_mid::<u16>(args, ctx)
    }
}

/// Replaces part of a text string by 1-based UTF-16 code unit position and length.
///
/// In a non-DBCS locale, `REPLACEB` indexes UTF-16 code units (measured in Excel
/// 16.0 build 20625, en-GB), so a supplementary character such as `😀` occupies
/// two units. If `start_num` is past the end, `new_text` is appended. If a cut
/// leaves an unpaired surrogate half in the result, it becomes `U+FFFD`; if an
/// empty insertion splits a pair and leaves both halves adjacent, the emoji is
/// preserved.
///
/// ```yaml,sandbox
/// title: "Replace byte-compatible text"
/// formula: '=REPLACEB("abcdef",3,2,"ZZ")'
/// expected: "abZZef"
/// ```
///
/// ```yaml,docs
/// related:
///   - REPLACE
///   - MIDB
///   - FINDB
/// faq:
///   - q: "What unit does REPLACEB use in a non-DBCS locale?"
///     a: "REPLACEB counts UTF-16 code units, so an emoji counts as 2. A start past the end appends new_text, and any lone surrogate half left after splicing becomes U+FFFD."
/// ```
#[derive(Debug)]
pub struct ReplaceBFn;
/// [formualizer-docgen:schema:start]
/// Name: REPLACEB
/// Type: ReplaceBFn
/// Min args: 4
/// Max args: 1
/// Variadic: false
/// Signature: REPLACEB(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for ReplaceBFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "REPLACEB"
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
        eval_replace::<u16>(args, ctx)
    }
}

/// Returns the rightmost characters in a non-DBCS locale.
///
/// Measured in Excel 16.0 build 20625 (en-GB, non-DBCS), `RIGHTB` counts
/// characters (Unicode code points) rather than UTF-16 code units and delegates
/// to `RIGHT`, so it never splits a supplementary character such as `😀`.
///
/// ```yaml,sandbox
/// title: "Right byte-compatible characters"
/// formula: '=RIGHTB("hello",2)'
/// expected: "lo"
/// ```
///
/// ```yaml,docs
/// related:
///   - RIGHT
///   - LEFTB
///   - MIDB
/// faq:
///   - q: "Does RIGHTB count UTF-16 units or split emoji?"
///     a: "No. In a non-DBCS locale, Excel's RIGHTB counts characters (code points) and matches RIGHT, so an emoji counts as one character and is never split."
/// ```
#[derive(Debug)]
pub struct RightBFn;
/// [formualizer-docgen:schema:start]
/// Name: RIGHTB
/// Type: RightBFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: RIGHTB(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for RightBFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "RIGHTB"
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
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        RightFn.eval(args, ctx)
    }
}

/// Searches text case-insensitively using 1-based UTF-16 code unit positions and wildcards.
///
/// In a non-DBCS locale, `SEARCHB` counts UTF-16 code units (measured in Excel
/// 16.0 build 20625, en-GB), so a supplementary character such as `😀` occupies
/// two units and `?` matches one UTF-16 unit. Case folding uses the narrow Excel comparison,
/// matching `SEARCH`.
///
/// ```yaml,sandbox
/// title: "Wildcard byte-compatible search"
/// formula: '=SEARCHB("d?f","abcDEF")'
/// expected: 4
/// ```
///
/// ```yaml,docs
/// related:
///   - SEARCH
///   - FINDB
///   - LENB
/// faq:
///   - q: "How do positions and wildcards work in SEARCHB?"
///     a: "SEARCHB is case-insensitive and counts UTF-16 code units in a non-DBCS locale: an emoji counts as two units and ? matches a single UTF-16 unit."
/// ```
#[derive(Debug)]
pub struct SearchBFn;
/// [formualizer-docgen:schema:start]
/// Name: SEARCHB
/// Type: SearchBFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: SEARCHB(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for SearchBFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "SEARCHB"
    }
    fn min_args(&self) -> usize {
        2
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
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        SearchMode::Utf16Units.eval(args, ctx)
    }
}

pub fn register_builtins() {
    use crate::function_registry::register_builtin;
    use std::sync::Arc;

    register_builtin(Arc::new(FindBFn));
    register_builtin(Arc::new(LeftBFn));
    register_builtin(Arc::new(LenBFn));
    register_builtin(Arc::new(MidBFn));
    register_builtin(Arc::new(ReplaceBFn));
    register_builtin(Arc::new(RightBFn));
    register_builtin(Arc::new(SearchBFn));
}

#[cfg(test)]
mod tests {
    use crate::test_workbook::TestWorkbook;
    use formualizer_common::LiteralValue;
    use formualizer_parse::parser::parse;

    fn eval(formula: &str) -> LiteralValue {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(crate::builtins::text::FindFn))
            .with_function(std::sync::Arc::new(crate::builtins::text::SearchFn))
            .with_function(std::sync::Arc::new(super::FindBFn))
            .with_function(std::sync::Arc::new(super::LeftBFn))
            .with_function(std::sync::Arc::new(super::LenBFn))
            .with_function(std::sync::Arc::new(super::MidBFn))
            .with_function(std::sync::Arc::new(super::ReplaceBFn))
            .with_function(std::sync::Arc::new(super::RightBFn))
            .with_function(std::sync::Arc::new(super::SearchBFn));
        let interp = wb.interpreter();
        let ast = parse(formula).expect("parse");
        interp.evaluate_ast(&ast).expect("eval").into_literal()
    }

    #[test]
    fn byte_functions_match_text_functions_on_bmp_text() {
        assert_eq!(eval("=LENB(\"éx\")"), LiteralValue::Int(2));
        assert_eq!(eval("=LEFTB(\"hello\",2)"), LiteralValue::Text("he".into()));
        assert_eq!(
            eval("=RIGHTB(\"hello\",2)"),
            LiteralValue::Text("lo".into())
        );
        assert_eq!(
            eval("=MIDB(\"abcdef\",2,3)"),
            LiteralValue::Text("bcd".into())
        );
        assert_eq!(
            eval("=REPLACEB(\"abcdef\",3,2,\"ZZ\")"),
            LiteralValue::Text("abZZef".into())
        );
        assert_eq!(eval("=FINDB(\"CD\",\"abcDEFCD\")"), LiteralValue::Int(7));
        assert_eq!(eval("=SEARCHB(\"d?f\",\"abcDEF\")"), LiteralValue::Int(4));
    }

    #[test]
    fn find_and_search_starts_past_usize_are_value_errors() {
        // 4,294,967,297 - 1 is 2^32, which would wrap to 0 on a 32-bit usize.
        for name in ["FIND", "FINDB", "SEARCH", "SEARCHB"] {
            for start in ["4294967297", "9223372036854775807"] {
                assert_eq!(
                    eval(&format!("={name}(\"a\",\"a\",{start})")),
                    LiteralValue::Error(formualizer_common::ExcelError::new_value()),
                    "{name} with start {start}"
                );
            }
        }
    }
}
