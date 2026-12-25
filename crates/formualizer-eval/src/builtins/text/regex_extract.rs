//! REGEXEXTRACT(text, pattern, [return_mode], [case_sensitivity])

use super::{
    super::utils::{WorkPoll, collapse_if_scalar},
    scalar_text_value,
};
use crate::args::{ArgSchema, ShapeKind};
use crate::engine::CancelToken;
use crate::engine::cancel::checkpoint_uninterruptible;
use crate::engine::resource_ledger::{ArrayTextMeter, materialized_cells_exceed};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ArgKind, CoercionPolicy, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;
use regex_automata::{MatchKind, meta, util::syntax};
use std::time::Duration;

/// The most a compiled pattern may take (`regex`'s `size_limit`), and the
/// lazy DFA's cache capacity.
const REGEX_SIZE_LIMIT: usize = 1 << 20;

/// One search reads each text byte against at most the whole compiled program,
/// so its worst case is `program bytes x text bytes` steps: when the lazy DFA
/// gives up, the PikeVM fallback runs to completion and cannot be interrupted.
/// That product is charged before the search, at one work unit per this many.
const SEARCH_PRODUCT_PER_WORK_UNIT: u64 = 4096;

/// The worst-case search time per unit of that product, in picoseconds:
/// measured at about 80 ps in a release build and 1.6 ns in a debug build
/// (`(?:a{1,100}){1,100}b` over 32,767 `a`s), with headroom for a slower host.
const SEARCH_PICOS_PER_PRODUCT: u64 = if cfg!(debug_assertions) { 4_000 } else { 250 };

/// The cost of searching with one compiled pattern.
pub(crate) struct SearchCost {
    pub(crate) token: Option<CancelToken>,
    pub(crate) program_bytes: u64,
}

impl SearchCost {
    /// Charges, before it runs, one search that reads up to `haystack_bytes`
    /// with up to `passes` passes over them. A request whose work budget the
    /// search would spend, or whose deadline the search could run past, is
    /// stopped here instead of after the search.
    pub(crate) fn charge(&self, haystack_bytes: usize, passes: u64) -> Result<(), ExcelError> {
        let product = self
            .program_bytes
            .saturating_mul(haystack_bytes as u64 + 1)
            .saturating_mul(passes);
        let units = product.div_ceil(SEARCH_PRODUCT_PER_WORK_UNIT);
        let worst_case_nanos = u128::from(product) * u128::from(SEARCH_PICOS_PER_PRODUCT) / 1000;
        let worst_case = Duration::from_nanos(u64::try_from(worst_case_nanos).unwrap_or(u64::MAX));
        checkpoint_uninterruptible(self.token.as_ref(), units, worst_case)
    }
}

pub(crate) fn build_regex(pattern: &str, case_insensitive: bool) -> Option<meta::Regex> {
    meta::Builder::new()
        .configure(
            meta::Config::new()
                .match_kind(MatchKind::LeftmostFirst)
                .utf8_empty(true)
                .nfa_size_limit(Some(REGEX_SIZE_LIMIT))
                .hybrid_cache_capacity(REGEX_SIZE_LIMIT),
        )
        .syntax(
            syntax::Config::new()
                .utf8(true)
                .case_insensitive(case_insensitive),
        )
        .build(pattern)
        .ok()
}

fn arg_schema_regexextract() -> Vec<ArgSchema> {
    (0..4)
        .map(|i| ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Any],
            required: i < 2,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        })
        .collect()
}

fn text_arg(arg: &ArgumentHandle<'_, '_>) -> Result<Result<String, ExcelError>, ExcelError> {
    Ok(Ok(match scalar_text_value(arg)? {
        LiteralValue::Text(s) => s,
        LiteralValue::Empty => String::new(),
        LiteralValue::Boolean(b) => if b { "TRUE" } else { "FALSE" }.to_string(),
        LiteralValue::Int(i) => i.to_string(),
        LiteralValue::Number(n) => crate::coercion::number_to_text(n),
        LiteralValue::Error(e) => return Ok(Err(e)),
        other => other.to_string(),
    }))
}

fn flag_from_literal(val: &LiteralValue) -> Result<i64, ExcelError> {
    let n = match val {
        LiteralValue::Empty => 0.0,
        LiteralValue::Int(i) => *i as f64,
        LiteralValue::Number(n) => *n,
        LiteralValue::Boolean(b) => f64::from(u8::from(*b)),
        LiteralValue::Text(s) => match s.trim().parse::<f64>() {
            Ok(n) if n.is_finite() => n,
            _ => return Err(ExcelError::new_value()),
        },
        LiteralValue::Error(e) => return Err(e.clone()),
        _ => return Err(ExcelError::new_value()),
    };
    if !n.is_finite() {
        return Err(ExcelError::new_value());
    }
    Ok(n.trunc() as i64)
}

fn optional_scalar(
    args: &[ArgumentHandle<'_, '_>],
    idx: usize,
) -> Result<Result<LiteralValue, ExcelError>, ExcelError> {
    let Some(arg) = args.get(idx).filter(|a| !a.is_omitted()) else {
        return Ok(Ok(LiteralValue::Empty));
    };
    match scalar_text_value(arg)? {
        LiteralValue::Error(e) => Ok(Err(e)),
        other => Ok(Ok(other)),
    }
}

macro_rules! try_excel {
    ($e:expr) => {
        match $e? {
            Ok(v) => v,
            Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
        }
    };
}

#[derive(Debug)]
pub struct RegexExtractFn;
/// Extracts substrings matching a regular expression.
///
/// # Remarks
/// - `return_mode`: `0` returns the first match (default), `1` returns all matches
///   as a horizontal array, and `2` returns the capturing groups from the first match
///   as a horizontal array.
/// - `case_sensitivity`: `0` is case-sensitive (default) and `1` is case-insensitive.
/// - Returns `#N/A` when no match is found and `#VALUE!` for an invalid pattern,
///   invalid flag, or `return_mode=2` with a pattern that has no capturing groups.
/// - Non-participating capturing groups in `return_mode=2` return empty text.
/// - Patterns use Rust `regex` syntax; PCRE2-only features such as lookaround and
///   backreferences return `#VALUE!`.
/// - A search cannot be interrupted once it starts, so each search is charged
///   against a conservative worst-case estimate (compiled pattern size times
///   text length) before it runs: under a deadline or a work budget, a search
///   whose estimate exceeds the remaining budget stops the request instead of
///   running. With a caller cancellation token, each individual search is
///   limited to 32,768 work units (4,096 byte pairs per unit). Larger
///   searches stop the request with a work-limit error before matching.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "First number in text"
/// formula: '=REGEXEXTRACT("Order 42 of 100", "[0-9]+")'
/// expected: "42"
/// ```
///
/// ```yaml,sandbox
/// title: "All numbers in text"
/// formula: '=REGEXEXTRACT("Order 42 of 100", "[0-9]+", 1)'
/// expected: '{"42","100"}'
/// ```
///
/// ```yaml,docs
/// related:
///   - TEXTSPLIT
///   - SEARCH
///   - MID
/// faq:
///   - q: "What does REGEXEXTRACT return when the pattern does not match?"
///     a: "It returns #N/A (except in return_mode 2 when the pattern has no capturing groups, which returns #VALUE!)."
///   - q: "How does REGEXEXTRACT handle capturing groups?"
///     a: "With return_mode set to 2, it returns each capturing group from the first match across a row, using empty text for groups that did not participate."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: REGEXEXTRACT
/// Type: RegexExtractFn
/// Min args: 2
/// Max args: 4
/// Variadic: false
/// Signature: REGEXEXTRACT(arg1: any@scalar, arg2: any@scalar, arg3?: any@scalar, arg4?: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg4{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for RegexExtractFn {
    func_caps!(PURE, ELEMENTWISE, MAY_SPILL);

    fn name(&self) -> &'static str {
        "REGEXEXTRACT"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_schema_regexextract);
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let text = try_excel!(text_arg(&args[0]));
        let pattern = try_excel!(text_arg(&args[1]));
        let return_mode_val = try_excel!(optional_scalar(args, 2));
        let case_mode_val = try_excel!(optional_scalar(args, 3));
        let return_mode = match flag_from_literal(&return_mode_val) {
            Ok(v) => v,
            Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let case_mode = match flag_from_literal(&case_mode_val) {
            Ok(v) => v,
            Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
        };

        let value_err = |msg: &str| {
            Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value().with_message(msg.to_string()),
            )))
        };
        if !(0..=2).contains(&return_mode) {
            return value_err("return_mode must be 0, 1 or 2");
        }
        let case_insensitive = match case_mode {
            0 => false,
            1 => true,
            _ => return value_err("case_sensitivity must be 0 or 1"),
        };
        let token = ctx.cancellation_token();
        WorkPoll::new(token.clone()).tick_and_poll()?;
        let Some(re) = build_regex(&pattern, case_insensitive) else {
            return value_err("invalid regular expression");
        };
        let cost = SearchCost {
            token,
            program_bytes: re.memory_usage().max(1) as u64,
        };

        let no_match = || {
            Ok(CalcValue::Scalar(LiteralValue::Error(ExcelError::new(
                ExcelErrorKind::Na,
            ))))
        };
        match return_mode {
            0 => {
                cost.charge(text.len(), 1)?;
                match re.find(text.as_str()) {
                    Some(m) => Ok(CalcValue::Scalar(LiteralValue::Text(
                        text[m.range()].to_string(),
                    ))),
                    None => no_match(),
                }
            }
            1 => {
                let mut text_meter = ArrayTextMeter::new(ctx.materialized_array_text_bytes());
                let max_cells = ctx.materialized_array_cells();
                let mut row: Vec<LiteralValue> = Vec::new();
                // Explicit `find` loop rather than `find_iter`: suppressing an
                // overlapping empty match can run a second search internally,
                // and every search must be charged before it starts.
                let mut start = 0usize;
                let mut last_match_end: Option<usize> = None;
                loop {
                    if start > text.len() {
                        break;
                    }
                    cost.charge(text.len() - start, 1)?;
                    let input = regex_automata::Input::new(text.as_str()).span(start..text.len());
                    let Some(m) = re.find(input) else {
                        break;
                    };
                    if m.is_empty() && last_match_end == Some(m.end()) {
                        let Some(ch) = text[start..].chars().next() else {
                            break;
                        };
                        start += ch.len_utf8();
                        continue;
                    }
                    if let Some(error) = materialized_cells_exceed(1, row.len() + 1, max_cells) {
                        return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
                    }
                    let cell = LiteralValue::Text(text[m.range()].to_string());
                    if let Err(error) = text_meter.charge(&cell) {
                        return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
                    }
                    row.push(cell);
                    last_match_end = Some(m.end());
                    if m.is_empty() {
                        let Some(ch) = text[m.end()..].chars().next() else {
                            break;
                        };
                        start = m.end() + ch.len_utf8();
                    } else {
                        start = m.end();
                    }
                }
                if row.is_empty() {
                    return no_match();
                }
                Ok(collapse_if_scalar(vec![row], ctx.date_system()))
            }
            _ => {
                let groups = re.captures_len();
                if groups < 2 {
                    return value_err("pattern has no capturing groups");
                }
                // Finding the match and resolving its groups are two passes.
                cost.charge(text.len(), 2)?;
                let mut caps = re.create_captures();
                re.captures(text.as_str(), &mut caps);
                if !caps.is_match() {
                    return no_match();
                }
                if let Some(error) =
                    materialized_cells_exceed(1, groups - 1, ctx.materialized_array_cells())
                {
                    return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
                }
                let mut text_meter = ArrayTextMeter::new(ctx.materialized_array_text_bytes());
                let mut row = Vec::with_capacity(groups - 1);
                for group in 1..groups {
                    let cell = LiteralValue::Text(
                        caps.get_group(group)
                            .map_or(String::new(), |span| text[span.range()].to_string()),
                    );
                    if let Err(error) = text_meter.charge(&cell) {
                        return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
                    }
                    row.push(cell);
                }
                Ok(collapse_if_scalar(vec![row], ctx.date_system()))
            }
        }
    }
}

pub fn register_builtins() {
    crate::function_registry::register_builtin(std::sync::Arc::new(RegexExtractFn));
}

#[cfg(test)]
mod tests {
    use crate::test_workbook::TestWorkbook;
    use formualizer_common::{ExcelErrorKind, LiteralValue};

    fn eval(formula: &str) -> LiteralValue {
        static BUILTINS: std::sync::Once = std::sync::Once::new();
        BUILTINS.call_once(crate::builtins::load_builtins);
        let ast = formualizer_parse::parser::Parser::new(formula)
            .unwrap()
            .parse()
            .unwrap();
        match TestWorkbook::new().interpreter().evaluate_ast(&ast) {
            Ok(v) => v.into_literal(),
            Err(e) => LiteralValue::Error(e),
        }
    }

    fn text(s: &str) -> LiteralValue {
        LiteralValue::Text(s.into())
    }

    fn row(items: &[&str]) -> LiteralValue {
        LiteralValue::Array(vec![items.iter().map(|s| text(s)).collect()])
    }

    fn col(items: &[&str]) -> LiteralValue {
        LiteralValue::Array(items.iter().map(|s| vec![text(s)]).collect())
    }

    fn err_kind(v: LiteralValue) -> ExcelErrorKind {
        match v {
            LiteralValue::Error(e) => e.kind,
            other => panic!("expected error, got {other:?}"),
        }
    }

    #[test]
    fn modes_case_and_omitted_args() {
        assert_eq!(eval(r#"=REGEXEXTRACT("ab 12 cd 345","\d+")"#), text("12"));
        assert_eq!(
            eval(r#"=REGEXEXTRACT("ab 12 cd 345","\d+",1)"#),
            row(&["12", "345"])
        );
        assert_eq!(eval(r#"=REGEXEXTRACT("ab 12","\d+",1)"#), text("12"));
        assert_eq!(
            eval(r#"=REGEXEXTRACT("x=1;y=2","(\w)=(\d)(z)?",2)"#),
            row(&["x", "1", ""])
        );
        assert_eq!(eval(r#"=REGEXEXTRACT("ABC","b",0,1)"#), text("B"));
        assert_eq!(eval(r#"=REGEXEXTRACT("ABC","b",,1)"#), text("B"));
        assert_eq!(eval(r#"=_xlfn.REGEXEXTRACT(12345,"3.")"#), text("34"));
    }

    #[test]
    fn unicode_spans_and_empty_matches() {
        assert_eq!(
            eval(r#"=REGEXEXTRACT("héllo wörld","\w+",1)"#),
            row(&["héllo", "wörld"])
        );
        assert_eq!(
            eval(r#"=REGEXEXTRACT("Ünïcode 42","(\w+) (\d+)",2)"#),
            row(&["Ünïcode", "42"])
        );
        assert_eq!(eval(r#"=REGEXEXTRACT("ÄB","ä",0,1)"#), text("Ä"));
        // An empty match never splits a character and is not repeated.
        assert_eq!(eval(r#"=REGEXEXTRACT("é","",1)"#), row(&["", ""]));
        assert_eq!(eval(r#"=REGEXEXTRACT("abc","x*")"#), text(""));
    }

    #[test]
    fn array_lifting() {
        assert_eq!(
            eval(r#"=REGEXEXTRACT({"a1";"b2"},"[0-9]")"#),
            col(&["1", "2"])
        );
        assert_eq!(
            eval(r#"=REGEXEXTRACT({"a1 b2";"c3 d4"},"\d+",1)"#),
            col(&["1", "3"])
        );
    }

    #[test]
    fn errors() {
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT("ABC","b")"#)),
            ExcelErrorKind::Na
        );
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT("abc","(")"#)),
            ExcelErrorKind::Value
        );
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT("abc","b",3)"#)),
            ExcelErrorKind::Value
        );
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT("abc","b",0,2)"#)),
            ExcelErrorKind::Value
        );
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT("abc","b","NaN")"#)),
            ExcelErrorKind::Value
        );
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT("abc","b",2)"#)),
            ExcelErrorKind::Value
        );
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT("xyz","b",2)"#)),
            ExcelErrorKind::Value
        );
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT(1/0,"b")"#)),
            ExcelErrorKind::Div
        );
        assert_eq!(
            err_kind(eval(r#"=REGEXEXTRACT("abc","b","bad",NA())"#)),
            ExcelErrorKind::Na
        );
    }
}
