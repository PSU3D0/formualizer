use super::{super::utils::ARG_ANY_ONE, scalar_text_value};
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

// FIND(find_text, within_text, [start_num]) - case sensitive
#[derive(Debug)]
pub struct FindFn;
/// Returns the 1-based position of one text string inside another.
///
/// `FIND` is case-sensitive and does not interpret wildcard characters.
///
/// # Remarks
/// - Search is case-sensitive (`"A"` and `"a"` are different).
/// - `start_num` is 1-based and must be greater than `0`.
/// - If no match is found, returns `#VALUE!`.
/// - Errors in either argument are propagated.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Case-sensitive match"
/// formula: '=FIND("World", "Hello World")'
/// expected: 7
/// ```
///
/// ```yaml,sandbox
/// title: "Case mismatch fails"
/// formula: '=FIND("world", "Hello World")'
/// expected: "#VALUE!"
/// ```
///
/// ```yaml,docs
/// related:
///   - SEARCH
///   - EXACT
///   - TEXTBEFORE
/// faq:
///   - q: "Do wildcard characters work in FIND?"
///     a: "No. FIND treats * and ? as literal characters and matches case-sensitively."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: FIND
/// Type: FindFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: FIND(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for FindFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "FIND"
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
        _: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 2 || args.len() > 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let needle = to_text(&args[0])?;
        let hay = to_text(&args[1])?;
        let start = if args.len() == 3 {
            let n = number_like(&args[2])?;
            if n < 1 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            (n - 1) as usize
        } else {
            0
        };
        // FIND renvoie une position en CARACTERES (pas en octets) : indexer par char
        // evite la panique "char boundary" sur l'accentue et donne la position Excel.
        match char_find(&hay, &needle, start) {
            Some(idx) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
                (idx + 1) as i64,
            ))),
            None => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            ))),
        }
    }
}

// SEARCH(find_text, within_text, [start_num]) - case insensitive + simple wildcard * ?
#[derive(Debug)]
pub struct SearchFn;
/// Returns the 1-based position of one text string inside another.
///
/// `SEARCH` is case-insensitive and supports `*` and `?` wildcards.
///
/// # Remarks
/// - Search is case-insensitive.
/// - Positions count Unicode scalar values. A match can only start at a character boundary.
/// - `*` matches any sequence and `?` matches a single UTF-16 code unit.
/// - `~` before `*`, `?` or `~` matches that character literally.
/// - `start_num` is 1-based and must be greater than `0`.
/// - If no match is found, returns `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Case-insensitive search"
/// formula: '=SEARCH("world", "Hello World")'
/// expected: 7
/// ```
///
/// ```yaml,sandbox
/// title: "Wildcard pattern"
/// formula: '=SEARCH("d?ta*", "Meta Data Lake")'
/// expected: 6
/// ```
///
/// ```yaml,docs
/// related:
///   - FIND
///   - EXACT
///   - SUBSTITUTE
/// faq:
///   - q: "How are case and wildcards handled?"
///     a: "SEARCH ignores case. An asterisk matches any sequence and a question mark matches one UTF-16 code unit."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: SEARCH
/// Type: SearchFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: SEARCH(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for SearchFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "SEARCH"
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
        SearchMode::Characters.eval(args, ctx)
    }
}

pub(super) enum SearchMode {
    Characters,
    Utf16Units,
}

impl SearchMode {
    pub(super) fn eval<'b>(
        self,
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 2 || args.len() > 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        // Both SEARCH and SEARCHB match the narrow fold in UTF-16 units.
        let pattern = crate::text_collation::narrow_pattern(&to_text(&args[0])?);
        let text = crate::text_collation::narrow_search_text(&to_text(&args[1])?, &pattern);
        let needle: Vec<u16> = pattern.encode_utf16().collect();
        let characters = matches!(self, Self::Characters) && !text.is_ascii();
        let start = if args.len() == 3 {
            let n = number_like(&args[2])?;
            if n < 1 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            (n - 1) as usize
        } else {
            0
        };
        let start = if characters {
            text.chars().take(start).map(char::len_utf16).sum()
        } else {
            start
        };
        let hay: Vec<u16> = text.encode_utf16().collect();
        // start_num must point inside the text, even for an empty find_text
        if start >= hay.len() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let wildcard = |u: &u16| matches!(*u, 0x2A | 0x3F);
        let found = if needle.is_empty() {
            Some(start)
        } else if needle.iter().any(wildcard) || needle.windows(2).any(|w| w == [0x7E, 0x7E]) {
            let token = ctx.cancellation_token();
            // SEARCH cannot begin a match at the low half of a surrogate pair.
            char_wildcard_search(&needle, &hay, start, token.as_ref(), |unit| {
                !characters || !(0xDC00..=0xDFFF).contains(&unit)
            })?
        } else {
            find_chars(&hay, &needle, start)
        };
        match found {
            Some(idx) => {
                let position = if characters {
                    char::decode_utf16(hay[..idx].iter().copied()).count()
                } else {
                    idx
                };
                Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
                    (position + 1) as i64,
                )))
            }
            None => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::from_error_string("#VALUE!"),
            ))),
        }
    }
}

/// Recherche en espace CARACTERES (Excel) : position 0-based du 1er match de `needle`
/// dans `hay` a partir du caractere `start`. Indexer par char (et non par octet) evite
/// la panique "byte index is not a char boundary" sur les chaines accentuees.
fn char_find(hay: &str, needle: &str, start: usize) -> Option<usize> {
    let hay_chars: Vec<char> = hay.chars().collect();
    let needle_chars: Vec<char> = needle.chars().collect();
    find_chars(&hay_chars, &needle_chars, start)
}

/// Needles shorter than this are found by comparing windows: at most
/// `KMP_MIN_NEEDLE - 1` comparisons per position, and no table to build.
const KMP_MIN_NEEDLE: usize = 16;

/// First index `>= from` at which `needle` occurs in `hay`, in time linear in
/// both (Knuth-Morris-Pratt): both operands may be 32,767 characters, and a
/// window comparison per position is their product.
fn find_chars<T: Copy + Eq>(hay: &[T], needle: &[T], from: usize) -> Option<usize> {
    if from > hay.len() || needle.len() > hay.len() - from {
        return None;
    }
    if needle.is_empty() {
        return Some(from);
    }
    if needle.len() < KMP_MIN_NEEDLE {
        return hay[from..]
            .windows(needle.len())
            .position(|window| window == needle)
            .map(|at| from + at);
    }
    // fallback[i]: length of the longest proper prefix of `needle[..=i]` that
    // is also its suffix.
    let mut fallback = vec![0usize; needle.len()];
    let mut matched = 0;
    for i in 1..needle.len() {
        while matched > 0 && needle[i] != needle[matched] {
            matched = fallback[matched - 1];
        }
        if needle[i] == needle[matched] {
            matched += 1;
        }
        fallback[i] = matched;
    }
    let mut matched = 0;
    for (i, &unit) in hay.iter().enumerate().skip(from) {
        while matched > 0 && unit != needle[matched] {
            matched = fallback[matched - 1];
        }
        if unit == needle[matched] {
            matched += 1;
        }
        if matched == needle.len() {
            return Some(i + 1 - matched);
        }
    }
    None
}

/// A `*`-free piece of a SEARCH pattern: its characters, and which of them
/// are `?` (any one character).
struct WildcardPiece<T> {
    chars: Vec<T>,
    any: Vec<bool>,
    /// Whether any character is `?`. A piece without one is plain text,
    /// which the linear search handles.
    has_any: bool,
}

impl<T> Default for WildcardPiece<T> {
    fn default() -> Self {
        Self {
            chars: Vec::new(),
            any: Vec::new(),
            has_any: false,
        }
    }
}

impl<T> WildcardPiece<T> {
    fn push(&mut self, unit: T, any: bool) {
        self.chars.push(unit);
        self.any.push(any);
        self.has_any |= any;
    }
}

/// Split a SEARCH pattern at its unescaped `*`. `~` escapes only `*`, `?` and
/// `~`; any other tilde, and a trailing one, is a literal (the rules of
/// [`wildcard_match_units`](crate::builtins::utils::wildcard_match_units)).
/// There is always at least one piece.
fn split_wildcard_pattern<T: Copy + Eq + From<u8>>(pat: &[T]) -> Vec<WildcardPiece<T>> {
    let (star, question, tilde) = (T::from(b'*'), T::from(b'?'), T::from(b'~'));
    let mut pieces = vec![WildcardPiece::default()];
    let mut units = pat.iter().copied().peekable();
    while let Some(unit) = units.next() {
        let piece = pieces.last_mut().expect("at least one piece");
        if unit == tilde {
            match units.next_if(|&next| next == star || next == question || next == tilde) {
                Some(escaped) => piece.push(escaped, false),
                None => piece.push(tilde, false),
            }
        } else if unit == star {
            pieces.push(WildcardPiece::default());
        } else if unit == question {
            piece.push(unit, true);
        } else {
            piece.push(unit, false);
        }
    }
    pieces
}

/// Character comparisons between cancellation polls in a `?` scan.
const WILDCARD_POLL_STEPS: u64 = 1 << 16;
/// Character comparisons charged as one unit of work (a unit is about one
/// cell visit).
const WILDCARD_STEPS_PER_WORK_UNIT: u64 = 64;

/// First index `>= from` at which `piece` matches `hay`. A piece without `?`
/// is a linear search. One with `?` compares a window per position, which is
/// `O(piece * hay)` in the worst case, so that scan polls `token`: a deadline,
/// a work budget or a cancellation stops it.
fn find_piece<T: Copy + Eq>(
    hay: &[T],
    piece: &WildcardPiece<T>,
    from: usize,
    token: Option<&crate::engine::CancelToken>,
    steps: &mut u64,
    valid_start: impl Fn(T) -> bool,
) -> Result<Option<usize>, ExcelError> {
    if !piece.has_any {
        // A literal from a valid string cannot begin with a low surrogate.
        return Ok(find_chars(hay, &piece.chars, from));
    }
    let len = piece.chars.len();
    if from > hay.len() || len > hay.len() - from {
        return Ok(None);
    }
    for at in from..=hay.len() - len {
        if !valid_start(hay[at]) {
            continue;
        }
        let mismatch = hay[at..at + len]
            .iter()
            .zip(piece.chars.iter().zip(&piece.any))
            .position(|(unit, (expected, any))| !any && unit != expected);
        *steps += mismatch.map_or(len, |index| index + 1) as u64;
        if *steps >= WILDCARD_POLL_STEPS {
            let units = *steps / WILDCARD_STEPS_PER_WORK_UNIT;
            *steps = 0;
            crate::engine::cancel::checkpoint(token, units)?;
        }
        if mismatch.is_none() {
            return Ok(Some(at));
        }
    }
    Ok(None)
}

/// The 0-based position of the first match at or after `start`, where a match
/// may end anywhere in `hay`. Only the head must begin at a valid start.
/// After `*`, a piece may start at any UTF-16 unit.
///
/// The pattern is `head * piece * piece ...`. A match at `i` needs `head` at
/// `i` and then every later piece in order, each anywhere after the previous
/// one. Placing each piece at its first opportunity leaves the most text for
/// the rest, so if the pieces cannot be placed after the *first* position
/// where `head` matches, they cannot be placed after any later one either:
/// the answer is that first position or nothing. Each piece is therefore
/// searched for once, over text no earlier piece used, instead of matching
/// the whole pattern again at every start position.
fn char_wildcard_search<T: Copy + Eq + From<u8>>(
    pat: &[T],
    hay: &[T],
    start: usize,
    token: Option<&crate::engine::CancelToken>,
    valid_start: impl Fn(T) -> bool,
) -> Result<Option<usize>, ExcelError> {
    let pieces = split_wildcard_pattern(pat);
    let mut steps = 0u64;
    let mut pieces = pieces.iter();
    let Some(head) = pieces.next() else {
        return Ok(None);
    };
    let Some(found) = find_piece(hay, head, start, token, &mut steps, valid_start)? else {
        return Ok(None);
    };
    let mut after = found + head.chars.len();
    for piece in pieces {
        match find_piece(hay, piece, after, token, &mut steps, |_| true)? {
            Some(at) => after = at + piece.chars.len(),
            None => return Ok(None),
        }
    }
    Ok(Some(found))
}

// EXACT(text1,text2)
#[derive(Debug)]
pub struct ExactFn;
/// Compares two text values for exact equality.
///
/// # Remarks
/// - Comparison is case-sensitive.
/// - No wildcard semantics are applied.
/// - Non-text values are converted to text before comparison.
/// - Errors in either argument are propagated.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Exact same text"
/// formula: '=EXACT("Form", "Form")'
/// expected: true
/// ```
///
/// ```yaml,sandbox
/// title: "Case difference is not equal"
/// formula: '=EXACT("Form", "form")'
/// expected: false
/// ```
///
/// ```yaml,docs
/// related:
///   - FIND
///   - SEARCH
///   - UPPER
/// faq:
///   - q: "Does EXACT perform case-sensitive comparison?"
///     a: "Yes. EXACT compares the resulting text values with exact case and character equality."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: EXACT
/// Type: ExactFn
/// Min args: 2
/// Max args: 1
/// Variadic: false
/// Signature: EXACT(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for ExactFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "EXACT"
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
        _: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let a = to_text(&args[0])?;
        let b = to_text(&args[1])?;
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Boolean(
            a == b,
        )))
    }
}

fn number_like<'a, 'b>(a: &ArgumentHandle<'a, 'b>) -> Result<i64, ExcelError> {
    let v = scalar_like_value(a)?;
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
    crate::function_registry::register_builtin(Arc::new(FindFn));
    crate::function_registry::register_builtin(Arc::new(SearchFn));
    crate::function_registry::register_builtin(Arc::new(ExactFn));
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
    fn find_search() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(FindFn))
            .with_function(std::sync::Arc::new(SearchFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "FIND").unwrap();
        let s = ctx.context.get_function("", "SEARCH").unwrap();
        let hay = lit(LiteralValue::Text("Hello World".into()));
        let needle = lit(LiteralValue::Text("World".into()));
        assert_eq!(
            f.dispatch(
                &[
                    ArgumentHandle::new(&needle, &ctx),
                    ArgumentHandle::new(&hay, &ctx)
                ],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Int(7)
        );
        let needle2 = lit(LiteralValue::Text("world".into()));
        assert_eq!(
            s.dispatch(
                &[
                    ArgumentHandle::new(&needle2, &ctx),
                    ArgumentHandle::new(&hay, &ctx)
                ],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Int(7)
        );
    }

    /// The search SEARCH used before: the whole pattern matched again at
    /// every start position. Quadratic at best, but obviously right.
    fn reference_wildcard_search(pat: &[char], hay: &[char], start: usize) -> Option<usize> {
        (start..=hay.len())
            .find(|&i| crate::builtins::utils::wildcard_match_units(pat, &hay[i..], true))
    }

    /// Every string over `alphabet` up to `max_len` characters.
    fn strings(alphabet: &[char], max_len: usize) -> Vec<Vec<char>> {
        let mut all = vec![Vec::new()];
        let mut last = vec![Vec::new()];
        for _ in 0..max_len {
            last = last
                .iter()
                .flat_map(|prefix: &Vec<char>| {
                    alphabet.iter().map(move |&c| {
                        let mut next = prefix.clone();
                        next.push(c);
                        next
                    })
                })
                .collect();
            all.extend(last.iter().cloned());
        }
        all
    }

    #[test]
    fn wildcard_search_agrees_with_matching_at_every_position() {
        // Exhaustive over short patterns and texts drawn from the characters
        // with a meaning (`*`, `?`, `~`) and two ordinary ones.
        let alphabet = ['a', 'b', '*', '?', '~'];
        let patterns = strings(&alphabet, 4);
        let texts = strings(&alphabet, 4);
        let mut checked = 0u32;
        for pat in &patterns {
            for hay in &texts {
                for start in 0..=hay.len() {
                    assert_eq!(
                        char_wildcard_search(pat, hay, start, None, |_| true).unwrap(),
                        reference_wildcard_search(pat, hay, start),
                        "pattern {pat:?} in {hay:?} from {start}"
                    );
                    checked += 1;
                }
            }
        }
        assert!(checked > 1_000_000);
    }

    #[test]
    fn wildcard_search_agrees_on_long_repetitive_text() {
        // Long pieces take the KMP path; repetitive text is its hard case.
        let mut seed = 0x9E37_79B9_u32;
        let mut next = move |bound: u32| {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (seed >> 16) % bound
        };
        for _ in 0..300 {
            let hay: Vec<char> = (0..200 + next(200))
                .map(|_| if next(8) == 0 { 'b' } else { 'a' })
                .collect();
            let mut pat: Vec<char> = Vec::new();
            for piece in 0..1 + next(3) {
                if piece > 0 {
                    pat.push('*');
                }
                // Mostly taken from the text, so that many searches succeed.
                let len = (1 + next(40)) as usize;
                let at = next((hay.len() - len) as u32) as usize;
                pat.extend(&hay[at..at + len]);
                if next(3) == 0 {
                    let flip = pat.len() - 1 - next(len as u32) as usize;
                    pat[flip] = if next(2) == 0 { '?' } else { 'b' };
                }
            }
            let start = next(hay.len() as u32 + 1) as usize;
            assert_eq!(
                char_wildcard_search(&pat, &hay, start, None, |_| true).unwrap(),
                reference_wildcard_search(&pat, &hay, start),
                "pattern {pat:?} from {start}"
            );
            let needle: Vec<char> = pat.iter().copied().filter(|c| *c != '*').collect();
            let expected = (start..=hay.len().saturating_sub(needle.len()))
                .find(|&i| hay.len() >= needle.len() && hay[i..i + needle.len()] == needle[..]);
            assert_eq!(find_chars(&hay, &needle, start), expected, "{needle:?}");
        }
    }

    #[test]
    fn find_chars_handles_the_edges() {
        let hay: Vec<char> = "abcabc".chars().collect();
        let find = |needle: &str, from| find_chars(&hay, &needle.chars().collect::<Vec<_>>(), from);
        assert_eq!(find("", 0), Some(0));
        assert_eq!(find("", 6), Some(6));
        assert_eq!(find("", 7), None);
        assert_eq!(find("abc", 0), Some(0));
        assert_eq!(find("abc", 1), Some(3));
        assert_eq!(find("abc", 4), None);
        assert_eq!(find("abcabc", 0), Some(0));
        assert_eq!(find("abcabca", 0), None);
        let long: Vec<char> = "ab".repeat(20).chars().chain("c".chars()).collect();
        let text: Vec<char> = "ab".repeat(40).chars().chain("c".chars()).collect();
        assert_eq!(find_chars(&text, &long, 0), Some(40));
        assert_eq!(find_chars(&text, &long, 41), None);
    }

    #[test]
    fn wildcard_scan_stops_when_the_request_is_cancelled() {
        // 20,000 x 20,001 comparisons if nothing stops it.
        let hay: Vec<char> = "a".repeat(40_000).chars().collect();
        let pat: Vec<char> = "a".repeat(20_000).chars().chain("?b".chars()).collect();
        let token = crate::engine::CancelToken::new();
        token.cancel();
        let error = char_wildcard_search(&pat, &hay, 0, Some(&token), |_| true).unwrap_err();
        assert_eq!(error.kind, formualizer_common::ExcelErrorKind::Cancelled);
        // A piece without `?` is linear: it finishes without polling.
        let pat: Vec<char> = "a".repeat(20_000).chars().chain("b".chars()).collect();
        assert_eq!(
            char_wildcard_search(&pat, &hay, 0, Some(&token), |_| true),
            Ok(None)
        );
    }

    /// Regression: FIND/SEARCH must index by CHARACTER (Excel), not by byte.
    /// On multi-byte UTF-8 (accents), the old byte-based implementation returned wrong
    /// positions and, in SEARCH's wildcard scan, panicked when a byte offset landed inside
    /// a multi-byte char ("byte index N is not a char boundary").
    #[test]
    fn find_search_utf8_char_positions() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(FindFn))
            .with_function(std::sync::Arc::new(SearchFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "FIND").unwrap();
        let s = ctx.context.get_function("", "SEARCH").unwrap();
        let call =
            |func: &std::sync::Arc<dyn crate::function::Function>, needle: &str, hay: &str| {
                let n = lit(LiteralValue::Text(needle.into()));
                let h = lit(LiteralValue::Text(hay.into()));
                func.dispatch(
                    &[ArgumentHandle::new(&n, &ctx), ArgumentHandle::new(&h, &ctx)],
                    &ctx.function_context(None),
                )
                .unwrap()
                .into_literal()
            };

        // "éz": 'z' is the 2nd CHARACTER (but starts at byte 2 because 'é' is 2 bytes).
        // Byte-based FIND returned 3; the correct Excel answer is 2.
        assert_eq!(call(&f, "z", "éz"), LiteralValue::Int(2));

        // A repetitive literal takes the same linear search as FIND and
        // reports a character position even after a surrogate pair.
        let needle = format!("{}b", "a".repeat(1024));
        let hay = format!("😀{}B", "a".repeat(2048));
        assert_eq!(call(&s, &needle, &hay), LiteralValue::Int(1026));

        // SEARCH wildcard scan over an accented haystack. The byte-based loop sliced
        // &hay[1..] at offset 1 — inside 'é' — and panicked. Must return char position 1.
        assert_eq!(call(&s, "?z", "éz"), LiteralValue::Int(1));

        // '?' matches exactly one CHARACTER (not one byte) even when that char is multi-byte.
        assert_eq!(call(&s, "c?fé", "cafés"), LiteralValue::Int(1));
    }

    #[test]
    fn search_counts_scalar_positions_but_wildcards_consume_utf16_units() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SearchFn));
        let ctx = wb.interpreter();
        let eval = |formula| {
            let ast = formualizer_parse::parser::parse(formula).unwrap();
            ctx.evaluate_ast(&ast).unwrap().into_literal()
        };
        for (formula, expected) in [
            (r#"=SEARCH("x","😀x")"#, 2),
            (r#"=SEARCH("~?","😀?")"#, 2),
            (r#"=SEARCH("?","😀x",2)"#, 2),
            (r#"=SEARCH("?","😀")"#, 1),
            (r#"=SEARCH("??x","😀x")"#, 1),
            (r#"=SEARCH("?*x","😀x")"#, 1),
            (r#"=SEARCH("a*?x","a😀x")"#, 1),
            (r#"=SEARCH("?x","😀xax")"#, 3),
            ("=SEARCH(\"\u{316}\",\"a\u{305}\u{316}\")", 3),
            ("=SEARCH(\"\u{305}\u{316}\",\"a\u{316}\u{305}\")", 2),
        ] {
            assert_eq!(eval(formula), LiteralValue::Int(expected), "{formula}");
        }
        for formula in [
            r#"=SEARCH("?x","😀x")"#,
            r#"=SEARCH("x","😀x",3)"#,
            r#"=SEARCH("?","😀",2)"#,
        ] {
            assert!(
                matches!(eval(formula), LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value),
                "{formula}"
            );
        }
    }
}
