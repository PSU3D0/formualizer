//! Text array functions: TEXTSPLIT, VALUETOTEXT, ARRAYTOTEXT
//!
//! TEXTSPLIT: Splits text into a 2D array based on delimiters
//! VALUETOTEXT: Converts a value to text representation
//! ARRAYTOTEXT: Converts an array to text representation

use super::{
    super::utils::{WorkPoll, collapse_if_scalar},
    delimiter_texts, delimiters_value, first_element, scalar_text_value, value_text,
};
use crate::args::{ArgSchema, ShapeKind};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ArgKind, CoercionPolicy, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;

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
// TEXTSPLIT - Split text into 2D array based on delimiters
// ============================================================================

fn arg_textsplit() -> Vec<ArgSchema> {
    vec![
        // text
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Any],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        },
        // col_delimiter
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Any],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        },
        // row_delimiter (optional)
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Any],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        },
        // ignore_empty (optional, default FALSE)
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
        // match_mode (optional, default 0)
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Number],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: Some(LiteralValue::Number(0.0)),
        },
        // pad_with (optional, default #N/A)
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Any],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: Some(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na))),
        },
    ]
}

/// Lowercases `text` one character at a time, so every character of the
/// result is known to come from one character of `text`.
fn fold_case(text: &str) -> String {
    text.chars().flat_map(char::to_lowercase).collect()
}

/// A text to search, and for a case-insensitive search the offsets of its
/// characters: lowercasing can change a character's length (`ẞ` is three
/// bytes, `ß` two; `İ` becomes two characters), so an offset in the
/// lowercased text is not one in the original.
struct Haystack<'t> {
    text: &'t str,
    /// The lowercased text and, for each character of `text` and its end,
    /// `(offset in the lowercased text, offset in text)`.
    folded: Option<(String, Vec<(usize, usize)>)>,
}

impl<'t> Haystack<'t> {
    fn new(text: &'t str, case_insensitive: bool) -> Self {
        let folded = case_insensitive.then(|| {
            let mut out = String::with_capacity(text.len());
            let mut offsets = Vec::with_capacity(text.len() + 1);
            for (at, ch) in text.char_indices() {
                offsets.push((out.len(), at));
                out.extend(ch.to_lowercase());
            }
            offsets.push((out.len(), text.len()));
            (out, offsets)
        });
        Self { text, folded }
    }

    fn searched(&self) -> &str {
        self.folded.as_ref().map_or(self.text, |(text, _)| text)
    }

    /// The offset in the original text of an offset in the searched text, or
    /// `None` when it falls inside the lowercase form of one character.
    fn original_offset(&self, searched: usize) -> Option<usize> {
        match &self.folded {
            None => Some(searched),
            Some((_, offsets)) => offsets
                .binary_search_by_key(&searched, |&(folded, _)| folded)
                .ok()
                .map(|index| offsets[index].1),
        }
    }
}

/// A delimiter match: `(start, end)` in the searched text and `(start, end)`
/// in the original.
type Match = ((usize, usize), (usize, usize));

/// Split text using any of the delimiters, with optional case-insensitive
/// matching. `delimiters` are already lowercased ([`fold_case`]) when it is.
/// The earliest match wins, and of several at one position the first listed.
fn split_by_delimiters(
    text: &str,
    delimiters: &[String],
    case_insensitive: bool,
    poll: &mut WorkPoll,
) -> Result<Vec<String>, ExcelError> {
    if delimiters.is_empty() {
        return Ok(vec![text.to_string()]);
    }

    let mut result = Vec::new();
    let mut cursor = 0;
    visit_matches(text, delimiters, case_insensitive, poll, |start, end| {
        result.push(text[cursor..start].to_owned());
        cursor = end;
        true
    })?;
    if !text.is_empty() {
        result.push(text[cursor..].to_owned());
    }
    Ok(result)
}

/// Visit non-overlapping matches in the original text. Stop when the
/// visitor returns false, e.g. after the requested positive instance.
pub(super) fn visit_matches(
    text: &str,
    delimiters: &[String],
    case_insensitive: bool,
    poll: &mut WorkPoll,
    mut visit: impl FnMut(usize, usize) -> bool,
) -> Result<(), ExcelError> {
    poll.tick_and_poll()?;
    let haystack = Haystack::new(text, case_insensitive);
    let mut cursor = 0;
    // Each delimiter's next whole-character match at or after the cursor, or
    // `Some(None)` when there is none in the rest of the text. A delimiter is
    // searched for again only once the cursor has passed its cached match, so
    // each one scans the text about once whatever the order of the list.
    let mut next: Vec<Option<Option<Match>>> = vec![None; delimiters.len()];

    while cursor < haystack.searched().len() {
        // (start, end) in the searched text; (start, end) in the original.
        let mut earliest: Option<Match> = None;

        for (index, delim) in delimiters.iter().enumerate() {
            poll.tick()?;
            if delim.is_empty() {
                continue;
            }
            let found = match next[index] {
                Some(Some(found)) if found.0.0 >= cursor => Some(found),
                Some(None) => None,
                _ => {
                    let found = find_from(&haystack, cursor, delim, poll)?;
                    next[index] = Some(found);
                    found
                }
            };
            // Of several matches at one position the first listed wins.
            if let Some(found) = found
                && earliest.is_none_or(|best| found.0.0 < best.0.0)
            {
                earliest = Some(found);
                if found.0.0 == cursor {
                    break;
                }
            }
        }

        let Some(((_, end), (original_start, original_end))) = earliest else {
            break;
        };
        if !visit(original_start, original_end) {
            break;
        }
        cursor = end;
    }
    Ok(())
}

pub(super) fn fold_delimiters(
    delimiters: &mut [String],
    poll: &mut WorkPoll,
    budget: u64,
) -> Result<(), ExcelError> {
    let mut meter = crate::engine::resource_ledger::ArrayTextMeter::new(budget);
    for delimiter in delimiters {
        poll.advance((delimiter.len() / 16) as u64 + 1)?;
        *delimiter = fold_case(delimiter);
        meter.charge_bytes(delimiter.len() as u64, 1)?;
    }
    Ok(())
}

/// The first match of `delim` (not empty) at or after `from` in the searched
/// text that starts and ends on a character of the original.
fn find_from(
    haystack: &Haystack<'_>,
    mut from: usize,
    delim: &str,
    poll: &mut WorkPoll,
) -> Result<Option<Match>, ExcelError> {
    let searched = haystack.searched();
    while from < searched.len() {
        let found = searched[from..].find(delim);
        let scanned = found.map_or(searched.len() - from, |at| at + delim.len());
        poll.advance((scanned / 16) as u64 + 1)?;
        let Some(at) = found else {
            return Ok(None);
        };
        let start = from + at;
        let end = start + delim.len();
        if let (Some(original_start), Some(original_end)) = (
            haystack.original_offset(start),
            haystack.original_offset(end),
        ) {
            return Ok(Some(((start, end), (original_start, original_end))));
        }
        // The match splits the lowercase form of one character; resume at
        // the next character of the searched text.
        from = start + searched[start..].chars().next().map_or(1, char::len_utf8);
    }
    Ok(None)
}

/// TEXTSPLIT's parameters with the delimiter arguments marked as taking
/// arrays: a call is lifted over its other arguments only.
static TEXTSPLIT_LIFT: std::sync::LazyLock<Vec<ArgSchema>> = std::sync::LazyLock::new(|| {
    let mut schema = arg_textsplit();
    schema[1].shape = ShapeKind::Range;
    schema[2].shape = ShapeKind::Range;
    schema
});

fn row_delimiters(
    args: &[ArgumentHandle<'_, '_>],
    ctx: &dyn FunctionContext<'_>,
) -> Result<Vec<String>, ExcelError> {
    match args.get(2) {
        Some(arg) => delimiter_texts(arg, ctx, false),
        None => Ok(Vec::new()),
    }
}

#[derive(Debug)]
pub struct TextSplitFn;
/// Splits text into a dynamic 2D array by column and optional row delimiters.
///
/// `TEXTSPLIT` supports multiple delimiters, optional case-insensitive matching, and output padding.
///
/// # Remarks
/// - Column delimiter is required; row delimiter is optional.
/// - `match_mode=0` is case-sensitive, `match_mode=1` is case-insensitive.
/// - `ignore_empty=TRUE` drops empty segments created by adjacent delimiters.
/// - Rows are padded to equal width using `pad_with` (default `#N/A`).
/// - A range or array of texts splits each element on its own and returns the first value of
///   each split, as Excel does (it cannot return an array of arrays).
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Split CSV row"
/// formula: '=TEXTSPLIT("A,B,C", ",")'
/// expected: "{A,B,C}"
/// ```
///
/// ```yaml,sandbox
/// title: "Row and column split with padding"
/// formula: '=TEXTSPLIT("A,B;C", ",", ";")'
/// expected: "{A,B;C,#N/A}"
/// ```
///
/// ```yaml,docs
/// related:
///   - TEXTBEFORE
///   - TEXTAFTER
///   - TEXTJOIN
/// faq:
///   - q: "Is delimiter matching case-sensitive?"
///     a: "Yes by default; set match_mode to 1 for case-insensitive delimiter matching."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: TEXTSPLIT
/// Type: TextSplitFn
/// Min args: 2
/// Max args: 6
/// Variadic: false
/// Signature: TEXTSPLIT(arg1: any@scalar, arg2: any@scalar, arg3?: any@scalar, arg4?: logical@scalar, arg5?: number@scalar, arg6?: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg4{kinds=logical,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}; arg5{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg6{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for TextSplitFn {
    func_caps!(PURE, MAY_SPILL);

    fn name(&self) -> &'static str {
        "TEXTSPLIT"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_textsplit);
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // A text argument of several cells splits each cell on its own; each
        // element contributes the first value of its split.
        if crate::lift::has_multi_cell_scalar_argument(args, &TEXTSPLIT_LIFT) {
            // Snapshot each delimiter list once, propagating errors without
            // falling back to another conversion of the same argument.
            let lifted = args
                .iter()
                .enumerate()
                .map(|(index, arg)| {
                    let value = match index {
                        1 | 2 => Ok(delimiters_value(arg, ctx)?),
                        _ => arg.value(),
                    };
                    Ok(arg.with_fixed_value(value))
                })
                .collect::<Result<Vec<_>, ExcelError>>()?;
            if let Some(result) =
                crate::lift::lift_scalar_arguments(self, self.caps(), &lifted, &TEXTSPLIT_LIFT, ctx)
            {
                return result;
            }
        }

        // Get text to split
        let text_val = scalar_text_value(&args[0])?;
        let text = match text_val {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => value_text(&other),
        };

        // Get column delimiters
        let mut col_delimiters = delimiter_texts(&args[1], ctx, false)?;

        // Get optional row delimiters
        let mut row_delimiters = row_delimiters(args, ctx)?;

        // Get ignore_empty (default FALSE)
        let ignore_empty = if args.len() > 3 {
            match scalar_like_value(&args[3])? {
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                LiteralValue::Boolean(b) => b,
                LiteralValue::Number(n) => n != 0.0,
                LiteralValue::Int(i) => i != 0,
                _ => false,
            }
        } else {
            false
        };

        // Get match_mode (default 0 = case-sensitive)
        let case_insensitive = if args.len() > 4 {
            match scalar_like_value(&args[4])? {
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                LiteralValue::Number(n) => n.trunc() as i32 == 1,
                LiteralValue::Int(i) => i == 1,
                _ => false,
            }
        } else {
            false
        };

        // Get pad_with (default #N/A)
        let pad_with = if args.len() > 5 {
            scalar_like_value(&args[5])?
        } else {
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na))
        };

        let mut poll = WorkPoll::new(ctx.cancellation_token());
        if case_insensitive {
            fold_delimiters(
                &mut col_delimiters,
                &mut poll,
                ctx.materialized_array_text_bytes(),
            )?;
            fold_delimiters(
                &mut row_delimiters,
                &mut poll,
                ctx.materialized_array_text_bytes(),
            )?;
        }

        // First, split by row delimiters (if any)
        let row_parts = if row_delimiters.is_empty() {
            vec![text.clone()]
        } else {
            split_by_delimiters(&text, &row_delimiters, case_insensitive, &mut poll)?
        };

        // Then split each row by column delimiters
        let mut rows: Vec<Vec<LiteralValue>> = Vec::new();
        let mut max_cols = 0;

        for row_text in row_parts {
            poll.tick()?;
            if ignore_empty && row_text.is_empty() {
                continue;
            }

            let col_parts =
                split_by_delimiters(&row_text, &col_delimiters, case_insensitive, &mut poll)?;

            let row: Vec<LiteralValue> = if ignore_empty {
                col_parts
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .map(LiteralValue::Text)
                    .collect()
            } else {
                col_parts.into_iter().map(LiteralValue::Text).collect()
            };

            if !row.is_empty() {
                max_cols = max_cols.max(row.len());
                rows.push(row);
            }
        }

        // Handle empty result
        if rows.is_empty() {
            return Ok(CalcValue::Scalar(LiteralValue::Text(String::new())));
        }

        // The pieces are bounded by the text, the padded grid is not: a row
        // of `n` pieces and `n` rows of one make `n x n` cells.
        if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
            rows.len(),
            max_cols,
            ctx.materialized_array_cells(),
        ) {
            return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
        }
        if let LiteralValue::Text(pad) = &pad_with {
            let padded: u64 = rows.iter().map(|row| (max_cols - row.len()) as u64).sum();
            if let Err(error) = crate::engine::resource_ledger::ArrayTextMeter::new(
                ctx.materialized_array_text_bytes(),
            )
            .charge_bytes(pad.len() as u64, padded)
            {
                return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
            }
        }

        // Pad rows to same width
        for row in &mut rows {
            poll.advance((max_cols - row.len()) as u64 + 1)?;
            while row.len() < max_cols {
                row.push(pad_with.clone());
            }
        }

        Ok(collapse_if_scalar(rows, ctx.date_system()))
    }
}

// ============================================================================
// VALUETOTEXT - Convert value to text representation
// ============================================================================

fn arg_valuetotext() -> Vec<ArgSchema> {
    vec![
        // value
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Any],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        },
        // format (optional, default 0=concise)
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Number],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: Some(LiteralValue::Number(0.0)),
        },
    ]
}

/// Convert a single value to its text representation
fn value_to_text_repr(v: &LiteralValue, strict: bool) -> String {
    match v {
        LiteralValue::Text(s) => {
            if strict {
                format!("\"{}\"", s)
            } else {
                s.clone()
            }
        }
        LiteralValue::Number(n) => crate::coercion::number_to_text(*n),
        LiteralValue::Int(i) => i.to_string(),
        LiteralValue::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        LiteralValue::Empty => String::new(),
        LiteralValue::Error(e) => e.to_string(),
        LiteralValue::Array(arr) => {
            // For arrays, use array syntax
            let rows: Vec<String> = arr
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|cell| value_to_text_repr(cell, strict))
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .collect();
            format!("{{{}}}", rows.join(";"))
        }
        LiteralValue::Date(d) => d.format("%Y-%m-%d").to_string(),
        LiteralValue::DateTime(dt) => dt.format("%Y-%m-%d %H:%M:%S").to_string(),
        LiteralValue::Time(t) => t.format("%H:%M:%S").to_string(),
        LiteralValue::Duration(dur) => {
            let total_secs = dur.num_seconds();
            let hours = total_secs / 3600;
            let mins = (total_secs % 3600) / 60;
            let secs = total_secs % 60;
            format!("{}:{:02}:{:02}", hours, mins, secs)
        }
        LiteralValue::Pending => String::new(),
    }
}

#[derive(Debug)]
pub struct ValueToTextFn;
/// Converts a value to text representation.
///
/// `VALUETOTEXT(value, [format])` supports concise (`0`) and strict (`1`) modes.
///
/// # Remarks
/// - Concise mode (`0`) returns natural text for scalars.
/// - Strict mode (`1`) adds explicit quoting for text and serializes arrays with braces.
/// - In concise mode, error values are propagated as errors.
/// - In strict mode, error values are rendered as their error text.
/// - Results longer than 32,767 characters return `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Concise text conversion"
/// formula: '=VALUETOTEXT(123)'
/// expected: "123"
/// ```
///
/// ```yaml,sandbox
/// title: "Strict quoting for text"
/// formula: '=VALUETOTEXT("hello", 1)'
/// expected: '"hello"'
/// ```
///
/// ```yaml,docs
/// related:
///   - ARRAYTOTEXT
///   - TEXT
///   - VALUE
/// faq:
///   - q: "How are errors handled in concise vs strict mode?"
///     a: "Concise mode returns the error, while strict mode converts the error to its text form."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: VALUETOTEXT
/// Type: ValueToTextFn
/// Min args: 1
/// Max args: 2
/// Variadic: false
/// Signature: VALUETOTEXT(arg1: any@scalar, arg2?: number@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ValueToTextFn {
    func_caps!(PURE);

    fn name(&self) -> &'static str {
        "VALUETOTEXT"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_valuetotext);
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Get value
        let value = scalar_text_value(&args[0])?;

        // Get format (0=concise, 1=strict)
        let format = if args.len() > 1 {
            match scalar_like_value(&args[1])? {
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                LiteralValue::Number(n) => n.trunc() as i32,
                LiteralValue::Int(i) => i as i32,
                _ => 0,
            }
        } else {
            0
        };

        let strict = format == 1;

        // Handle error propagation for the value itself
        if let LiteralValue::Error(e) = &value {
            // In strict mode, errors become their text representation
            // In concise mode, propagate the error
            if strict {
                return Ok(CalcValue::Scalar(LiteralValue::Text(e.to_string())));
            } else {
                return Ok(CalcValue::Scalar(LiteralValue::Error(e.clone())));
            }
        }

        // Strict mode quotes text, so the result can be longer than the
        // value: Excel limits it to 32,767 characters.
        let result = crate::text_limit::checked_text(value_to_text_repr(&value, strict))?;
        Ok(CalcValue::Scalar(LiteralValue::Text(result)))
    }
}

// ============================================================================
// ARRAYTOTEXT - Convert array to text representation
// ============================================================================

fn arg_arraytotext() -> Vec<ArgSchema> {
    vec![
        // array
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Any, ArgKind::Range],
            required: true,
            by_ref: false,
            shape: ShapeKind::Range,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        },
        // format (optional, default 0=concise)
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Number],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: Some(LiteralValue::Number(0.0)),
        },
    ]
}

#[derive(Debug)]
pub struct ArrayToTextFn;
/// Converts an array or range into a text representation.
///
/// `ARRAYTOTEXT(array, [format])` supports concise (`0`) and strict (`1`) output styles.
///
/// # Remarks
/// - Strict mode returns brace-delimited array syntax with row/column separators.
/// - Concise mode flattens all values into a comma-space list.
/// - Cells are converted using the same scalar text rules used by `VALUETOTEXT`.
/// - Errors in scalar-only input propagate immediately.
/// - Results longer than 32,767 characters return `#VALUE!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Concise flattened output"
/// formula: '=ARRAYTOTEXT({1,2,3})'
/// expected: "1, 2, 3"
/// ```
///
/// ```yaml,sandbox
/// title: "Strict 2D representation"
/// formula: '=ARRAYTOTEXT({1,2;3,4}, 1)'
/// expected: "{1,2;3,4}"
/// ```
///
/// ```yaml,docs
/// related:
///   - VALUETOTEXT
///   - TEXTJOIN
///   - TEXTSPLIT
/// faq:
///   - q: "What changes when format is 1?"
///     a: "Format 1 returns brace-delimited array syntax; format 0 flattens values into a comma-space list."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: ARRAYTOTEXT
/// Type: ArrayToTextFn
/// Min args: 1
/// Max args: 2
/// Variadic: false
/// Signature: ARRAYTOTEXT(arg1: any|range@range, arg2?: number@scalar)
/// Arg schema: arg1{kinds=any|range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ArrayToTextFn {
    func_caps!(PURE);

    fn name(&self) -> &'static str {
        "ARRAYTOTEXT"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_arraytotext);
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Get format (0=concise, 1=strict)
        let format = if args.len() > 1 {
            match scalar_like_value(&args[1])? {
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                LiteralValue::Number(n) => n.trunc() as i32,
                LiteralValue::Int(i) => i as i32,
                _ => 0,
            }
        } else {
            0
        };

        let strict = format == 1;

        // Try to get array from argument
        let rows: Vec<Vec<LiteralValue>> = if let Ok(rv) = args[0].range_view() {
            if let Some(e) = rv.materialization_error() {
                return Ok(CalcValue::Scalar(LiteralValue::Error(e)));
            }
            let (num_rows, num_cols) = rv.dims();
            let mut result = Vec::with_capacity(num_rows);
            for r in 0..num_rows {
                let mut row = Vec::with_capacity(num_cols);
                for c in 0..num_cols {
                    row.push(rv.get_cell(r, c));
                }
                result.push(row);
            }
            result
        } else {
            let cv = args[0].value_for_text()?;
            match cv.into_literal() {
                LiteralValue::Array(arr) => arr,
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                other => vec![vec![other]],
            }
        };

        // Excel limits the result to 32,767 characters. The text is assembled
        // under that limit, so a large array is refused at the element that
        // passes it instead of being rendered in full first.
        let mut result = crate::text_limit::LimitedText::new();
        if strict {
            // Strict format: {value;value;...} with rows separated by semicolons
            // and columns by commas, with strings quoted
            result.push_str("{")?;
            for (r, row) in rows.iter().enumerate() {
                if r > 0 {
                    result.push_str(";")?;
                }
                for (c, cell) in row.iter().enumerate() {
                    if c > 0 {
                        result.push_str(",")?;
                    }
                    result.push_str(&value_to_text_repr(cell, true))?;
                }
            }
            result.push_str("}")?;
        } else {
            // Concise format: comma-separated values (all cells flattened)
            for (i, cell) in rows.iter().flatten().enumerate() {
                if i > 0 {
                    result.push_str(", ")?;
                }
                result.push_str(&value_to_text_repr(cell, false))?;
            }
        }

        Ok(CalcValue::Scalar(LiteralValue::Text(result.into_string())))
    }
}

// ============================================================================
// Registration
// ============================================================================

pub fn register_builtins() {
    use crate::function_registry::register_builtin;
    use std::sync::Arc;

    register_builtin(Arc::new(TextSplitFn));
    register_builtin(Arc::new(ValueToTextFn));
    register_builtin(Arc::new(ArrayToTextFn));
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_parse::parser::{ASTNode, ASTNodeType};
    use std::sync::Arc;

    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    /// [`split_by_delimiters`] by brute force: at the first character of the
    /// original from the cursor on where a delimiter matches whole characters
    /// (case-folded in mode 1), the first delimiter listed that matches there.
    fn split_by_brute_force(text: &str, delimiters: &[String], fold: bool) -> Vec<String> {
        let folded = |s: &str| if fold { fold_case(s) } else { s.to_string() };
        let bounds: Vec<usize> = text
            .char_indices()
            .map(|(at, _)| at)
            .chain([text.len()])
            .collect();
        let mut result = Vec::new();
        let mut cursor = 0;
        let mut ended_on_delimiter = false;
        while cursor < text.len() {
            let found = bounds.iter().filter(|&&s| s >= cursor).find_map(|&s| {
                delimiters.iter().filter(|d| !d.is_empty()).find_map(|d| {
                    bounds
                        .iter()
                        .find(|&&e| e > s && folded(&text[s..e]) == *d)
                        .map(|&e| (s, e))
                })
            });
            match found {
                Some((start, end)) => {
                    result.push(text[cursor..start].to_string());
                    cursor = end;
                    ended_on_delimiter = true;
                }
                None => {
                    result.push(text[cursor..].to_string());
                    ended_on_delimiter = false;
                    break;
                }
            }
        }
        if ended_on_delimiter && cursor == text.len() {
            result.push(String::new());
        }
        result
    }

    #[test]
    fn split_by_delimiters_matches_brute_force() {
        // Regression guard for the next-match cache (draft 40): passes before
        // and after it. Every text of up to four characters, both modes.
        let alphabet = [
            "a", "A", "i", "\u{130}", "\u{212a}", "k", ",", "\u{df}", "\u{1e9e}", "\u{307}",
        ];
        let lists: &[&[&str]] = &[
            &["a"],
            &[","],
            &["a", "aa"],
            &["aa", "a"],
            &["x", "a"],
            &["xx", "aa", "x", "a"],
            &["ka", ","],
            &["ai", "ia", "i"],
            &["i"],
            &["i\u{307}"],
            &["\u{307}", "i"],
            &["\u{df}"],
            &["k", "", ","],
        ];
        let mut texts = vec![String::new()];
        let mut last = vec![String::new()];
        for _ in 0..4 {
            last = last
                .iter()
                .flat_map(|t| alphabet.iter().map(move |c| format!("{t}{c}")))
                .collect();
            texts.extend(last.iter().cloned());
        }
        for fold in [false, true] {
            for list in lists {
                let delimiters: Vec<String> = list
                    .iter()
                    .map(|d| if fold { fold_case(d) } else { d.to_string() })
                    .collect();
                for text in &texts {
                    let mut poll = WorkPoll::new(None);
                    assert_eq!(
                        split_by_delimiters(text, &delimiters, fold, &mut poll).unwrap(),
                        split_by_brute_force(text, &delimiters, fold),
                        "{text:?} split on {list:?}, case-insensitive: {fold}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_valuetotext_concise() {
        let wb = TestWorkbook::new().with_function(Arc::new(ValueToTextFn));
        let ctx = interp(&wb);
        let f = ctx.context.get_function("", "VALUETOTEXT").unwrap();

        // Test number
        let num = lit(LiteralValue::Number(123.0));
        let args = vec![ArgumentHandle::new(&num, &ctx)];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "123"),
            v => panic!("unexpected {v:?}"),
        }

        // Test text (concise = no quotes)
        let text = lit(LiteralValue::Text("hello".to_string()));
        let args = vec![ArgumentHandle::new(&text, &ctx)];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "hello"),
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_valuetotext_strict() {
        let wb = TestWorkbook::new().with_function(Arc::new(ValueToTextFn));
        let ctx = interp(&wb);
        let f = ctx.context.get_function("", "VALUETOTEXT").unwrap();

        // Test text with strict format (quotes)
        let text = lit(LiteralValue::Text("hello".to_string()));
        let format = lit(LiteralValue::Number(1.0));
        let args = vec![
            ArgumentHandle::new(&text, &ctx),
            ArgumentHandle::new(&format, &ctx),
        ];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "\"hello\""),
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_arraytotext_concise() {
        let wb = TestWorkbook::new().with_function(Arc::new(ArrayToTextFn));
        let ctx = interp(&wb);
        let f = ctx.context.get_function("", "ARRAYTOTEXT").unwrap();

        // Test simple array
        let arr = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Number(1.0),
            LiteralValue::Number(2.0),
            LiteralValue::Number(3.0),
        ]]));
        let args = vec![ArgumentHandle::new(&arr, &ctx)];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "1, 2, 3"),
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_arraytotext_strict() {
        let wb = TestWorkbook::new().with_function(Arc::new(ArrayToTextFn));
        let ctx = interp(&wb);
        let f = ctx.context.get_function("", "ARRAYTOTEXT").unwrap();

        // Test 2D array with strict format
        let arr = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Number(1.0), LiteralValue::Number(2.0)],
            vec![LiteralValue::Number(3.0), LiteralValue::Number(4.0)],
        ]));
        let format = lit(LiteralValue::Number(1.0));
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&format, &ctx),
        ];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Text(s) => assert_eq!(s, "{1,2;3,4}"),
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_textsplit_basic() {
        let wb = TestWorkbook::new().with_function(Arc::new(TextSplitFn));
        let ctx = interp(&wb);
        let f = ctx.context.get_function("", "TEXTSPLIT").unwrap();

        // Test simple split
        let text = lit(LiteralValue::Text("a,b,c".to_string()));
        let delim = lit(LiteralValue::Text(",".to_string()));
        let args = vec![
            ArgumentHandle::new(&text, &ctx),
            ArgumentHandle::new(&delim, &ctx),
        ];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Array(arr) => {
                assert_eq!(arr.len(), 1);
                assert_eq!(arr[0].len(), 3);
                assert_eq!(arr[0][0], LiteralValue::Text("a".to_string()));
                assert_eq!(arr[0][1], LiteralValue::Text("b".to_string()));
                assert_eq!(arr[0][2], LiteralValue::Text("c".to_string()));
            }
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_textsplit_2d() {
        let wb = TestWorkbook::new().with_function(Arc::new(TextSplitFn));
        let ctx = interp(&wb);
        let f = ctx.context.get_function("", "TEXTSPLIT").unwrap();

        // Test 2D split with row and column delimiters
        let text = lit(LiteralValue::Text("a,b;c,d".to_string()));
        let col_delim = lit(LiteralValue::Text(",".to_string()));
        let row_delim = lit(LiteralValue::Text(";".to_string()));
        let args = vec![
            ArgumentHandle::new(&text, &ctx),
            ArgumentHandle::new(&col_delim, &ctx),
            ArgumentHandle::new(&row_delim, &ctx),
        ];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Array(arr) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0].len(), 2);
                assert_eq!(arr[0][0], LiteralValue::Text("a".to_string()));
                assert_eq!(arr[0][1], LiteralValue::Text("b".to_string()));
                assert_eq!(arr[1][0], LiteralValue::Text("c".to_string()));
                assert_eq!(arr[1][1], LiteralValue::Text("d".to_string()));
            }
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_textsplit_ignore_empty() {
        let wb = TestWorkbook::new().with_function(Arc::new(TextSplitFn));
        let ctx = interp(&wb);
        let f = ctx.context.get_function("", "TEXTSPLIT").unwrap();

        // Test with consecutive delimiters and ignore_empty=TRUE
        let text = lit(LiteralValue::Text("a,,b".to_string()));
        let delim = lit(LiteralValue::Text(",".to_string()));
        let row_delim = lit(LiteralValue::Empty);
        let ignore_empty = lit(LiteralValue::Boolean(true));
        let args = vec![
            ArgumentHandle::new(&text, &ctx),
            ArgumentHandle::new(&delim, &ctx),
            ArgumentHandle::new(&row_delim, &ctx),
            ArgumentHandle::new(&ignore_empty, &ctx),
        ];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Array(arr) => {
                assert_eq!(arr.len(), 1);
                assert_eq!(arr[0].len(), 2);
                assert_eq!(arr[0][0], LiteralValue::Text("a".to_string()));
                assert_eq!(arr[0][1], LiteralValue::Text("b".to_string()));
            }
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_textsplit_case_insensitive() {
        let wb = TestWorkbook::new().with_function(Arc::new(TextSplitFn));
        let ctx = interp(&wb);
        let f = ctx.context.get_function("", "TEXTSPLIT").unwrap();

        // Test case-insensitive matching
        let text = lit(LiteralValue::Text("aXbxc".to_string()));
        let delim = lit(LiteralValue::Text("X".to_string()));
        let row_delim = lit(LiteralValue::Empty);
        let ignore_empty = lit(LiteralValue::Boolean(false));
        let match_mode = lit(LiteralValue::Number(1.0)); // case-insensitive
        let args = vec![
            ArgumentHandle::new(&text, &ctx),
            ArgumentHandle::new(&delim, &ctx),
            ArgumentHandle::new(&row_delim, &ctx),
            ArgumentHandle::new(&ignore_empty, &ctx),
            ArgumentHandle::new(&match_mode, &ctx),
        ];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Array(arr) => {
                assert_eq!(arr.len(), 1);
                assert_eq!(arr[0].len(), 3);
                assert_eq!(arr[0][0], LiteralValue::Text("a".to_string()));
                assert_eq!(arr[0][1], LiteralValue::Text("b".to_string()));
                assert_eq!(arr[0][2], LiteralValue::Text("c".to_string()));
            }
            v => panic!("unexpected {v:?}"),
        }
    }
}
