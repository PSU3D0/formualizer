//! Dynamic / modern lookup & array helpers: XLOOKUP, FILTER, UNIQUE (initial sprint subset)
//!
//! Notes / Simplifications (documented for future refinement):
//! - XLOOKUP supports: lookup_value, lookup_array, return_array, [if_not_found], [match_mode], [search_mode]
//!   * match_mode: 0 exact (default), -1 exact-or-next-smaller, 1 exact-or-next-larger, 2 wildcard (basic * ?)
//!   * search_mode: 1 forward (default), -1 reverse, 2 / -2 binary in match modes -1 / 1.
//!     Match modes -1 and 1 search as Excel does (`next_match`): one order
//!     across types, a linear scan in 1 / -1 and a binary search in 2 / -2,
//!     with no order check. Exact/wildcard ±2 retain forward fallback.
//!   * Wildcard mode (2) is case-insensitive and supports Excel-style escapes (~).
//! - FILTER supports: array, include, [if_empty]; Shapes must be broadcast-compatible by rows (include is 1-D).
//!   * include may be vertical column vector OR same sized 2D; we reduce any non-zero truthy cell to include row.
//!   * if_empty omitted -> #CALC! per Excel when no matches.
//! - UNIQUE supports: array, [by_col], [exactly_once]
//!   * by_col TRUE -> operate column-wise, preserving the input row axis
//!   * exactly_once TRUE returns only values with count == 1 (supported in row-wise primitive set)
//! - All functions return Array literal values (spills) – engine handles spill placement later.
//!
//! TODO(backlog):
//! - Binary search for exact match with search mode ±2, as Excel does; currently linear scan.
//! - Better type coercion parity with Excel in exact mode (booleans/text vs numbers nuances).
//! - PERFORMANCE: streaming FILTER without full materialization; UNIQUE using smallvec for tiny sets.

use super::super::utils::collapse_if_scalar;
use super::lookup_utils::{PreparedLookupMatcher, SortKey, reference_extent};
use super::next_match::{Neighbour, SearchMode, find_next_match};
use crate::args::{ArgSchema, CoercionPolicy, ShapeKind};
use crate::engine::lookup_index_cache::LookupAxis;
use crate::function::{Function, FunctionResolution, resolution_to_reference}; // FnCaps imported via macro
use crate::traits::{ArgumentHandle, FunctionContext};
use formualizer_common::{ArgKind, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;
use formualizer_parse::parser::ReferenceType;
use std::collections::HashMap;

// Generated-array allocation guard: shared with other materializing builtins;
// the cap rationale lives next to the definition in `builtins::utils`.
use super::super::utils::generated_array_too_large;

/// The `(rows, cols)` an XLOOKUP array argument declares.
///
/// Excel's length rule compares what the formula declares, not what the data
/// occupies: `XLOOKUP(v,A1:A3,B1:B4)` is `#VALUE!` even when `B4` is blank,
/// and `XLOOKUP(v,A:A,B1:B10)` is `#VALUE!` because `A:A` declares every row.
/// A view is trimmed to the used region along an open (whole-column or
/// whole-row) axis, so for a reference written in the formula the declared
/// extent is read from the reference itself. Anything else (a computed array,
/// a reference-returning function, a defined name) is measured by its view.
fn declared_shape(handle: &ArgumentHandle<'_, '_>, view: (usize, usize)) -> (usize, usize) {
    handle
        .bare_reference()
        .and_then(|reference| reference_extent(&reference))
        .unwrap_or(view)
}

/* ───────────────────────── helpers ───────────────────────── */

/// The lookup value of `XLOOKUP` or `XMATCH`. An omitted one is blank, as in
/// Excel: `XMATCH(,A1:A4)` finds a blank cell, as a blank cell's reference
/// does, where `value()` would read the omission as 0.
fn lookup_value_arg(handle: &ArgumentHandle<'_, '_>) -> Result<LiteralValue, ExcelError> {
    if handle.is_omitted() {
        Ok(LiteralValue::Empty)
    } else {
        Ok(handle.value()?.into_literal())
    }
}

pub fn super_wildcard_match(pattern: &str, text: &str) -> bool {
    super::lookup_utils::wildcard_pattern_match(pattern, text)
}

/// The position of the blank cell that an exact or wildcard search for a
/// blank lookup value finds among the `len` cells of `view`. The cells past
/// the view, up to `declared_len` (1,048,576 for a whole column), are blank,
/// as in `find_next_match`: forward the first of them is `len`, in reverse
/// the last is `declared_len - 1`, so they are never read.
fn find_semantic_empty(
    view: &crate::engine::range_view::RangeView<'_>,
    len: usize,
    declared_len: usize,
    vertical: bool,
    reverse: bool,
) -> Option<usize> {
    let declared_len = declared_len.max(len);
    let has_tail = declared_len > len;
    let is_empty = |i| {
        let value = if vertical {
            view.get_cell(i, 0)
        } else {
            view.get_cell(0, i)
        };
        matches!(value, LiteralValue::Empty)
    };

    if reverse {
        if has_tail {
            Some(declared_len - 1)
        } else {
            (0..len).rev().find(|&i| is_empty(i))
        }
    } else {
        (0..len).find(|&i| is_empty(i)).or(has_tail.then_some(len))
    }
}

/* ───────────────────────── XLOOKUP() ───────────────────────── */

#[derive(Debug)]
pub struct XLookupFn;

/// Looks up a value in one array and returns the aligned value from another array.
///
/// `XLOOKUP` supports exact, approximate, and wildcard matching with forward or reverse search.
///
/// # Remarks
/// - Defaults: `match_mode=0` (exact), `search_mode=1` (first-to-last).
/// - A blank or omitted lookup value selects a blank candidate; numeric zero and empty text remain distinct.
/// - `if_not_found` is optional; if omitted and no match exists, returns `#N/A`.
/// - `match_mode`: `0` exact, `-1` exact-or-next-smaller, `1` exact-or-next-larger, `2` wildcard.
/// - `search_mode`: `1` first-to-last, `-1` last-to-first, `2` binary search ascending, `-2` binary search descending (binary in match modes `-1` and `1` only).
/// - Match modes `-1` and `1` compare across types in Excel's order: numbers and dates < text < `FALSE` < `TRUE` < errors < blank cells. Text uses Excel's collation and is never read as a number. A blank lookup value ranks above every value.
/// - Search modes `1` and `-1` need no sorted data: the first equal cell wins, otherwise the closest value, the first one met among equals.
/// - In match modes `-1` and `1`, search modes `2` and `-2` binary-search as Excel does: on data sorted in that direction they find the exact or next value. They do not reject data because it is unsorted, but on such data the result is the cell the search lands on, and the search can still find no match (`#N/A`).
/// - The blank cells after the data of a whole column or row, or of a longer range, take part as blank cells.
/// - Exact/wildcard `2`/`-2` retain forward fallback.
/// - `lookup_array` must be 1D. Invalid shape returns `#VALUE!`.
/// - If `return_array` is multi-column or multi-row, the matched row/column is returned as a spill.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Exact key lookup with fallback"
/// grid:
///   A1: "id"
///   A2: 101
///   A3: 102
///   B1: "name"
///   B2: "Ana"
///   B3: "Bo"
/// formula: '=XLOOKUP(102,A2:A3,B2:B3,"Missing")'
/// expected: "Bo"
/// ```
///
/// ```yaml,sandbox
/// title: "Return a full row from a matched key"
/// grid:
///   A1: 1
///   A2: 2
///   B1: "East"
///   C1: 120
///   B2: "West"
///   C2: 140
/// formula: '=XLOOKUP(2,A1:A2,B1:C2)'
/// expected: [["West",140]]
/// ```
///
/// ```yaml,docs
/// related:
///   - XMATCH
///   - MATCH
///   - FILTER
/// faq:
///   - q: "How do match_mode and search_mode interact?"
///     a: "match_mode controls exact/approximate/wildcard behavior, while search_mode controls the direction, or, in match modes -1 and 1, a binary search with 2 or -2; reverse search (-1) returns the last matching position."
///   - q: "What happens when no match is found?"
///     a: "If if_not_found is provided, XLOOKUP returns that value; otherwise it returns #N/A."
///   - q: "Why do I get #VALUE! from XLOOKUP on valid ranges?"
///     a: "The lookup_array must be one-dimensional (single row or single column); multi-row-and-column lookup ranges return #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: XLOOKUP
/// Type: XLookupFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: XLOOKUP(arg1: any@scalar, arg2: range@range, arg3: range@range, arg4?: any@scalar, arg5?: number@scalar, arg6?...: number@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg4{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg5{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg6{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE, LOOKUP, RETURNS_REFERENCE
/// [formualizer-docgen:schema:end]
impl Function for XLookupFn {
    func_caps!(PURE, LOOKUP, RETURNS_REFERENCE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "XLOOKUP"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                // lookup_value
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
                // lookup_array (range)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // return_array (range)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // if_not_found (any optional)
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
                // match_mode (number) default 0
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
                // search_mode (number) default 1
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
            ]
        });
        &SCHEMA
    }
    fn eval_reference<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        resolution_to_reference(resolve_xlookup_reference(args, ctx)?)
    }
    fn resolve_reference_or_value<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
        _value_fallback: &dyn Fn() -> Result<crate::traits::CalcValue<'b>, ExcelError>,
    ) -> Result<FunctionResolution<'b>, ExcelError> {
        match resolve_xlookup_reference(args, ctx) {
            Some(resolution) => resolution,
            // The value path runs over these same handles, which keep the
            // lookup value and return array the probe already evaluated: the
            // caller's fallback would evaluate every argument again.
            None => self
                .dispatch(args, ctx)
                .map(crate::numeric_cmp::canonicalize_zero_result)
                .map(FunctionResolution::Value),
        }
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }
        // An array (or multi-cell range) of lookup values lifts the call, as
        // in Excel: one lookup per element, each giving the first cell of its
        // return row or column (`XLOOKUP(D1:D6, H1:H3, I1:J3)` is a column).
        match lookup_value_arg(&args[0])? {
            LiteralValue::Array(needles) => {
                let cost = super::lookup_utils::lookup_cost(&args[1]);
                super::lookup_utils::lift_lookup_values(ctx, needles, cost, |needle| {
                    XLookupFn::lookup_one(args, ctx, needle, true)
                })
            }
            lookup_value => XLookupFn::lookup_one(args, ctx, lookup_value, false),
        }
    }
}

impl XLookupFn {
    /// One `XLOOKUP` of a single lookup value (the arity is already checked).
    fn lookup_one<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
        lookup_value: LiteralValue,
        first_only: bool,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        match XLookupFn::locate(args, ctx, lookup_value)? {
            Located::Done(value) => Ok(crate::traits::CalcValue::Scalar(value)),
            Located::Found {
                ret_view,
                idx,
                vertical,
            } => project_match(ret_view, idx, vertical, first_only, ctx),
            Located::NotFound => not_found_value(args),
        }
    }

    /// Validates the arguments of one `XLOOKUP` and searches for
    /// `lookup_value`, without projecting the match.
    fn locate<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        _ctx: &dyn FunctionContext<'b>,
        lookup_value: LiteralValue,
    ) -> Result<Located<'b>, ExcelError> {
        if let LiteralValue::Error(ref e) = lookup_value {
            return Ok(Located::Done(LiteralValue::Error(e.clone())));
        }
        let lookup_view = match args[1].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(Located::Done(LiteralValue::Error(e))),
        };
        let ret_view = match args[2].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(Located::Done(LiteralValue::Error(e))),
        };

        let (lookup_rows, lookup_cols) = lookup_view.dims();
        let (ret_rows, ret_cols) = ret_view.dims();

        // A lookup array and a return array of different declared lengths along
        // the lookup axis are `#VALUE!` before any search, and `if_not_found`
        // does not apply. A declared single column searches down, a declared
        // single row across; a 2-D lookup array is rejected below.
        let (declared_lookup_rows, declared_lookup_cols) =
            declared_shape(&args[1], (lookup_rows, lookup_cols));
        let (declared_ret_rows, declared_ret_cols) = declared_shape(&args[2], (ret_rows, ret_cols));
        let length_mismatch = if declared_lookup_cols == 1 {
            declared_lookup_rows != declared_ret_rows
        } else if declared_lookup_rows == 1 {
            declared_lookup_cols != declared_ret_cols
        } else {
            false
        };
        if length_mismatch {
            return Ok(Located::Done(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value)
                    .with_message("XLOOKUP lookup_array and return_array differ in length"),
            )));
        }

        // XLOOKUP requires a 1-D lookup array (single row or single column).
        // The declared shape gives the axis, so a whole row whose used region
        // is one cell still searches across. A lookup array that declares
        // nothing (an empty computed array) takes the return array's axis.
        // If the lookup range is completely empty (used-region trimmed to 0),
        // fall back to the return range's used-region length and treat missing lookup
        // cells as Empty.
        let vertical = if declared_lookup_cols == 1 {
            true
        } else if declared_lookup_rows == 1 {
            false
        } else if declared_lookup_rows == 0 && declared_lookup_cols == 0 {
            if declared_ret_cols == 1 {
                true
            } else if declared_ret_rows == 1 {
                false
            } else {
                return Ok(Located::Done(LiteralValue::Error(ExcelError::new(
                    ExcelErrorKind::Value,
                ))));
            }
        } else {
            return Ok(Located::Done(LiteralValue::Error(ExcelError::new(
                ExcelErrorKind::Value,
            ))));
        };

        let lookup_len = {
            let raw = if vertical { lookup_rows } else { lookup_cols };
            if raw == 0 {
                if vertical { ret_rows } else { ret_cols }
            } else {
                raw
            }
        };
        let declared_len = if vertical {
            declared_lookup_rows
        } else {
            declared_lookup_cols
        };

        let mode = |idx: usize, default: f64, allowed: &[f64]| -> Result<i64, ExcelError> {
            let number = if idx >= args.len() || args[idx].is_omitted() {
                default
            } else {
                let value = args[idx].range_view_or_scalar()?.get_cell(0, 0);
                crate::coercion::to_number_lenient(&value)?
            };
            if allowed.contains(&number) {
                Ok(number as i64)
            } else {
                Err(ExcelError::new(ExcelErrorKind::Value))
            }
        };
        let match_mode = mode(4, 0.0, &[-1.0, 0.0, 1.0, 2.0])?;
        let search_mode = mode(5, 1.0, &[-2.0, -1.0, 1.0, 2.0])?;

        let wildcard = match_mode == 2;

        let mut found: Option<usize> = None;
        let needle = lookup_value;
        if match_mode == 0 || wildcard {
            if matches!(needle, LiteralValue::Empty) {
                found = find_semantic_empty(
                    &lookup_view,
                    lookup_len,
                    declared_len,
                    vertical,
                    search_mode == -1,
                );
            } else if lookup_len == 0 {
                return Ok(Located::Done(LiteralValue::Error(ExcelError::new(
                    ExcelErrorKind::Na,
                ))));
            } else if match_mode == 0 && search_mode == 1 && lookup_rows > 0 && lookup_cols > 0 {
                let axis = if vertical {
                    LookupAxis::ColumnInView(0)
                } else {
                    LookupAxis::RowInView(0)
                };
                if let Some(index) = _ctx.get_lookup_index(&lookup_view, axis) {
                    found = index.find_first_exact(&needle);
                } else {
                    found = super::lookup_utils::find_exact_index_in_view(
                        &lookup_view,
                        &needle,
                        false,
                        _ctx.date_system(),
                    )?;
                }
            } else if search_mode == 1 && lookup_rows > 0 && lookup_cols > 0 {
                found = super::lookup_utils::find_exact_index_in_view(
                    &lookup_view,
                    &needle,
                    wildcard,
                    _ctx.date_system(),
                )?;
            } else if search_mode == -1 {
                found = super::lookup_utils::find_last_exact_index_in_view(
                    &lookup_view,
                    &needle,
                    wildcard,
                    _ctx.date_system(),
                )?;
            } else {
                // Fallback linear scan (also used when the lookup view is empty and
                // we are treating missing cells as Empty).
                let prepared_matcher =
                    PreparedLookupMatcher::new(&needle, wildcard, _ctx.date_system());
                for i in 0..lookup_len {
                    let cand = if vertical {
                        lookup_view.get_cell(i, 0)
                    } else {
                        lookup_view.get_cell(0, i)
                    };
                    if prepared_matcher.matches(&cand) {
                        found = Some(i);
                        break;
                    }
                }
            }
        } else if let Some(neighbour) = Neighbour::from_match_mode(match_mode) {
            // The cells past the view, up to the declared length, are blank.
            found = find_next_match(
                lookup_len,
                declared_len,
                |i| {
                    if vertical {
                        lookup_view.get_cell(i, 0)
                    } else {
                        lookup_view.get_cell(0, i)
                    }
                },
                &needle,
                neighbour,
                SearchMode::from_code(search_mode),
                _ctx.date_system(),
            );
        } else {
            return Ok(Located::Done(LiteralValue::Error(ExcelError::new(
                ExcelErrorKind::Value,
            ))));
        }

        Ok(match found {
            Some(idx) => Located::Found {
                ret_view,
                idx,
                vertical,
            },
            None => Located::NotFound,
        })
    }
}

/// `XLOOKUP` as a reference: a match in a `return_array` that is a bounded
/// sheet reference is the matched cell, row (vertical lookup) or column
/// (horizontal lookup) of that reference, as in Excel, where
/// `SUM(XLOOKUP(...))` skips a matched text cell like any referenced cell and
/// `ROW(XLOOKUP(...))` or `A1:XLOOKUP(...)` work.
///
/// `None` hands the call to the value path: an array of
/// lookup values (element-wise lifting), or a `return_array` that is not a
/// bounded cell or range reference. Unmatched lookups and argument errors
/// resolve to the values the value path returns.
fn resolve_xlookup_reference<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Option<Result<FunctionResolution<'b>, ExcelError>> {
    // Invalid calls must go through the same validation as bare XLOOKUP.
    if !(XLookupFn.min_args()..=XLookupFn.arg_schema().len()).contains(&args.len()) {
        return Some(XLookupFn.dispatch(args, ctx).map(FunctionResolution::Value));
    }
    let lookup_value = match lookup_value_arg(&args[0]) {
        Ok(value) => value,
        Err(error) => return Some(Err(error)),
    };
    if matches!(lookup_value, LiteralValue::Array(_)) {
        return None;
    }
    let value = |value: LiteralValue| {
        Some(Ok(FunctionResolution::Value(
            crate::traits::CalcValue::Scalar(value),
        )))
    };
    // Match locate's argument order before probing the return reference.
    // The lookup argument is memoized by resolve_once, including for UDFs.
    if matches!(lookup_value, LiteralValue::Error(_)) {
        return value(lookup_value);
    }
    let argument_error = |error: ExcelError| {
        if crate::builtins::logical_ext::is_live_fault(&error) {
            Some(Err(error))
        } else {
            value(LiteralValue::Error(error))
        }
    };
    if let Err(error) = args[1].range_view_or_scalar() {
        return argument_error(error);
    }
    let base = match args[2].resolve_reference_or_value() {
        Ok(FunctionResolution::Reference(reference)) => reference,
        Ok(_) => return None,
        Err(error) => return argument_error(error),
    };
    let (sheet, sr, sc, er, ec) = match base {
        ReferenceType::Cell {
            sheet, row, col, ..
        } => (sheet, row, col, row, col),
        ReferenceType::Range {
            sheet,
            start_row: Some(sr),
            start_col: Some(sc),
            end_row: Some(er),
            end_col: Some(ec),
            ..
        } if sr <= er && sc <= ec => (sheet, sr, sc, er, ec),
        _ => return None,
    };
    let (idx, vertical) = match XLookupFn::locate(args, ctx, lookup_value) {
        Ok(Located::Found { idx, vertical, .. }) => (idx, vertical),
        Ok(Located::Done(result)) => return value(result),
        Ok(Located::NotFound) => {
            return Some(not_found_value(args).map(FunctionResolution::Value));
        }
        Err(error) if crate::traits::is_spreadsheet_error(&error) => {
            return value(LiteralValue::Error(error));
        }
        Err(error) => return Some(Err(error)),
    };
    let offset = u32::try_from(idx).ok()?;
    let (sr, sc, er, ec) = if vertical {
        let row = sr.checked_add(offset).filter(|row| *row <= er)?;
        (row, sc, row, ec)
    } else {
        let col = sc.checked_add(offset).filter(|col| *col <= ec)?;
        (sr, col, er, col)
    };
    let reference = if sr == er && sc == ec {
        ReferenceType::cell(sheet, sr, sc)
    } else {
        ReferenceType::Range {
            sheet,
            start_row: Some(sr),
            start_col: Some(sc),
            end_row: Some(er),
            end_col: Some(ec),
            start_row_abs: false,
            start_col_abs: false,
            end_row_abs: false,
            end_col_abs: false,
        }
    };
    Some(Ok(FunctionResolution::Reference(reference)))
}

/// What one `XLOOKUP` search decided, before the match is projected.
enum Located<'b> {
    /// A result fixed before or instead of a search (an argument error, an
    /// unsorted approximate lookup, ...).
    Done(LiteralValue),
    /// The match at `idx` along the lookup axis of `ret_view`.
    Found {
        ret_view: crate::engine::range_view::RangeView<'b>,
        idx: usize,
        vertical: bool,
    },
    /// No match: `if_not_found`, or `#N/A`.
    NotFound,
}

/// The value of an unmatched `XLOOKUP`. An omitted-in-place slot
/// (`XLOOKUP(v,l,r,,mode)`) is not a supplied if_not_found; Excel returns
/// `#N/A`, not the omitted slot's 0.
fn not_found_value<'b>(
    args: &[ArgumentHandle<'_, 'b>],
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    if args.len() >= 4 && !args[3].is_omitted() {
        return args[3].value();
    }
    Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
        ExcelError::new(ExcelErrorKind::Na),
    )))
}

/// The cell (single row or column return array), row (vertical lookup) or
/// column (horizontal lookup) of `ret_view` at the match `idx`.
fn project_match<'b>(
    ret_view: crate::engine::range_view::RangeView<'b>,
    idx: usize,
    vertical: bool,
    first_only: bool,
    ctx: &dyn FunctionContext<'b>,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    let (ret_rows, ret_cols) = ret_view.dims();
    if ret_rows == 0 || ret_cols == 0 {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Empty));
    }
    // Lifted lookups use only the first cell and meter the lifted output.
    let width = if vertical { ret_cols } else { ret_rows };
    let cell = |i| {
        if vertical {
            ret_view.get_cell(idx, i)
        } else {
            ret_view.get_cell(i, idx)
        }
    };
    if first_only || width == 1 {
        return Ok(crate::traits::CalcValue::Scalar(cell(0)));
    }
    let (rows, cols) = if vertical { (1, width) } else { (width, 1) };
    if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
        rows,
        cols,
        ctx.materialized_array_cells(),
    ) {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
    }
    let mut text =
        crate::engine::resource_ledger::ArrayTextMeter::new(ctx.materialized_array_text_bytes());
    let mut out = Vec::with_capacity(rows);
    if vertical {
        out.push(Vec::with_capacity(cols));
    }
    for i in 0..width {
        ret_view.poll_axis_cancelled(i)?;
        let value = cell(i);
        if let Err(error) = text.charge(&value) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }
        if vertical {
            out[0].push(value);
        } else {
            out.push(vec![value]);
        }
    }
    Ok(crate::traits::CalcValue::Range(
        crate::engine::range_view::RangeView::from_owned_rows(out, ctx.date_system()),
    ))
}

/* ───────────────────────── XMATCH() ───────────────────────── */

#[derive(Debug)]
pub struct XMatchFn;
/// Returns the 1-based position of a value in a one-dimensional lookup array.
///
/// `XMATCH` extends `MATCH` with explicit search direction and wildcard mode.
///
/// # Remarks
/// - Defaults: `match_mode=0` (exact), `search_mode=1` (first-to-last).
/// - A blank or omitted lookup value selects a blank candidate; numeric zero and empty text remain distinct.
/// - `match_mode`: `0` exact, `-1` exact-or-next-smaller, `1` exact-or-next-larger, `2` wildcard, `3` regular expression.
/// - Match mode `3` searches each cell's text for the pattern anywhere in it (unanchored) and is case-sensitive; numbers are matched as their text, and blank and error cells never match. An invalid pattern returns `#VALUE!`. Search modes `2` and `-2` return `#VALUE!` with it.
/// - An array of `match_mode` or `search_mode` values (or of lookup values) returns one position for each element, as in Excel.
/// - `search_mode`: `1` first-to-last, `-1` last-to-first, `2` binary search ascending, `-2` binary search descending (binary in match modes `-1` and `1` only).
/// - Match modes `-1` and `1` compare across types in Excel's order: numbers and dates < text < `FALSE` < `TRUE` < errors < blank cells. Text uses Excel's collation and is never read as a number. A blank lookup value ranks above every value.
/// - Search modes `1` and `-1` need no sorted data: the first equal cell wins, otherwise the closest value, the first one met among equals.
/// - Search modes `2` and `-2` binary-search as Excel does, in exact mode (`0`) too: on data sorted in that direction they find the exact value or the next one (modes `-1`, `1`). They do not reject data because it is unsorted, but on such data the result is the position the search lands on, and in exact mode a value that is present can return `#N/A`.
/// - The blank cells after the data of a whole column or row, or of a longer range, take part as blank cells.
/// - Wildcard mode scans: `1` first-to-last, `-1` last-to-first.
/// - `lookup_array` must be a single row or single column, otherwise returns `#VALUE!`.
/// - Not found returns `#N/A`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Exact match position"
/// grid:
///   A1: "alpha"
///   A2: "beta"
///   A3: "gamma"
/// formula: '=XMATCH("beta",A1:A3)'
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Reverse search finds last duplicate"
/// grid:
///   A1: 7
///   A2: 9
///   A3: 7
/// formula: '=XMATCH(7,A1:A3,0,-1)'
/// expected: 3
/// ```
///
/// ```yaml,sandbox
/// title: "Next smaller text"
/// formula: '=XMATCH("Bz",{"Ana";"Bo";"Cy"},-1)'
/// expected: 2
/// ```
///
/// ```yaml,docs
/// related:
///   - XLOOKUP
///   - MATCH
///   - INDEX
/// faq:
///   - q: "How do search_mode values affect duplicate matches?"
///     a: "search_mode=1 returns the first qualifying match, while search_mode=-1 scans from the end and returns the last qualifying match."
///   - q: "Do search modes 2 and -2 need sorted data?"
///     a: "They binary-search, as in Excel, and do not reject data because it is unsorted: on data sorted in the search direction the result is the exact or next value; on unsorted data it is the position the search lands on, and the search can still find no match (#N/A), even in exact mode for a value that is present. Wildcard and regular-expression modes do not search in binary. Search modes 1 and -1 need no order."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: XMATCH
/// Type: XMatchFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: XMATCH(arg1: any@scalar, arg2: range@range, arg3?: number@scalar, arg4?...: number@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg4{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE, LOOKUP
/// [formualizer-docgen:schema:end]
impl Function for XMatchFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Lookup)
    }
    func_caps!(PURE, LOOKUP, MAY_SPILL);
    fn name(&self) -> &'static str {
        "XMATCH"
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
                // lookup_value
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
                // lookup_array (range)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // match_mode (number) default 0
                // 0 = exact (default), -1 = exact or next smaller, 1 = exact or next larger, 2 = wildcard
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
                // search_mode (number) default 1
                // 1 = first to last (default), -1 = last to first, 2 = binary ascending, -2 = binary descending
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
            ]
        });
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 2 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }
        // An array of lookup values, of match modes or of search modes gives an array of
        // positions, one for each element, as in Excel.
        let lookup_value = lookup_value_arg(&args[0])?;
        let match_modes = Self::mode_grid(args, 2, 0, ctx)?;
        let search_modes = Self::mode_grid(args, 3, 1, ctx)?;
        let needle_dims = match &lookup_value {
            LiteralValue::Array(rows) => (rows.len(), rows.first().map_or(0, |row| row.len())),
            _ => (1, 1),
        };
        if needle_dims == (1, 1) && match_modes.dims() == (1, 1) && search_modes.dims() == (1, 1) {
            let needle = match lookup_value {
                LiteralValue::Array(mut rows) if !rows.is_empty() && !rows[0].is_empty() => {
                    rows.swap_remove(0).swap_remove(0)
                }
                other => other,
            };
            return XMatchFn::lookup_one(
                args,
                ctx,
                needle,
                match_modes.at(0, 0),
                search_modes.at(0, 0),
            );
        }
        let rows = needle_dims
            .0
            .max(match_modes.dims().0)
            .max(search_modes.dims().0);
        let cols = needle_dims
            .1
            .max(match_modes.dims().1)
            .max(search_modes.dims().1);
        let needles = match lookup_value {
            LiteralValue::Array(needles) => needles,
            scalar => vec![vec![scalar]],
        };
        // Each argument repeats along an axis of length one and has no value past its end.
        let broadcast = |dims: (usize, usize), row: usize, col: usize| -> Option<(usize, usize)> {
            let row = if dims.0 == 1 { 0 } else { row };
            let col = if dims.1 == 1 { 0 } else { col };
            (row < dims.0 && col < dims.1).then_some((row, col))
        };
        // The cap is checked before anything is sized from the arguments.
        if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
            rows,
            cols,
            ctx.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }
        let grid: Vec<Vec<LiteralValue>> = vec![vec![LiteralValue::Empty; cols]; rows];
        let cost = super::lookup_utils::lookup_cost(&args[1]);
        let mut next = 0usize;
        super::lookup_utils::lift_lookup_values(ctx, grid, cost, |_| {
            let (row, col) = (next / cols, next % cols);
            next += 1;
            let element = (
                broadcast(needle_dims, row, col),
                broadcast(match_modes.dims(), row, col),
                broadcast(search_modes.dims(), row, col),
            );
            match element {
                (Some(n), Some(m), Some(s)) => XMatchFn::lookup_one(
                    args,
                    ctx,
                    needles[n.0][n.1].clone(),
                    match_modes.at(m.0, m.1),
                    search_modes.at(s.0, s.1),
                ),
                _ => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Na),
                ))),
            }
        })
    }
}

/// The modes of one `XMATCH` argument, each element a rounded-down number or the error that
/// its value is.
struct ModeGrid {
    rows: usize,
    cols: usize,
    modes: Vec<Result<i64, ExcelError>>,
}

impl ModeGrid {
    fn dims(&self) -> (usize, usize) {
        (self.rows, self.cols)
    }

    fn at(&self, row: usize, col: usize) -> Result<i64, ExcelError> {
        self.modes[row * self.cols + col].clone()
    }
}

impl XMatchFn {
    fn value_error<'b>() -> crate::traits::CalcValue<'b> {
        crate::traits::CalcValue::Scalar(LiteralValue::Error(ExcelError::new(
            ExcelErrorKind::Value,
        )))
    }

    /// The regular expression a lookup value is, as text (`None` for a blank).
    fn pattern_text(needle: &LiteralValue) -> Option<String> {
        match needle {
            LiteralValue::Empty => None,
            other => Some(crate::coercion::to_text_invariant(other)),
        }
    }

    /// The position an exact or wildcard search finds through the run's cached
    /// lookup index, the one `MATCH` and `XLOOKUP` read; `None` when the search
    /// is left to the walk. The index answers exactly the walk's question when:
    /// the lookup array is a worksheet reference (a computed array has no
    /// cached index); the lookup value is not blank (the walk selects a blank
    /// candidate for it, which the index never holds); the search is a scan
    /// (`1`, `2` forward; `-1`, `-2` reverse, as the walk treats them for exact
    /// matches); and the lookup value has no wildcard to expand (`*`, `?`, `~`
    /// in text, in wildcard mode). The index is absent for a table with an error
    /// cell, a volatile cell, a whole-axis tail, a short table or a cache with
    /// no room: the walk answers those.
    fn indexed_exact_position<'b>(
        lookup_array: &ArgumentHandle<'_, 'b>,
        ctx: &dyn FunctionContext<'b>,
        lookup_view: &crate::engine::range_view::RangeView<'b>,
        needle: &LiteralValue,
        wildcard: bool,
        vertical: bool,
        search_mode: i64,
    ) -> Option<Option<usize>> {
        // A scan reads the index; a binary search reads the cells.
        let reverse = match search_mode {
            1 => false,
            -1 => true,
            _ => return None,
        };
        let expands_wildcard = wildcard
            && matches!(needle, LiteralValue::Text(text) if text.contains(['*', '?', '~']));
        if expands_wildcard || matches!(needle, LiteralValue::Empty) {
            return None;
        }
        let (rows, cols) = lookup_view.dims();
        if rows == 0 || cols == 0 {
            return None;
        }
        if !matches!(
            lookup_array.bare_reference(),
            Some(ReferenceType::Cell { .. } | ReferenceType::Range { .. })
        ) {
            return None;
        }
        let axis = if vertical {
            LookupAxis::ColumnInView(0)
        } else {
            LookupAxis::RowInView(0)
        };
        let index = ctx.get_lookup_index(lookup_view, axis)?;
        Some(if reverse {
            index.find_last_exact(needle)
        } else {
            index.find_first_exact(needle)
        })
    }

    /// The `index`th argument as a grid of modes: `default` when it is omitted, else each
    /// element's number rounded down. An element that is no number is its own error.
    fn mode_grid<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        index: usize,
        default: i64,
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<ModeGrid, ExcelError> {
        if index >= args.len() || args[index].is_omitted() {
            return Ok(ModeGrid {
                rows: 1,
                cols: 1,
                modes: vec![Ok(default)],
            });
        }
        let view = args[index].range_view_or_scalar()?;
        let (rows, cols) = view.dims();
        // An array of modes is a materialized array: the cap comes before the copy.
        if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
            rows,
            cols,
            ctx.materialized_array_cells(),
        ) {
            return Err(error);
        }
        let mut modes = Vec::with_capacity(rows * cols);
        for row in 0..rows {
            for col in 0..cols {
                modes.push(
                    crate::coercion::to_number_lenient(&view.get_cell(row, col))
                        .map(|number| number.floor() as i64),
                );
            }
        }
        Ok(ModeGrid { rows, cols, modes })
    }

    /// One `XMATCH` of a single lookup value (the arity is already checked).
    fn lookup_one<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
        lookup_value: LiteralValue,
        match_mode: Result<i64, ExcelError>,
        search_mode: Result<i64, ExcelError>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if let LiteralValue::Error(ref e) = lookup_value {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                e.clone(),
            )));
        }
        let lookup_view = match args[1].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };

        let (lookup_rows, lookup_cols) = lookup_view.dims();
        let (declared_rows, declared_cols) = declared_shape(&args[1], (lookup_rows, lookup_cols));

        // XMATCH requires a 1-D lookup array (single row or single column).
        // The declared shape gives the axis, so a whole row whose used region
        // is one cell still searches across.
        let vertical = if declared_cols == 1 {
            true
        } else if declared_rows == 1 {
            false
        } else if declared_rows == 0 || declared_cols == 0 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Na),
            )));
        } else {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        };

        let lookup_len = if vertical { lookup_rows } else { lookup_cols };
        let declared_len = if vertical {
            declared_rows
        } else {
            declared_cols
        };

        // Excel reads each mode as a number rounded down (-0.5 is -1); a mode that is
        // left out takes its default, a blank cell or `""` does not. A wildcard or a
        // regular-expression search does not search in binary.
        let match_mode = match match_mode {
            Ok(mode @ -1..=3) => mode,
            _ => return Ok(Self::value_error()),
        };
        let search_mode = match search_mode {
            Ok(mode @ (-2 | -1 | 1 | 2)) => mode,
            _ => return Ok(Self::value_error()),
        };
        if match_mode >= 2 && search_mode.abs() == 2 {
            return Ok(Self::value_error());
        }

        let wildcard = match_mode == 2;
        let needle = lookup_value;

        let mut found: Option<usize> = None;

        if match_mode == 3 {
            let Some(pattern) = Self::pattern_text(&needle) else {
                return Ok(Self::value_error());
            };
            let Some(regex) = crate::builtins::text::regex_extract::build_regex(&pattern, false)
            else {
                return Ok(Self::value_error());
            };
            let cost = crate::builtins::text::regex_extract::SearchCost {
                token: ctx.cancellation_token(),
                program_bytes: regex.memory_usage().max(1) as u64,
            };
            let cell_text = |i: usize| {
                let value = if vertical {
                    lookup_view.get_cell(i, 0)
                } else {
                    lookup_view.get_cell(0, i)
                };
                match value {
                    LiteralValue::Empty | LiteralValue::Error(_) => None,
                    other => Some(crate::coercion::to_text_invariant(&other)),
                }
            };
            let positions: Vec<usize> = if search_mode == -1 {
                (0..lookup_len).rev().collect()
            } else {
                (0..lookup_len).collect()
            };
            for position in positions {
                let Some(text) = cell_text(position) else {
                    continue;
                };
                cost.charge(text.len(), 1)?;
                if regex.is_match(text.as_str()) {
                    found = Some(position);
                    break;
                }
            }
        } else if match_mode == 0 && search_mode.abs() == 2 {
            // Excel binary-searches in exact mode: ascending for 2, descending for -2, whatever
            // the order of the cells. On data in the other order a present value is not found.
            found = find_next_match(
                lookup_len,
                declared_len,
                |i| {
                    if vertical {
                        lookup_view.get_cell(i, 0)
                    } else {
                        lookup_view.get_cell(0, i)
                    }
                },
                &needle,
                Neighbour::Exact,
                SearchMode::from_code(search_mode),
                ctx.date_system(),
            );
        } else if match_mode == 0 || wildcard {
            // Exact match or wildcard match
            if matches!(needle, LiteralValue::Empty) {
                found = find_semantic_empty(
                    &lookup_view,
                    lookup_len,
                    declared_len,
                    vertical,
                    search_mode == -1 || search_mode == -2,
                );
            } else if lookup_len == 0 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Na),
                )));
            } else if let Some(position) = Self::indexed_exact_position(
                &args[1],
                ctx,
                &lookup_view,
                &needle,
                wildcard,
                vertical,
                search_mode,
            ) {
                found = position;
            } else if search_mode == 1 || search_mode == 2 {
                // Forward search (first to last) or binary ascending (treated as forward for exact)
                if lookup_rows > 0 && lookup_cols > 0 {
                    found = super::lookup_utils::find_exact_index_in_view(
                        &lookup_view,
                        &needle,
                        wildcard,
                        ctx.date_system(),
                    )?;
                }
            } else {
                // Reverse search (last to first) or binary descending (treated as reverse for exact)
                found = super::lookup_utils::find_last_exact_index_in_view(
                    &lookup_view,
                    &needle,
                    wildcard,
                    ctx.date_system(),
                )?;
            }
        } else if let Some(neighbour) = Neighbour::from_match_mode(match_mode) {
            // The cells past the view, up to the declared length, are blank.
            found = find_next_match(
                lookup_len,
                declared_len,
                |i| {
                    if vertical {
                        lookup_view.get_cell(i, 0)
                    } else {
                        lookup_view.get_cell(0, i)
                    }
                },
                &needle,
                neighbour,
                SearchMode::from_code(search_mode),
                ctx.date_system(),
            );
        } else {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }

        match found {
            Some(idx) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
                (idx + 1) as i64,
            ))),
            None => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Na),
            ))),
        }
    }
}

/* ───────────────────────── SORT() ───────────────────────── */

#[derive(Debug)]
pub struct SortFn;
/// Sorts an array by a selected row or column and returns a spilled result.
///
/// `SORT` can order rows (default) or columns.
///
/// # Remarks
/// - Defaults: `sort_index=1`, `sort_order=1` (ascending), `by_col=FALSE`.
/// - `sort_index` is 1-based in the active sort axis.
/// - `sort_order < 0` sorts descending; otherwise ascending.
/// - Text values are ordered using an invariant approximation of Excel's text order (validated on Windows / en-GB), with punctuation and symbols before digits and letters, accent tie-breaks, and hyphen/apostrophe tie-breaks.
/// - Invalid sort indexes return `#VALUE!`.
/// - Empty input returns an empty spill.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Sort rows by second column"
/// grid:
///   A1: "C"
///   B1: 30
///   A2: "A"
///   B2: 10
///   A3: "B"
///   B3: 20
/// formula: '=SORT(A1:B3,2,1,FALSE)'
/// expected: [["A",10],["B",20],["C",30]]
/// ```
///
/// ```yaml,sandbox
/// title: "Sort columns by first row descending"
/// grid:
///   A1: 1
///   B1: 3
///   C1: 2
///   A2: "A"
///   B2: "C"
///   C2: "B"
/// formula: '=SORT(A1:C2,1,-1,TRUE)'
/// expected: [[3,2,1],["C","B","A"]]
/// ```
///
/// ```yaml,docs
/// related:
///   - SORTBY
///   - TAKE
///   - DROP
/// faq:
///   - q: "What changes when by_col is TRUE?"
///     a: "SORT reorders columns instead of rows, and sort_index is interpreted as a row index used as the sort key."
///   - q: "What causes #VALUE! in SORT?"
///     a: "If sort_index is outside the active axis (row or column axis based on by_col), SORT returns #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: SORT
/// Type: SortFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: SORT(arg1: range@range, arg2?: number@scalar, arg3?: number@scalar, arg4?...: logical@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg4{kinds=logical,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for SortFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "SORT"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                // array
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // sort_index (default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // sort_order (default 1 = ascending, -1 = descending)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // by_col (default FALSE = sort rows, TRUE = sort columns)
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
        });
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let view = match args[0].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let (rows, cols) = view.dims();
        if let Some(e) = view.materialization_error() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        if rows == 0 || cols == 0 {
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        let sort_index = if args.len() >= 2 {
            match args[1].value()?.into_literal() {
                LiteralValue::Int(i) => i,
                LiteralValue::Number(n) => n as i64,
                _ => 1,
            }
        } else {
            1
        };

        let sort_order = if args.len() >= 3 {
            match args[2].value()?.into_literal() {
                LiteralValue::Int(i) => i,
                LiteralValue::Number(n) => n as i64,
                _ => 1,
            }
        } else {
            1
        };

        let by_col = if args.len() >= 4 {
            matches!(args[3].value()?.into_literal(), LiteralValue::Boolean(true))
        } else {
            false
        };

        let ascending = sort_order >= 0;

        if by_col {
            // Sort columns by the specified row
            // i64::MIN (a saturated -1E300) maps past the end: #VALUE! below.
            let sort_row_idx = sort_index
                .checked_sub(1)
                .map_or(usize::MAX, |i| i.max(0) as usize);
            if sort_row_idx >= rows {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }

            // Extract columns as vectors
            let mut columns: Vec<(usize, Vec<LiteralValue>)> = Vec::with_capacity(cols);
            for c in 0..cols {
                let mut col_vals: Vec<LiteralValue> = Vec::with_capacity(rows);
                for r in 0..rows {
                    col_vals.push(view.get_cell(r, c));
                }
                columns.push((c, col_vals));
            }

            // Sort columns by the value in sort_row_idx (Excel's total order;
            // `sort_by` is stable, so ties keep their input order).
            let date_system = _ctx.date_system();
            let mut keyed: Vec<(SortKey, Vec<LiteralValue>)> = columns
                .into_iter()
                .map(|(_, col_vals)| (SortKey::new(&col_vals[sort_row_idx], date_system), col_vals))
                .collect();
            keyed.sort_by(|a, b| a.0.cmp_directed(&b.0, ascending));

            // Reconstruct the array with sorted columns
            let mut out: Vec<Vec<LiteralValue>> = vec![Vec::with_capacity(cols); rows];
            for (_key, col_vals) in keyed {
                for (r, val) in col_vals.into_iter().enumerate() {
                    out[r].push(val);
                }
            }

            Ok(collapse_if_scalar(out, _ctx.date_system()))
        } else {
            // Sort rows by the specified column
            // i64::MIN (a saturated -1E300) maps past the end: #VALUE! below.
            let sort_col_idx = sort_index
                .checked_sub(1)
                .map_or(usize::MAX, |i| i.max(0) as usize);
            if sort_col_idx >= cols {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }

            // Extract rows
            let mut row_data: Vec<Vec<LiteralValue>> = Vec::with_capacity(rows);
            for r in 0..rows {
                let mut row_vals: Vec<LiteralValue> = Vec::with_capacity(cols);
                for c in 0..cols {
                    row_vals.push(view.get_cell(r, c));
                }
                row_data.push(row_vals);
            }

            // Sort rows by the value in sort_col_idx (Excel's total order;
            // `sort_by` is stable, so ties keep their input order).
            let date_system = _ctx.date_system();
            let mut keyed: Vec<(SortKey, Vec<LiteralValue>)> = row_data
                .into_iter()
                .map(|row| (SortKey::new(&row[sort_col_idx], date_system), row))
                .collect();
            keyed.sort_by(|a, b| a.0.cmp_directed(&b.0, ascending));
            let row_data: Vec<Vec<LiteralValue>> = keyed.into_iter().map(|(_, row)| row).collect();

            Ok(collapse_if_scalar(row_data, _ctx.date_system()))
        }
    }
}

/// Integer option argument (GROUPBY / PIVOTBY codes) narrowed like a number
/// argument is: saturating, so 4294967296 does not wrap to 0.
fn saturating_i32(i: i64) -> i32 {
    i.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32
}

/* ───────────────────────── SORTBY() ───────────────────────── */

#[derive(Debug)]
pub struct SortByFn;
/// Sorts an array based on one or more aligned sort-by arrays.
///
/// `SORTBY` separates what is returned (`array`) from what determines ordering (`by_array`).
///
/// # Remarks
/// - Column criteria sort rows; row criteria sort columns. All criteria must use the same axis.
/// - `sort_order` must be `1` or `-1` and defaults to ascending when omitted.
/// - Additional `by_array`/`sort_order` criteria are processed left-to-right.
/// - Shape mismatches or invalid criteria return `#VALUE!`.
/// - Returns a spilled sorted array.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Sort names by score"
/// grid:
///   A1: "Charlie"
///   A2: "Alice"
///   A3: "Bob"
///   B1: 3
///   B2: 1
///   B3: 2
/// formula: '=SORTBY(A1:A3,B1:B3)'
/// expected: [["Alice"],["Bob"],["Charlie"]]
/// ```
///
/// ```yaml,sandbox
/// title: "Sort descending by key"
/// grid:
///   A1: "Q1"
///   A2: "Q2"
///   A3: "Q3"
///   B1: 100
///   B2: 300
///   B3: 200
/// formula: '=SORTBY(A1:A3,B1:B3,-1)'
/// expected: [["Q2"],["Q3"],["Q1"]]
/// ```
///
/// ```yaml,docs
/// related:
///   - SORT
///   - UNIQUE
///   - FILTER
/// faq:
///   - q: "How are multiple sort criteria applied?"
///     a: "SORTBY evaluates criteria left-to-right, using later by_array values only when earlier criteria compare equal."
///   - q: "Why do I get #VALUE! with SORTBY?"
///     a: "Each by_array must be one-dimensional and aligned to the same row or column axis; mismatched shapes return #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: SORTBY
/// Type: SortByFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: SORTBY(arg1: range@range, arg2: range@range, arg3?...: number@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for SortByFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "SORTBY"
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
                // array
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // by_array1
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // sort_order1 (optional, default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // Additional by_array/sort_order pairs can follow (variadic)
            ]
        });
        &SCHEMA
    }
    // The shared validator has a homogeneous repeating tail. SORTBY owns
    // its alternating range/scalar schema, including a final omitted order.
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let base = self.arg_schema();
        let schema: Vec<ArgSchema> = (0..args.len())
            .map(|i| {
                base[if i == 0 {
                    0
                } else if i % 2 == 1 {
                    1
                } else {
                    2
                }]
                .clone()
            })
            .collect();
        if let Err(e) = crate::args::validate_and_prepare(
            args,
            &schema,
            crate::args::ValidationOptions {
                warn_only: false,
                min_args: 2,
            },
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        self.eval(args, ctx)
            .map(|value| self.apply_format_propagation(value))
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 2 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }

        let view = match args[0].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let (rows, cols) = view.dims();
        if let Some(e) = view.materialization_error() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        if rows == 0 || cols == 0 {
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        // Parse sort criteria: pairs of (by_array, sort_order)
        // Arguments after array: by_array1, [sort_order1], [by_array2], [sort_order2], ...
        let mut sort_criteria: Vec<(Vec<SortKey>, bool)> = Vec::new();
        let mut vertical_axis = None;
        let mut arg_idx = 1;

        while arg_idx < args.len() {
            // by_array
            let by_view = match args[arg_idx].range_view_or_scalar() {
                Ok(v) => v,
                Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
            };
            let (by_rows, by_cols) = by_view.dims();
            if let Some(e) = by_view.materialization_error() {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
            }

            // A column criterion orders rows; a row criterion orders columns.
            // A singleton criterion uses the matching singleton axis.
            let vertical = if by_rows == 1 && by_cols == 1 {
                vertical_axis.unwrap_or(rows == 1)
            } else {
                by_cols == 1
            };
            let axis_len = if vertical { rows } else { cols };
            let compatible = if vertical {
                by_cols == 1 && by_rows == axis_len
            } else {
                by_rows == 1 && by_cols == axis_len
            };
            if !compatible || vertical_axis.is_some_and(|axis| axis != vertical) {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }
            vertical_axis = Some(vertical);
            arg_idx += 1;

            // Slots alternate unconditionally: scalar references are orders,
            // while a scalar in a by_array slot remains a criterion.
            let ascending = if arg_idx < args.len() {
                let order = if args[arg_idx].is_omitted() {
                    1.0
                } else {
                    let value = args[arg_idx].range_view_or_scalar()?.get_cell(0, 0);
                    crate::coercion::to_number_lenient(&value)?
                };
                arg_idx += 1;
                match order {
                    1.0 => true,
                    -1.0 => false,
                    _ => return Err(ExcelError::new(ExcelErrorKind::Value)),
                }
            } else {
                true
            };
            let keys = (0..axis_len)
                .map(|i| {
                    let value = if vertical {
                        by_view.get_cell(i, 0)
                    } else {
                        by_view.get_cell(0, i)
                    };
                    SortKey::new(&value, _ctx.date_system())
                })
                .collect();
            sort_criteria.push((keys, ascending));
        }

        // Sort indices, then materialize the result once. All views retain
        // their shared materialization-budget checks above.
        let vertical = vertical_axis.unwrap_or(true);
        let mut indices: Vec<usize> = (0..if vertical { rows } else { cols }).collect();
        indices.sort_by(|a, b| {
            for (keys, ascending) in &sort_criteria {
                let ord = keys[*a].cmp_directed(&keys[*b], *ascending);
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
        let out: Vec<Vec<LiteralValue>> = (0..rows)
            .map(|r| {
                (0..cols)
                    .map(|c| {
                        if vertical {
                            view.get_cell(indices[r], c)
                        } else {
                            view.get_cell(r, indices[c])
                        }
                    })
                    .collect()
            })
            .collect();

        Ok(collapse_if_scalar(out, _ctx.date_system()))
    }
}

/* ───────────────────────── RANDARRAY() ───────────────────────── */

#[derive(Debug)]
pub struct RandArrayFn;
/// Generates a random spilled array of numbers.
///
/// `RANDARRAY` can return decimal values or whole numbers in a specified range.
///
/// # Remarks
/// - Defaults: `rows=1`, `columns=1`, `min=0`, `max=1`, `whole_number=FALSE`.
/// - The function is non-deterministic and recalculates to new values.
/// - For whole numbers, values are generated in an inclusive integer range.
/// - `rows <= 0`, `columns <= 0`, or invalid integer bounds return `#VALUE!`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Generate a 2x3 decimal matrix"
/// formula: '=RANDARRAY(2,3)'
/// expected: "2x3 array of decimals in [0,1)"
/// ```
///
/// ```yaml,sandbox
/// title: "Generate six integer dice rolls"
/// formula: '=RANDARRAY(6,1,1,6,TRUE)'
/// expected: "6x1 array of integers from 1 to 6"
/// ```
///
/// ```yaml,docs
/// related:
///   - SEQUENCE
///   - SORT
///   - UNIQUE
/// faq:
///   - q: "Are RANDARRAY bounds inclusive?"
///     a: "In whole_number mode, min and max are inclusive integer bounds; in decimal mode values are generated over the numeric interval from min toward max."
///   - q: "Why does RANDARRAY recalculate on every recalc pass?"
///     a: "RANDARRAY is volatile and non-deterministic by design, so its spilled results are regenerated each evaluation."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: RANDARRAY
/// Type: RandArrayFn
/// Min args: 0
/// Max args: variadic
/// Variadic: true
/// Signature: RANDARRAY(arg1?: number@scalar, arg2?: number@scalar, arg3?: number@scalar, arg4?: number@scalar, arg5?...: logical@scalar)
/// Arg schema: arg1{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg4{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg5{kinds=logical,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}
/// Caps: VOLATILE
/// [formualizer-docgen:schema:end]
impl Function for RandArrayFn {
    fn caps(&self) -> crate::function::FnCaps {
        crate::function::FnCaps::VOLATILE | crate::function::FnCaps::MAY_SPILL
    }
    fn name(&self) -> &'static str {
        "RANDARRAY"
    }
    fn min_args(&self) -> usize {
        0
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                // rows (default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // columns (default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // min (default 0)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
                // max (default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // whole_number (default FALSE)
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
        });
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        use rand::Rng;

        // Extract numbers (allow float but coerce to i64 for dimensions)
        let num = |a: &ArgumentHandle| -> Result<f64, ExcelError> {
            Ok(match a.value()?.into_literal() {
                LiteralValue::Int(i) => i as f64,
                LiteralValue::Number(n) => n,
                LiteralValue::Error(e) => return Err(e),
                _other => {
                    return Err(ExcelError::new(ExcelErrorKind::Value));
                }
            })
        };

        let rows = if !args.is_empty() {
            num(&args[0])? as i64
        } else {
            1
        };
        let cols = if args.len() >= 2 {
            num(&args[1])? as i64
        } else {
            1
        };
        let min_val = if args.len() >= 3 { num(&args[2])? } else { 0.0 };
        let max_val = if args.len() >= 4 { num(&args[3])? } else { 1.0 };
        let whole_number = if args.len() >= 5 {
            matches!(args[4].value()?.into_literal(), LiteralValue::Boolean(true))
        } else {
            false
        };

        // Validate dimensions
        if rows <= 0 || cols <= 0 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }

        // Validate min <= max for whole numbers
        if whole_number && min_val > max_val {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }

        if let Some(e) = generated_array_too_large(rows, cols, ctx.materialized_array_cells()) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }

        let mut rng = ctx.rng_for_current(self.function_salt());
        let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(rows as usize);

        for _r in 0..rows {
            let mut row_vec: Vec<LiteralValue> = Vec::with_capacity(cols as usize);
            for _c in 0..cols {
                let value = if whole_number {
                    // Generate random integer in range [min, max] inclusive
                    let min_int = min_val.ceil() as i64;
                    let max_int = max_val.floor() as i64;
                    if min_int > max_int {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new(ExcelErrorKind::Value),
                        )));
                    }
                    let rand_int = rng.random_range(min_int..=max_int);
                    LiteralValue::Int(rand_int)
                } else {
                    // Generate random float in range [min, max)
                    let rand_float = rng.random::<f64>() * (max_val - min_val) + min_val;
                    LiteralValue::Number(rand_float)
                };
                row_vec.push(value);
            }
            out.push(row_vec);
        }

        Ok(collapse_if_scalar(out, ctx.date_system()))
    }
}

/* ───────────────────────── GROUPBY() ───────────────────────── */

/// Aggregation type for GROUPBY and PIVOTBY
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GroupAggregation {
    Sum,
    Average,
    Count,
    CountA,
    Max,
    Min,
    Product,
    StDev,
    StDevP,
    Var,
    VarP,
    Median,
}

impl GroupAggregation {
    fn from_literal(val: &LiteralValue) -> Option<Self> {
        match val {
            LiteralValue::Text(s) => Self::from_str(s),
            LiteralValue::Int(n) => Self::from_num(saturating_i32(*n)),
            LiteralValue::Number(n) => Self::from_num(*n as i32),
            _ => None,
        }
    }

    fn from_str(s: &str) -> Option<Self> {
        let upper = s.to_ascii_uppercase();
        match upper.as_str() {
            "SUM" => Some(Self::Sum),
            "AVERAGE" | "AVG" => Some(Self::Average),
            "COUNT" => Some(Self::Count),
            "COUNTA" => Some(Self::CountA),
            "MAX" => Some(Self::Max),
            "MIN" => Some(Self::Min),
            "PRODUCT" => Some(Self::Product),
            "STDEV" | "STDEV.S" => Some(Self::StDev),
            "STDEVP" | "STDEV.P" => Some(Self::StDevP),
            "VAR" | "VAR.S" => Some(Self::Var),
            "VARP" | "VAR.P" => Some(Self::VarP),
            "MEDIAN" => Some(Self::Median),
            _ => None,
        }
    }

    fn from_num(n: i32) -> Option<Self> {
        // Excel's AGGREGATE function_num mapping (common subset)
        match n {
            1 => Some(Self::Average),
            2 => Some(Self::Count),
            3 => Some(Self::CountA),
            4 => Some(Self::Max),
            5 => Some(Self::Min),
            6 => Some(Self::Product),
            7 => Some(Self::StDev),
            8 => Some(Self::StDevP),
            9 => Some(Self::Sum),
            10 => Some(Self::Var),
            11 => Some(Self::VarP),
            12 => Some(Self::Median),
            _ => None,
        }
    }

    fn apply(&self, values: &[f64]) -> f64 {
        if values.is_empty() {
            return match self {
                Self::Count | Self::CountA => 0.0,
                Self::Sum | Self::Product => 0.0,
                _ => f64::NAN,
            };
        }

        match self {
            Self::Sum => values.iter().sum(),
            Self::Average => values.iter().sum::<f64>() / values.len() as f64,
            Self::Count | Self::CountA => values.len() as f64,
            Self::Max => values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            Self::Min => values.iter().copied().fold(f64::INFINITY, f64::min),
            Self::Product => values.iter().product(),
            Self::StDev => {
                if values.len() < 2 {
                    return f64::NAN;
                }
                let mean = values.iter().sum::<f64>() / values.len() as f64;
                let variance = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>()
                    / (values.len() - 1) as f64;
                variance.sqrt()
            }
            Self::StDevP => {
                let mean = values.iter().sum::<f64>() / values.len() as f64;
                let variance =
                    values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / values.len() as f64;
                variance.sqrt()
            }
            Self::Var => {
                if values.len() < 2 {
                    return f64::NAN;
                }
                let mean = values.iter().sum::<f64>() / values.len() as f64;
                values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (values.len() - 1) as f64
            }
            Self::VarP => {
                let mean = values.iter().sum::<f64>() / values.len() as f64;
                values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / values.len() as f64
            }
            Self::Median => {
                let mut sorted = values.to_vec();
                sorted.sort_by(|a, b| {
                    a.partial_cmp(b)
                        .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
                });
                let mid = sorted.len() / 2;
                if sorted.len().is_multiple_of(2) {
                    (sorted[mid - 1] + sorted[mid]) / 2.0
                } else {
                    sorted[mid]
                }
            }
        }
    }
}

/// Helper to convert LiteralValue to a group key string
fn literal_to_group_key(v: &LiteralValue) -> String {
    match v {
        LiteralValue::Text(s) => s.clone(),
        LiteralValue::Int(i) => i.to_string(),
        LiteralValue::Number(n) => format!("{:.10}", n),
        LiteralValue::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        LiteralValue::Empty => String::new(),
        LiteralValue::Error(e) => format!("#{:?}", e.kind),
        LiteralValue::Array(_) => "[Array]".to_string(),
        LiteralValue::Date(d) => d.to_string(),
        LiteralValue::DateTime(dt) => dt.to_string(),
        LiteralValue::Time(t) => t.to_string(),
        LiteralValue::Duration(d) => format!("{:?}", d),
        LiteralValue::Pending => "[Pending]".to_string(),
    }
}

/// Helper to extract numeric value for aggregation
fn literal_to_num_opt(v: &LiteralValue) -> Option<f64> {
    match v {
        LiteralValue::Number(n) => Some(*n),
        LiteralValue::Int(i) => Some(*i as f64),
        LiteralValue::Boolean(b) => Some(if *b { 1.0 } else { 0.0 }),
        _ => None,
    }
}

#[derive(Debug)]
pub struct GroupByFn;

/// Groups rows by key fields and returns aggregated values as a spilled table.
///
/// `GROUPBY` summarizes one or more value columns using a selected aggregation function.
///
/// # Remarks
/// - `row_fields` and `values` must have the same row count.
/// - Aggregation can be supplied as text (for example `"SUM"`) or numeric code.
/// - Use `field_headers`, `total_depth`, and `sort_order` to control the result layout.
/// - Unlike Excel's filter mode, a supplied `filter_array` returns `#VALUE!` in Formualizer.
/// - A supplied `field_relationship` with multiple row fields also returns `#VALUE!`.
/// - Invalid aggregation names/codes return `#VALUE!`.
/// - Output is dynamic-array shaped and may include generated headers or totals.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Sum sales by region"
/// grid:
///   A1: "Region"
///   A2: "East"
///   A3: "West"
///   A4: "East"
///   B1: "Sales"
///   B2: 100
///   B3: 80
///   B4: 50
/// formula: '=GROUPBY(A1:A4,B1:B4,"SUM",3,0,1)'
/// expected: [["Region","Sales"],["East",150],["West",80]]
/// ```
///
/// ```yaml,sandbox
/// title: "Average with grand total"
/// grid:
///   A1: "Team"
///   A2: "A"
///   A3: "A"
///   A4: "B"
///   B1: "Score"
///   B2: 90
///   B3: 70
///   B4: 80
/// formula: '=GROUPBY(A1:A4,B1:B4,"AVERAGE",3,1,1)'
/// expected: "Grouped table with team averages plus grand total row"
/// ```
///
/// ```yaml,docs
/// related:
///   - PIVOTBY
///   - SORTBY
///   - UNIQUE
/// faq:
///   - q: "What shape constraints does GROUPBY enforce?"
///     a: "row_fields and values must have the same number of rows; mismatched heights return #VALUE!."
///   - q: "Can the aggregation function be numeric instead of text?"
///     a: "Yes. GROUPBY accepts either function names (like \"SUM\") or numeric function codes, and invalid entries return #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: GROUPBY
/// Type: GroupByFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: GROUPBY(arg1: range@range, arg2: range@range, arg3: any@scalar, arg4?: number@scalar, arg5?: number@scalar, arg6?...: number@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg4{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg5{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg6{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for GroupByFn {
    func_caps!(PURE, MAY_SPILL);
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        // The documented filter/field-relationship slots and vector/callable
        // selections belong here, not the scalar six-slot generic schema.
        if !(3..=8).contains(&args.len()) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        self.eval(args, ctx)
    }
    fn name(&self) -> &'static str {
        "GROUPBY"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                // row_fields - range to group by
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // values - range of values to aggregate
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // function - aggregation function (SUM, AVERAGE, etc.)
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
                // field_headers (optional) - 0: no headers, 1: has headers (default), 2: generate headers, 3: has headers + generate
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // total_depth (optional) - 0: no totals, 1: grand total, 2: subtotals, etc.
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
                // sort_order (optional) - 0: no sorting, 1: ascending, -1: descending, 2: by value asc, -2: by value desc
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
            ]
        });
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }

        // Get row_fields and values ranges
        let row_fields_view = match args[0].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let values_view = match args[1].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };

        // Core resolves actual function-provider intent while respecting real
        // name/local bindings. Unknown binding presence is not absence proof:
        // both metadata states remain uncertainty, without invoking a callback
        // or changing the legacy value/error produced below.
        if args[2].function_value_reference_intent().is_some() {
            _ctx.report_unavailable_operation(
                crate::operation_diagnostics::UnavailableOperation::UnverifiedFunctionMode {
                    name: self.name().into(),
                    mode: "function_reference_aggregation",
                },
            );
        }
        // Preserve the actual callable before literal conversion; a callback
        // refusal is distinct from an invalid legacy aggregation selector.
        let agg_value = args[2].value()?;
        let callable_arity = agg_value.as_callable().map(|f| f.arity());
        if callable_arity.is_some_and(|arity| arity != 1) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let agg_val = agg_value.into_literal();
        if let LiteralValue::Error(error) = &agg_val
            && callable_arity.is_none()
        {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                error.clone(),
            )));
        }
        let aggregation_vector = if let LiteralValue::Array(rows) = &agg_val {
            if rows.is_empty()
                || rows[0].is_empty()
                || !(rows.len() == 1 || rows.iter().all(|row| row.len() == 1))
            {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            if let Some(error) = rows.iter().flatten().find_map(|value| match value {
                LiteralValue::Error(error) => Some(error.clone()),
                _ => None,
            }) {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
            }
            true
        } else {
            false
        };
        let aggregation = GroupAggregation::from_literal(&agg_val);
        if aggregation.is_none() && callable_arity.is_none() && !aggregation_vector {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value().with_message("Invalid aggregation function"),
            )));
        }

        let (rf_rows, rf_cols) = row_fields_view.dims();
        let (val_rows, val_cols) = values_view.dims();
        // Reuse the provider-owned integer/vector option admission; explicit
        // omission retains its legacy numeric zero separately from auto intent.
        let (field_headers, automatic_headers) = PivotByFn::option(args, 3, 1)?;
        let (total_depth, automatic_totals) = PivotByFn::option(args, 4, 0)?;
        let (sort_order, sort_vector) = PivotByFn::sort_option(args, 5, rf_cols, val_cols)?;
        let (field_relationship, _) = PivotByFn::option(args, 7, 0)?;
        if !(0..=3).contains(&field_headers)
            || total_depth.unsigned_abs() as usize > rf_cols
            || !(0..=1).contains(&field_relationship)
        {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let mut filter_selected = false;
        if let Some(arg) = args.get(6)
            && !arg.is_omitted()
            && !matches!(arg.value()?.into_literal(), LiteralValue::Empty)
        {
            let filter = arg.range_view_or_scalar()?;
            if filter.dims() != (rf_rows, 1) {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            for row in 0..rf_rows {
                match filter.get_cell(row, 0) {
                    LiteralValue::Boolean(_) => {}
                    LiteralValue::Error(error) => {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                    }
                    _ => {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new_value(),
                        )));
                    }
                }
            }
            filter_selected = true;
        }

        // Determine if we have headers
        let has_headers = field_headers == 1 || field_headers == 3;
        let data_start_row = if has_headers { 1 } else { 0 };

        // Validate that row counts match (accounting for headers)
        if rf_rows != val_rows {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value)
                    .with_message("Row fields and values must have same number of rows"),
            )));
        }

        if rf_rows <= data_start_row {
            // No data rows
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        let unverified = |mode| {
            _ctx.report_unavailable_operation(
                crate::operation_diagnostics::UnavailableOperation::UnverifiedFunctionMode {
                    name: self.name().into(),
                    mode,
                },
            )
        };
        // These branches refuse before grouping: do not attribute later,
        // unexecuted defaults/hierarchy/sorts to a callback/filter refusal.
        if callable_arity.is_some() || aggregation_vector || filter_selected || sort_vector {
            if callable_arity.is_some() {
                unverified("callable_aggregation");
            } else if aggregation_vector {
                unverified("aggregation_vector");
            } else if filter_selected {
                unverified("filter_array");
            } else {
                unverified("sort_vector");
            }
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        if args.len() == 8 && rf_cols > 1 {
            // The official GROUPBY contract distinguishes Hierarchy0 and
            // Table1 here. Preserve the previous public VALUE refusal while
            // reporting the actual unresolved relationship selection.
            unverified("field_relationship");
            if field_relationship == 1 && total_depth.unsigned_abs() > 1 {
                // Table has no subtotal semantics. The reference does not
                // establish whether this combination errors or ignores them.
                unverified("table_subtotals");
            }
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let aggregation = aggregation.expect("validated legacy aggregation selector");
        if automatic_headers {
            unverified("automatic_headers");
        } else if field_headers == 1 {
            unverified("header_display");
        }
        if automatic_totals {
            unverified("automatic_totals");
        }
        if total_depth < 0 {
            unverified("negative_total_depth");
        }
        if total_depth.unsigned_abs() > 1 {
            unverified("subtotals");
        }
        if rf_cols > 1 {
            unverified("row_hierarchy");
        }
        if sort_order.unsigned_abs() > 1 && sort_order.unsigned_abs() as usize <= rf_cols {
            unverified("field_sort");
        }

        if sort_order.unsigned_abs() as usize > rf_cols {
            _ctx.report_unavailable_operation(
                crate::operation_diagnostics::UnavailableOperation::UnimplementedFunctionMode {
                    name: self.name().into(),
                    mode: "sort_by_value_column",
                },
            );
        }

        // Every cell of both ranges is read into the groups: hold them to the
        // cell budget a dense copy would have, before anything is allocated.
        // Key text is charged below, once per distinct key, so a uniform
        // tail's text is not counted per cell here.
        if let Some(error) = row_fields_view
            .cell_materialization_error()
            .or_else(|| values_view.cell_materialization_error())
        {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }
        let mut poll = super::super::utils::WorkPoll::new(_ctx.cancellation_token());
        let mut key_text = crate::engine::resource_ledger::ArrayTextMeter::new(
            _ctx.materialized_array_text_bytes(),
        );

        // Build groups: key -> list of values for each value column
        // For multi-column row_fields, concatenate keys
        let mut groups: std::collections::HashMap<String, Vec<Vec<f64>>> = HashMap::new();
        let mut group_order: Vec<String> = Vec::new();

        for r in data_start_row..rf_rows {
            poll.advance((rf_cols + val_cols) as u64)?;
            // Build composite key from all row_field columns
            let mut key_parts: Vec<String> = Vec::with_capacity(rf_cols);
            for c in 0..rf_cols {
                key_parts.push(literal_to_group_key(&row_fields_view.get_cell(r, c)));
            }
            let key = key_parts.join("\x00"); // Use null separator for composite keys

            // Get values for this row
            let mut row_values: Vec<Option<f64>> = Vec::with_capacity(val_cols);
            for c in 0..val_cols {
                row_values.push(literal_to_num_opt(&values_view.get_cell(r, c)));
            }

            // Add to groups
            if !groups.contains_key(&key) {
                // A key is held twice: in the map and in the output order.
                if let Err(error) = key_text.charge_bytes(key.len() as u64, 2) {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
                group_order.push(key.clone());
                groups.insert(key.clone(), vec![Vec::new(); val_cols]);
            }

            let group_vals = groups.get_mut(&key).unwrap();
            for (c, val) in row_values.iter().enumerate() {
                if let Some(v) = val {
                    group_vals[c].push(*v);
                }
            }
        }

        // Sort groups if requested
        if sort_order != 0 {
            group_order.sort_by(|a, b| if sort_order > 0 { a.cmp(b) } else { b.cmp(a) });
        }

        // One row per group, a header and a total.
        if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
            group_order.len().saturating_add(2),
            rf_cols.saturating_add(val_cols),
            _ctx.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }

        // Build output
        let mut output: Vec<Vec<LiteralValue>> = Vec::new();

        // Add header row if requested
        let generate_headers = field_headers == 2 || field_headers == 3;
        if generate_headers {
            let mut header_row: Vec<LiteralValue> = Vec::new();
            // Row field headers
            for c in 0..rf_cols {
                if has_headers {
                    header_row.push(row_fields_view.get_cell(0, c));
                } else {
                    header_row.push(LiteralValue::Text(format!("Field{}", c + 1)));
                }
            }
            // Value headers
            for c in 0..val_cols {
                if has_headers {
                    header_row.push(values_view.get_cell(0, c));
                } else {
                    header_row.push(LiteralValue::Text(format!("Value{}", c + 1)));
                }
            }
            output.push(header_row);
        }

        // Add grouped data rows
        for key in &group_order {
            poll.advance((rf_cols + val_cols) as u64)?;
            let mut row: Vec<LiteralValue> = Vec::new();

            // Add row field values (split composite key)
            let key_parts: Vec<&str> = key.split('\x00').collect();
            for part in &key_parts {
                row.push(LiteralValue::Text(part.to_string()));
            }

            // Add aggregated values
            let group_vals = groups.get(key).unwrap();
            for col_vals in group_vals {
                let result = aggregation.apply(col_vals);
                if result.is_nan() {
                    row.push(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)));
                } else if result.fract() == 0.0 && result.abs() < i64::MAX as f64 {
                    row.push(LiteralValue::Int(result as i64));
                } else {
                    row.push(LiteralValue::Number(result));
                }
            }
            output.push(row);
        }

        // Add grand total if requested
        if total_depth >= 1 {
            let mut total_row: Vec<LiteralValue> = Vec::new();
            // Empty cells for row fields (except first which says "Grand Total")
            total_row.push(LiteralValue::Text("Grand Total".to_string()));
            for _ in 1..rf_cols {
                total_row.push(LiteralValue::Empty);
            }

            // Aggregate all values across all groups
            for c in 0..val_cols {
                poll.advance(groups.len() as u64)?;
                let mut all_vals: Vec<f64> = Vec::new();
                for group_vals in groups.values() {
                    all_vals.extend(&group_vals[c]);
                }
                let result = aggregation.apply(&all_vals);
                if result.is_nan() {
                    total_row.push(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)));
                } else if result.fract() == 0.0 && result.abs() < i64::MAX as f64 {
                    total_row.push(LiteralValue::Int(result as i64));
                } else {
                    total_row.push(LiteralValue::Number(result));
                }
            }
            output.push(total_row);
        }

        if output.is_empty() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Calc),
            )));
        }

        Ok(collapse_if_scalar(output, _ctx.date_system()))
    }
}

/* ───────────────────────── PIVOTBY() ───────────────────────── */

#[derive(Debug)]
pub struct PivotByFn;

impl PivotByFn {
    // These options have provider-specific vector/blank semantics. Keep their
    // admission and classification here rather than changing generic validation.
    fn option<'a, 'b>(
        args: &[ArgumentHandle<'a, 'b>],
        index: usize,
        default: i32,
    ) -> Result<(i32, bool), ExcelError> {
        let value = match args.get(index) {
            // An explicitly omitted slot historically materializes as zero.
            // Preserve that computed selection while retaining automatic intent.
            Some(arg) if arg.is_omitted() => return Ok((0, true)),
            Some(arg) => arg.value()?.into_literal(),
            None => return Ok((default, true)),
        };
        match value {
            LiteralValue::Empty => Ok((default, true)),
            LiteralValue::Int(i) => i32::try_from(i)
                .map(|i| (i, false))
                .map_err(|_| ExcelError::new_value()),
            LiteralValue::Number(n)
                if n.is_finite()
                    && n.fract() == 0.0
                    && n >= i32::MIN as f64
                    && n <= i32::MAX as f64 =>
            {
                Ok((n as i32, false))
            }
            LiteralValue::Error(e) => Err(e),
            _ => Err(ExcelError::new_value()),
        }
    }

    fn sort_option<'a, 'b>(
        args: &[ArgumentHandle<'a, 'b>],
        index: usize,
        fields: usize,
        values: usize,
    ) -> Result<(i32, bool), ExcelError> {
        if let Some(arg) = args.get(index)
            && let LiteralValue::Array(rows) = arg.value()?.into_literal()
        {
            if rows.is_empty()
                || rows[0].is_empty()
                || !(rows.len() == 1 || rows.iter().all(|r| r.len() == 1))
            {
                return Err(ExcelError::new_value());
            }
            for value in rows.iter().flatten() {
                let n = match value {
                    LiteralValue::Int(i) => *i as f64,
                    LiteralValue::Number(n) => *n,
                    LiteralValue::Error(e) => return Err(e.clone()),
                    _ => return Err(ExcelError::new_value()),
                };
                if !n.is_finite() || n.fract() != 0.0 || n == 0.0 || n.abs() > fields as f64 {
                    return Err(ExcelError::new_value());
                }
            }
            // The legacy scalar path used zero for a vector; preserve that
            // result, with a typed uncertainty receipt at the sort selection.
            return Ok((0, true));
        }
        let (order, _) = Self::option(args, index, 0)?;
        if order.unsigned_abs() as usize > fields + values {
            return Err(ExcelError::new_value());
        }
        Ok((order, false))
    }
}

/// Builds a pivot-style summary matrix from row fields, column fields, and values.
///
/// `PIVOTBY` aggregates intersections of row keys and column keys into a dynamic result grid.
///
/// # Remarks
/// - `row_fields`, `col_fields`, and `values` must have matching row counts.
/// - Aggregation accepts text names (for example `"SUM"`) or numeric codes.
/// - Optional controls include header handling, row/column totals, and sort order.
/// - Current implementation uses the first column of `col_fields` and `values` for aggregation.
/// - Mismatched row counts and unsupported filter or callable aggregation options return `#VALUE!`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Pivot sales by region and quarter"
/// grid:
///   A1: "Region"
///   A2: "East"
///   A3: "East"
///   A4: "West"
///   B1: "Quarter"
///   B2: "Q1"
///   B3: "Q2"
///   B4: "Q1"
///   C1: "Sales"
///   C2: 100
///   C3: 150
///   C4: 120
/// formula: '=PIVOTBY(A1:A4,B1:B4,C1:C4,"SUM",3,0,1,0,1)'
/// expected: "Pivot table with regions as rows and quarters as columns"
/// ```
///
/// ```yaml,sandbox
/// title: "Pivot with totals enabled"
/// grid:
///   A1: "Dept"
///   A2: "Ops"
///   A3: "Ops"
///   A4: "Sales"
///   B1: "Month"
///   B2: "Jan"
///   B3: "Feb"
///   B4: "Jan"
///   C1: "Cost"
///   C2: 40
///   C3: 35
///   C4: 55
/// formula: '=PIVOTBY(A1:A4,B1:B4,C1:C4,"SUM",3,1,1,1,1)'
/// expected: "Pivot table including row and column totals"
/// ```
///
/// ```yaml,docs
/// related:
///   - GROUPBY
///   - SORTBY
///   - UNIQUE
/// faq:
///   - q: "What rows must align in PIVOTBY inputs?"
///     a: "row_fields, col_fields, and values must share the same row count; otherwise PIVOTBY returns #VALUE!."
///   - q: "What value range is currently aggregated?"
///     a: "Current implementation aggregates using the first value column (and first col_fields column for keys), so extra columns are not yet summarized independently."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: PIVOTBY
/// Type: PivotByFn
/// Min args: 4
/// Max args: variadic
/// Variadic: true
/// Signature: PIVOTBY(arg1: range@range, arg2: range@range, arg3: range@range, arg4: any@scalar, arg5?: number@scalar, arg6?: number@scalar, arg7?: number@scalar, arg8?: number@scalar, arg9?...: number@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg4{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg5{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg6{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg7{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg8{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg9{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for PivotByFn {
    func_caps!(PURE, MAY_SPILL);
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        // All eleven slots are validated by this provider, including vectors,
        // callable aggregation and omitted-in-place optional arguments.
        if !(4..=11).contains(&args.len()) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        self.eval(args, ctx)
    }
    fn name(&self) -> &'static str {
        "PIVOTBY"
    }
    fn min_args(&self) -> usize {
        4
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                // row_fields - range to group rows by
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // col_fields - range to group columns by
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // values - range of values to aggregate
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // function - aggregation function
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
                // field_headers (optional)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // row_total_depth (optional)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
                // row_sort_order (optional)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
                // col_total_depth (optional)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
                // col_sort_order (optional)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(0)),
                },
            ]
        });
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 4 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }

        // Get ranges
        let row_fields_view = match args[0].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let col_fields_view = match args[1].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let values_view = match args[2].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };

        // Inspect typed Core intent before ordinary value evaluation can lose
        // function-as-value identity to a name error. Even when binding
        // presence is unknown this is only uncertainty, never absence proof.
        if args[3].function_value_reference_intent().is_some() {
            _ctx.report_unavailable_operation(
                crate::operation_diagnostics::UnavailableOperation::UnverifiedFunctionMode {
                    name: self.name().into(),
                    mode: "function_reference_aggregation",
                },
            );
        }
        // Preserve callables until their actual selection seam. Converting one
        // to a literal first loses the distinction from an invalid aggregator.
        let agg_value = args[3].value()?;
        let callable_arity = agg_value.as_callable().map(|f| f.arity());
        if callable_arity.is_some_and(|n| n != 1 && n != 2) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let agg_val = agg_value.into_literal();
        if let LiteralValue::Error(e) = &agg_val
            && callable_arity.is_none()
        {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                e.clone(),
            )));
        }
        let aggregation_vector = if let LiteralValue::Array(rows) = &agg_val {
            if rows.is_empty()
                || rows[0].is_empty()
                || !(rows.len() == 1 || rows.iter().all(|row| row.len() == 1))
            {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            if let Some(error) = rows.iter().flatten().find_map(|value| match value {
                LiteralValue::Error(e) => Some(e.clone()),
                _ => None,
            }) {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
            }
            true
        } else {
            false
        };
        let aggregation = GroupAggregation::from_literal(&agg_val);
        if aggregation.is_none() && callable_arity.is_none() && !aggregation_vector {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value().with_message("Invalid aggregation function"),
            )));
        }

        let (rf_rows, rf_cols) = row_fields_view.dims();
        let (cf_rows, cf_cols) = col_fields_view.dims();
        let (val_rows, val_cols) = values_view.dims();

        let (field_headers, automatic_headers) = Self::option(args, 4, 1)?;
        let (row_total_depth, automatic_row_totals) = Self::option(args, 5, 0)?;
        let (col_total_depth, automatic_column_totals) = Self::option(args, 7, 0)?;
        let (row_sort_order, row_sort_vector) = Self::sort_option(args, 6, rf_cols, val_cols)?;
        let (col_sort_order, column_sort_vector) = Self::sort_option(args, 8, cf_cols, val_cols)?;
        let (relative_to, relative_default) = Self::option(args, 10, 0)?;
        if !(0..=3).contains(&field_headers)
            || row_total_depth.unsigned_abs() as usize > rf_cols
            || col_total_depth.unsigned_abs() as usize > cf_cols
            || !(0..=4).contains(&relative_to)
        {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        // Validate the documented Boolean column before reporting an ignored
        // filter. Do not classify an incompatible mask as valid unavailable.
        let mut filter_selected = false;
        if let Some(arg) = args.get(9) {
            let value = arg.value()?.into_literal();
            if !arg.is_omitted() && !matches!(value, LiteralValue::Empty) {
                let view = arg.range_view_or_scalar()?;
                if view.dims() != (rf_rows, 1) {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                        ExcelError::new_value(),
                    )));
                }
                for r in 0..rf_rows {
                    match view.get_cell(r, 0) {
                        LiteralValue::Boolean(_) => {}
                        LiteralValue::Error(e) => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                        }
                        _ => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                                ExcelError::new_value(),
                            )));
                        }
                    }
                }
                filter_selected = true;
            }
        }

        // Validate dimensions
        if rf_rows != cf_rows || rf_rows != val_rows {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value)
                    .with_message("All ranges must have same number of rows"),
            )));
        }

        let has_headers = field_headers == 1 || field_headers == 3;
        let data_start_row = if has_headers { 1 } else { 0 };

        if rf_rows <= data_start_row {
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        use crate::operation_diagnostics::UnavailableOperation;
        let known = |mode| {
            _ctx.report_unavailable_operation(UnavailableOperation::UnimplementedFunctionMode {
                name: self.name().into(),
                mode,
            })
        };
        let unverified = |mode| {
            _ctx.report_unavailable_operation(UnavailableOperation::UnverifiedFunctionMode {
                name: self.name().into(),
                mode,
            })
        };

        if callable_arity.is_some() || aggregation_vector {
            if aggregation_vector {
                unverified("aggregation_vector");
            } else {
                known("callable_aggregation");
                if callable_arity == Some(2) {
                    unverified("relative_to");
                }
            }
            // The old literal conversion rejected these requests with VALUE.
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        if filter_selected {
            known("filter_array");
            // Public dispatch previously refused this valid tenth slot with
            // VALUE. Admission now reaches this precise validated refusal.
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let aggregation = aggregation.expect("validated aggregation");

        if row_sort_vector || column_sort_vector {
            if row_sort_vector {
                unverified("row_sort_vector");
            }
            if column_sort_vector {
                unverified("column_sort_vector");
            }
            // The public schema previously refused vectors; preserve VALUE
            // until vector-sort semantics are established.
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        if automatic_headers {
            let inferred = match (values_view.get_cell(0, 0), values_view.get_cell(1, 0)) {
                (LiteralValue::Text(_), LiteralValue::Int(_) | LiteralValue::Number(_)) => {
                    Some(true)
                }
                (LiteralValue::Int(_) | LiteralValue::Number(_), _) => Some(false),
                _ => None,
            };
            if inferred.is_some_and(|expected| expected != has_headers) {
                known("automatic_headers");
            } else {
                unverified("automatic_headers");
            }
        } else if field_headers == 1 {
            unverified("header_display");
        }
        if automatic_row_totals {
            known("automatic_row_totals");
        }
        if automatic_column_totals {
            known("automatic_column_totals");
        }
        if row_total_depth < 0 {
            known("negative_row_total_depth");
        }
        if col_total_depth < 0 {
            known("negative_column_total_depth");
        }
        if row_total_depth.unsigned_abs() > 1 {
            unverified("row_subtotals");
        }
        if col_total_depth.unsigned_abs() > 1 {
            unverified("column_subtotals");
        }
        if rf_cols > 1 {
            unverified("row_hierarchy");
        }
        if cf_cols > 1 {
            unverified("column_hierarchy");
        }
        if row_sort_order.unsigned_abs() as usize > rf_cols {
            known("row_sort_by_value_column");
        } else if row_sort_order.unsigned_abs() > 1 {
            unverified("row_field_sort");
        }
        if col_sort_order.unsigned_abs() as usize > cf_cols {
            unverified("column_sort_by_value_column");
        } else if col_sort_order.unsigned_abs() > 1 {
            unverified("column_field_sort");
        }
        // A scalar legacy aggregator has one input; relative_to has no effect
        // for that branch. Two-input callbacks select it above.

        if cf_cols > 1 {
            _ctx.report_unavailable_operation(
                crate::operation_diagnostics::UnavailableOperation::UnimplementedFunctionMode {
                    name: self.name().into(),
                    mode: "multiple_column_fields",
                },
            );
        }
        if val_cols > 1 {
            _ctx.report_unavailable_operation(
                crate::operation_diagnostics::UnavailableOperation::UnimplementedFunctionMode {
                    name: self.name().into(),
                    mode: "multiple_values",
                },
            );
        }

        // Collect unique row and column keys
        let mut row_keys: Vec<String> = Vec::new();
        let mut col_keys: Vec<String> = Vec::new();
        let mut row_key_set: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut col_key_set: std::collections::HashSet<String> = std::collections::HashSet::new();

        // The row fields are read whole; the column fields and the values by
        // their first column, one cell of each per row of the row fields.
        if let Some(error) = row_fields_view.cell_materialization_error() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }
        let mut poll = super::super::utils::WorkPoll::new(_ctx.cancellation_token());
        let mut key_text = crate::engine::resource_ledger::ArrayTextMeter::new(
            _ctx.materialized_array_text_bytes(),
        );

        // Build pivot data: (row_key, col_key) -> values
        let mut pivot_data: HashMap<(String, String), Vec<f64>> = HashMap::new();

        for r in data_start_row..rf_rows {
            poll.advance(rf_cols as u64 + 2)?;
            // Build row key
            let mut row_key_parts: Vec<String> = Vec::with_capacity(rf_cols);
            for c in 0..rf_cols {
                row_key_parts.push(literal_to_group_key(&row_fields_view.get_cell(r, c)));
            }
            let row_key = row_key_parts.join("\x00");

            // Build col key (use first column of col_fields for simplicity)
            // TODO(phase6): PIVOTBY only uses first col of col_fields/values.
            let col_key = literal_to_group_key(&col_fields_view.get_cell(r, 0));

            // Get value (use first column of values)
            let val = literal_to_num_opt(&values_view.get_cell(r, 0));

            // Track unique keys in order
            if !row_key_set.contains(&row_key) {
                row_key_set.insert(row_key.clone());
                row_keys.push(row_key.clone());
            }
            if !col_key_set.contains(&col_key) {
                col_key_set.insert(col_key.clone());
                col_keys.push(col_key.clone());
            }

            // Add to pivot data. A new pair of keys is held by the map.
            let entry = match pivot_data.entry((row_key, col_key)) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let (row_key, col_key) = entry.key();
                    if let Err(error) =
                        key_text.charge_bytes(row_key.len() as u64 + col_key.len() as u64, 1)
                    {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                    }
                    entry.insert(Vec::new())
                }
            };
            if let Some(v) = val {
                entry.push(v);
            }
        }

        // Sort keys if requested
        if row_sort_order != 0 {
            row_keys.sort_by(|a, b| {
                if row_sort_order > 0 {
                    a.cmp(b)
                } else {
                    b.cmp(a)
                }
            });
        }
        if col_sort_order != 0 {
            col_keys.sort_by(|a, b| {
                if col_sort_order > 0 {
                    a.cmp(b)
                } else {
                    b.cmp(a)
                }
            });
        }

        // The grid is one row per row key by one column per column key (plus
        // headers and totals), which can be far larger than the input: `n`
        // rows with distinct keys on both axes make an `n x n` grid.
        if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
            row_keys.len().saturating_add(2),
            rf_cols.saturating_add(col_keys.len()).saturating_add(1),
            _ctx.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }

        // Build output grid
        let mut output: Vec<Vec<LiteralValue>> = Vec::new();

        // Header row: empty cells for row fields + column keys
        let generate_headers = field_headers == 2 || field_headers == 3;
        if generate_headers || has_headers {
            let mut header_row: Vec<LiteralValue> = Vec::new();
            // Empty cells for row field columns
            for _ in 0..rf_cols {
                header_row.push(LiteralValue::Empty);
            }
            // Column headers
            for col_key in &col_keys {
                // Split composite key and use the visible parts
                let parts: Vec<&str> = col_key.split('\x00').collect();
                header_row.push(LiteralValue::Text(parts.join(" ")));
            }
            // Total column header
            if col_total_depth >= 1 {
                header_row.push(LiteralValue::Text("Total".to_string()));
            }
            output.push(header_row);
        }

        // Data rows
        for row_key in &row_keys {
            let mut row: Vec<LiteralValue> = Vec::new();

            // Row field values
            let row_parts: Vec<&str> = row_key.split('\x00').collect();
            for part in &row_parts {
                row.push(LiteralValue::Text(part.to_string()));
            }

            // Values for each column
            let mut row_total_vals: Vec<f64> = Vec::new();
            for col_key in &col_keys {
                poll.tick()?;
                let key = (row_key.clone(), col_key.clone());
                let vals = pivot_data.get(&key).map(|v| v.as_slice()).unwrap_or(&[]);
                let result = aggregation.apply(vals);

                // Collect for row total
                row_total_vals.extend(vals);

                if result.is_nan() || vals.is_empty() {
                    row.push(LiteralValue::Empty);
                } else if result.fract() == 0.0 && result.abs() < i64::MAX as f64 {
                    row.push(LiteralValue::Int(result as i64));
                } else {
                    row.push(LiteralValue::Number(result));
                }
            }

            // Row total
            if col_total_depth >= 1 {
                let result = aggregation.apply(&row_total_vals);
                if result.is_nan() {
                    row.push(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)));
                } else if result.fract() == 0.0 && result.abs() < i64::MAX as f64 {
                    row.push(LiteralValue::Int(result as i64));
                } else {
                    row.push(LiteralValue::Number(result));
                }
            }

            output.push(row);
        }

        // Grand total row
        if row_total_depth >= 1 {
            let mut total_row: Vec<LiteralValue> = Vec::new();
            total_row.push(LiteralValue::Text("Total".to_string()));
            for _ in 1..rf_cols {
                total_row.push(LiteralValue::Empty);
            }

            let mut grand_total_vals: Vec<f64> = Vec::new();
            for col_key in &col_keys {
                let mut col_vals: Vec<f64> = Vec::new();
                for row_key in &row_keys {
                    poll.tick()?;
                    let key = (row_key.clone(), col_key.clone());
                    if let Some(vals) = pivot_data.get(&key) {
                        col_vals.extend(vals);
                    }
                }
                grand_total_vals.extend(&col_vals);
                let result = aggregation.apply(&col_vals);
                if result.is_nan() {
                    total_row.push(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)));
                } else if result.fract() == 0.0 && result.abs() < i64::MAX as f64 {
                    total_row.push(LiteralValue::Int(result as i64));
                } else {
                    total_row.push(LiteralValue::Number(result));
                }
            }

            // Grand total of grand totals
            if col_total_depth >= 1 {
                let result = aggregation.apply(&grand_total_vals);
                if result.is_nan() {
                    total_row.push(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)));
                } else if result.fract() == 0.0 && result.abs() < i64::MAX as f64 {
                    total_row.push(LiteralValue::Int(result as i64));
                } else {
                    total_row.push(LiteralValue::Number(result));
                }
            }

            output.push(total_row);
        }

        if output.is_empty() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Calc),
            )));
        }

        Ok(collapse_if_scalar(output, _ctx.date_system()))
    }
}

/* ───────────────────────── FILTER() ───────────────────────── */

#[derive(Debug)]
pub struct FilterFn;
/// Filters rows from an array using a Boolean include mask.
///
/// `FILTER` returns only rows where the include condition evaluates to true.
///
/// # Remarks
/// - `include` must have the same row count as `array`, or a single row used as broadcast.
/// - A row is kept if any include cell for that row is truthy.
/// - If no rows match, `if_empty` is returned when supplied; otherwise `#CALC!`.
/// - Dimension mismatches return `#VALUE!`.
/// - Results spill as dynamic arrays.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Filter active records"
/// grid:
///   A1: "Ana"
///   B1: true
///   A2: "Bo"
///   B2: false
///   A3: "Cy"
///   B3: true
/// formula: '=FILTER(A1:A3,B1:B3)'
/// expected: [["Ana"],["Cy"]]
/// ```
///
/// ```yaml,sandbox
/// title: "Return fallback when no rows match"
/// grid:
///   A1: 10
///   A2: 20
///   B1: false
///   B2: false
/// formula: '=FILTER(A1:A2,B1:B2,"No matches")'
/// expected: "No matches"
/// ```
///
/// ```yaml,docs
/// related:
///   - XLOOKUP
///   - UNIQUE
///   - SORT
/// faq:
///   - q: "What happens when include has no TRUE rows?"
///     a: "FILTER returns if_empty when provided; otherwise it returns #CALC! to signal an empty result set."
///   - q: "How strict is include shape matching?"
///     a: "include must match array row count or be a single broadcast row; incompatible dimensions return #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: FILTER
/// Type: FilterFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: FILTER(arg1: range@range, arg2: range@range, arg3?...: any@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for FilterFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "FILTER"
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
                // array
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // include
                //
                // Not `by_ref`: in practice this argument is a computed boolean
                // array (`B2:B5="Jakarta"`) rather than a bare reference, and a
                // by-ref argument that does not resolve to a reference is
                // rejected with #REF! during argument preparation.
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // if_empty optional scalar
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
            ]
        });
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 2 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }
        let array_view = args[0].range_view_or_scalar_with_sheet_bounds()?;
        let include_view = args[1].range_view_or_scalar_with_sheet_bounds()?;

        let (array_rows, array_cols) = array_view.dims();
        if let Some(e) = array_view.cell_materialization_error() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        if array_rows == 0 || array_cols == 0 {
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        let (include_rows, include_cols) = include_view.dims();
        if let Some(e) = include_view.cell_materialization_error() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        if include_rows != array_rows && include_rows != 1 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }

        let (array_ar, _) = array_view.active_dims();
        let (include_ar, include_ac) = include_view.active_dims();
        let active_rows = if include_rows == 1 {
            array_ar
        } else {
            array_ar.max(include_ar).min(array_rows)
        };

        let row_matches_include = |include_r: usize| -> bool {
            let check_cols = include_ac.min(include_cols);
            for c in 0..check_cols {
                if include_view.get_cell(include_r, c).is_truthy() {
                    return true;
                }
            }
            if check_cols < include_cols {
                let tail_cell = if include_r < include_ar {
                    include_view.right_tail_cell(include_r)
                } else {
                    include_view.corner_tail_cell()
                };
                if tail_cell.is_truthy() {
                    return true;
                }
            }
            false
        };

        let mut poll = super::super::utils::WorkPoll::new(_ctx.cancellation_token());
        let mut text_meter = crate::engine::resource_ledger::ArrayTextMeter::new(
            _ctx.materialized_array_text_bytes(),
        );
        let mut result: Vec<Vec<LiteralValue>> = Vec::new();
        for r in 0..active_rows {
            poll.advance(array_cols as u64 + include_ac.min(include_cols) as u64 + 1)?;
            let include_r = if include_rows == array_rows { r } else { 0 };
            if row_matches_include(include_r) {
                let mut row_out: Vec<LiteralValue> = Vec::with_capacity(array_cols);
                for c in 0..array_cols {
                    let cell = array_view.get_cell(r, c);
                    if let Err(err) = text_meter.charge(&cell) {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(err)));
                    }
                    row_out.push(cell);
                }
                result.push(row_out);
            }
        }

        let tail_rows = array_rows - active_rows;
        if tail_rows > 0 {
            let tail_matches = if include_rows == 1 {
                row_matches_include(0)
            } else {
                let mut matched = false;
                let check_cols = include_ac.min(include_cols);
                for c in 0..check_cols {
                    if include_view.bottom_tail_cell(c).is_truthy() {
                        matched = true;
                        break;
                    }
                }
                if !matched
                    && check_cols < include_cols
                    && include_view.corner_tail_cell().is_truthy()
                {
                    matched = true;
                }
                matched
            };

            if tail_matches {
                poll.advance(array_cols as u64)?;
                let (_, array_ac) = array_view.active_dims();
                let mut bottom_tail = Vec::with_capacity(array_cols);
                for c in 0..array_cols {
                    let cell = if c < array_ac {
                        array_view.bottom_tail_cell(c)
                    } else {
                        array_view.corner_tail_cell()
                    };
                    if let Err(err) = text_meter.charge(&cell) {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(err)));
                    }
                    bottom_tail.push(cell);
                }
                let matched_core_rows = result.len();
                let total_rows = matched_core_rows + tail_rows;
                let mut ib = crate::arrow_store::IngestBuilder::new(
                    "__tmp",
                    array_cols,
                    matched_core_rows.clamp(1, 32 * 1024),
                    _ctx.date_system(),
                );
                for row in result {
                    ib.append_row(&row).expect("append_row for FILTER");
                }
                let core_sheet = std::sync::Arc::new(ib.finish());
                return Ok(crate::traits::CalcValue::Range(
                    crate::engine::range_view::RangeView::from_core_and_tail(
                        total_rows,
                        array_cols,
                        matched_core_rows,
                        array_cols,
                        core_sheet,
                        Vec::new(),
                        bottom_tail,
                        LiteralValue::Empty,
                        _ctx.cancellation_token(),
                        _ctx.materialized_array_cells(),
                    )
                    // The matched tail is still stored once: keep the budget
                    // a dense copy of it is charged against.
                    .with_tail_text_budget(array_view.tail_text_budget()),
                ));
            }
        }

        if result.is_empty() {
            if args.len() >= 3 {
                return args[2].value();
            }
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Calc),
            )));
        }

        Ok(crate::traits::CalcValue::Range(
            crate::engine::range_view::RangeView::from_owned_rows(result, _ctx.date_system()),
        ))
    }
}

/* ───────────────────────── UNIQUE() ───────────────────────── */

#[derive(Debug)]
pub struct UniqueFn;
/// Returns distinct rows or columns from a range.
///
/// `UNIQUE` preserves first-occurrence order and can optionally return only values that appear once.
///
/// # Remarks
/// - Defaults: `by_col=FALSE`, `exactly_once=FALSE`.
/// - With `by_col=FALSE`, uniqueness is evaluated by full rows.
/// - With `by_col=TRUE`, uniqueness is evaluated by full columns.
/// - With `exactly_once=TRUE`, only entries with frequency 1 are returned.
/// - Text compares case-insensitively (`"a"` and `"A"` are duplicates; the first spelling is
///   kept), and numbers compare by value whatever their storage.
/// - When nothing occurs exactly once, returns `#CALC!`.
/// - Result spills as an array.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Unique values by row"
/// grid:
///   A1: "A"
///   A2: "A"
///   A3: "B"
///   A4: "C"
/// formula: '=UNIQUE(A1:A4)'
/// expected: [["A"],["B"],["C"]]
/// ```
///
/// ```yaml,sandbox
/// title: "Only values that appear once"
/// grid:
///   A1: 1
///   A2: 1
///   A3: 2
///   A4: 3
/// formula: '=UNIQUE(A1:A4,FALSE,TRUE)'
/// expected: [[2],[3]]
/// ```
///
/// ```yaml,docs
/// related:
///   - FILTER
///   - SORT
///   - SORTBY
/// faq:
///   - q: "What does exactly_once=TRUE change?"
///     a: "Instead of returning first occurrences, UNIQUE returns only rows or columns whose full key appears exactly one time."
///   - q: "How does by_col affect uniqueness checks?"
///     a: "by_col=FALSE compares entire rows, while by_col=TRUE compares entire columns and spills unique columns."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: UNIQUE
/// Type: UniqueFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: UNIQUE(arg1: range@range, arg2?: logical@scalar, arg3?...: logical@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=logical,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}; arg3{kinds=logical,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for UniqueFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "UNIQUE"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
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
        });
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let view = match args[0].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let (rows, cols) = view.dims();
        if let Some(e) = view.materialization_error() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        if rows == 0 || cols == 0 {
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        let by_col = if args.len() >= 2 {
            matches!(args[1].value()?.into_literal(), LiteralValue::Boolean(true))
        } else {
            false
        };
        let exactly_once = if args.len() >= 3 {
            matches!(args[2].value()?.into_literal(), LiteralValue::Boolean(true))
        } else {
            false
        };

        let date_system = _ctx.date_system();
        // Folding text can expand it. Bound each temporary key and charge
        // each distinct key once for as long as the map holds it.
        let limit = _ctx.materialized_array_text_bytes();
        let mut retained = crate::engine::resource_ledger::ArrayTextMeter::new(limit);
        let mut poll = super::super::utils::WorkPoll::new(_ctx.cancellation_token());
        let mut key_part = |value: &LiteralValue, bytes: &mut u64| {
            poll.advance(match value {
                LiteralValue::Text(s) => (s.len() as u64).max(1),
                _ => 1,
            })?;
            let key = UniqueKey::of(value, date_system);
            if let UniqueKey::Text(s) | UniqueKey::Other(s) = &key {
                *bytes = bytes.saturating_add(s.len() as u64);
                if *bytes > limit {
                    return Err(crate::engine::resource_ledger::materialization_budget_error());
                }
            }
            Ok(key)
        };
        if by_col {
            // Keep first-occurrence indices instead of a second copy of keys.
            let mut counts: HashMap<Vec<UniqueKey>, (usize, usize)> = HashMap::new();
            for c in 0..cols {
                let mut bytes = 0;
                let mut col_key: Vec<UniqueKey> = Vec::with_capacity(rows);
                for r in 0..rows {
                    col_key.push(key_part(&view.get_cell(r, c), &mut bytes)?);
                }
                let entry = counts.entry(col_key).or_insert((0, c));
                if entry.0 == 0 {
                    retained.charge_bytes(bytes, 1)?;
                }
                entry.0 += 1;
            }

            // Consume the map so full-column keys are freed before output
            // allocation. Sorting indices restores first-occurrence order.
            let mut selected: Vec<usize> = counts
                .into_values()
                .filter_map(|(count, first)| (!exactly_once || count == 1).then_some(first))
                .collect();
            selected.sort_unstable();
            if selected.is_empty() {
                // Excel: nothing occurs exactly once.
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Calc),
                )));
            }

            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                let mut row = Vec::with_capacity(selected.len());
                for &c in &selected {
                    row.push(view.get_cell(r, c));
                }
                out.push(row);
            }
            return Ok(collapse_if_scalar(out, _ctx.date_system()));
        }

        // Excel identity key -> index into `order`; `order` keeps each
        // distinct row's first spelling and its occurrence count.
        let mut seen: HashMap<Vec<UniqueKey>, usize> = HashMap::new();
        let mut order: Vec<(Vec<LiteralValue>, usize)> = Vec::new();
        for r in 0..rows {
            let mut row_vals = Vec::with_capacity(cols);
            let mut key = Vec::with_capacity(cols);
            let mut bytes = 0;
            for c in 0..cols {
                let value = view.get_cell(r, c);
                key.push(key_part(&value, &mut bytes)?);
                row_vals.push(value);
            }
            match seen.entry(key) {
                std::collections::hash_map::Entry::Occupied(slot) => order[*slot.get()].1 += 1,
                std::collections::hash_map::Entry::Vacant(slot) => {
                    retained.charge_bytes(bytes, 1)?;
                    slot.insert(order.len());
                    order.push((row_vals, 1));
                }
            }
        }

        let out: Vec<Vec<LiteralValue>> = order
            .into_iter()
            .filter(|(_, count)| !exactly_once || *count == 1)
            .map(|(row, _)| row)
            .collect();
        if out.is_empty() {
            // Excel: nothing occurs exactly once.
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Calc),
            )));
        }
        Ok(collapse_if_scalar(out, _ctx.date_system()))
    }
}

/// Excel's value identity for UNIQUE: text compares case-insensitively (the
/// first spelling is kept), every numeric form (`Int`, `Number`, date/time
/// serials) compares by value with `-0` folded onto `0`, and errors compare
/// by kind.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum UniqueKey {
    Number(u64),
    EmptyText,
    Text(String),
    Bool(bool),
    Error(ExcelErrorKind),
    Empty,
    /// Values with no Excel cell identity (nested arrays, pending).
    Other(String),
}

impl UniqueKey {
    fn of(v: &LiteralValue, date_system: crate::engine::DateSystem) -> Self {
        let num = |n: f64| UniqueKey::Number(if n == 0.0 { 0f64 } else { n }.to_bits());
        match v {
            LiteralValue::Int(i) => num(*i as f64),
            LiteralValue::Number(n) => num(*n),
            LiteralValue::Date(_)
            | LiteralValue::DateTime(_)
            | LiteralValue::Time(_)
            | LiteralValue::Duration(_) => match v.as_serial_number_for(date_system) {
                Some(n) => num(n),
                None => UniqueKey::Other(format!("{v:?}")),
            },
            // Empty text differs from nonempty text whose wide key is empty.
            LiteralValue::Text(s) if s.is_empty() => UniqueKey::EmptyText,
            // Excel's case-insensitive identity, as text criteria compare it:
            // `Σ`, `σ` and final `ς` are one letter, which `to_lowercase` misses.
            LiteralValue::Text(s) => UniqueKey::Text(crate::builtins::utils::text_equality_key(s)),
            LiteralValue::Boolean(b) => UniqueKey::Bool(*b),
            LiteralValue::Error(e) => UniqueKey::Error(e.kind),
            LiteralValue::Empty => UniqueKey::Empty,
            LiteralValue::Array(_) | LiteralValue::Pending => UniqueKey::Other(format!("{v:?}")),
        }
    }
}

/* ───────────────────────── SEQUENCE() ───────────────────────── */

#[derive(Debug)]
pub struct SequenceFn;
/// Generates a sequential numeric array with configurable size, start, and step.
///
/// `SEQUENCE` fills values row-by-row and returns a dynamic spill.
///
/// # Remarks
/// - Defaults: `columns=1`, `start=1`, `step=1`.
/// - `rows` and `columns` must be positive; otherwise returns `#VALUE!`.
/// - Values are emitted as integers when integral, otherwise as floating-point numbers.
/// - Result spills to the requested dimensions.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Simple vertical sequence"
/// formula: '=SEQUENCE(5)'
/// expected: [[1],[2],[3],[4],[5]]
/// ```
///
/// ```yaml,sandbox
/// title: "2x3 sequence with custom start and step"
/// formula: '=SEQUENCE(2,3,10,5)'
/// expected: [[10,15,20],[25,30,35]]
/// ```
///
/// ```yaml,docs
/// related:
///   - RANDARRAY
///   - TAKE
///   - DROP
/// faq:
///   - q: "What input values are invalid for SEQUENCE?"
///     a: "rows and columns must be positive numbers; zero or negative sizes return #VALUE!."
///   - q: "Does SEQUENCE fill by rows or by columns first?"
///     a: "SEQUENCE fills row-by-row across columns, then continues on the next row using the same step increment."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: SEQUENCE
/// Type: SequenceFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: SEQUENCE(arg1: number@scalar, arg2?: number@scalar, arg3?: number@scalar, arg4?...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg4{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for SequenceFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "SEQUENCE"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                // rows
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
                // columns (default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // start (default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
                // step (default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Int(1)),
                },
            ]
        });
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        // Extract numbers (allow float but coerce to i64 for dimensions)
        let num = |a: &ArgumentHandle| -> Result<f64, ExcelError> {
            Ok(match a.value()?.into_literal() {
                LiteralValue::Int(i) => i as f64,
                LiteralValue::Number(n) => n,
                _other => {
                    return Err(ExcelError::new(ExcelErrorKind::Value));
                }
            })
        };
        let rows_f = num(&args[0])?;
        let rows = rows_f as i64;
        let optional_num = |index: usize, default: f64| -> Result<f64, ExcelError> {
            match args.get(index) {
                Some(arg) if !arg.is_omitted() => num(arg),
                _ => Ok(default),
            }
        };
        let cols = optional_num(1, 1.0)? as i64;
        let start = optional_num(2, 1.0)?;
        let step = optional_num(3, 1.0)?;
        if rows <= 0 || cols <= 0 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }
        if let Some(e) = generated_array_too_large(rows, cols, ctx.materialized_array_cells()) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(rows as usize);
        let mut current = start;
        for _r in 0..rows {
            let mut row_vec: Vec<LiteralValue> = Vec::with_capacity(cols as usize);
            for _c in 0..cols {
                // Use Int when value integral & within i64 range
                if (current.fract().abs() < 1e-12) && current.abs() < (i64::MAX as f64) {
                    row_vec.push(LiteralValue::Int(current as i64));
                } else {
                    row_vec.push(LiteralValue::Number(current));
                }
                current += step;
            }
            out.push(row_vec);
        }

        Ok(collapse_if_scalar(out, ctx.date_system()))
    }
}

/* ───────────────────────── TRANSPOSE() ───────────────────────── */

#[derive(Debug)]
pub struct TransposeFn;
/// Swaps rows and columns in an input range.
///
/// `TRANSPOSE` returns a spilled array whose shape is the inverse of the source shape.
///
/// # Remarks
/// - Input with shape `R x C` returns output shape `C x R`.
/// - Empty input returns an empty spill.
/// - Errors in source cells are preserved in transposed positions.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Transpose a row into a column"
/// grid:
///   A1: 10
///   B1: 20
///   C1: 30
/// formula: '=TRANSPOSE(A1:C1)'
/// expected: [[10],[20],[30]]
/// ```
///
/// ```yaml,sandbox
/// title: "Transpose a 2x2 matrix"
/// grid:
///   A1: 1
///   B1: 2
///   A2: 3
///   B2: 4
/// formula: '=TRANSPOSE(A1:B2)'
/// expected: [[1,3],[2,4]]
/// ```
///
/// ```yaml,docs
/// related:
///   - TAKE
///   - DROP
///   - HSTACK
/// faq:
///   - q: "What happens to errors inside the source array?"
///     a: "TRANSPOSE preserves error values and only changes their position in the output matrix."
///   - q: "Does TRANSPOSE return a scalar for 1x1 inputs?"
///     a: "Yes. After transposition, a 1x1 result collapses to a scalar in this engine."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: TRANSPOSE
/// Type: TransposeFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: TRANSPOSE(arg1: range@range)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for TransposeFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "TRANSPOSE"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        false
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![ArgSchema {
                kinds: smallvec::smallvec![ArgKind::Range],
                required: true,
                by_ref: false,
                shape: ShapeKind::Range,
                coercion: CoercionPolicy::None,
                max: None,
                repeating: None,
                default: None,
            }]
        });
        &SCHEMA
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let view = match args[0].range_view_or_scalar() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let (rows, cols) = view.dims();
        if let Some(e) = view.materialization_error() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        // The result is `cols x rows`, and a wide array is charged more than
        // a tall one of the same cell count: check the shape being built.
        if let Some(e) = crate::engine::resource_ledger::materialized_cells_exceed(
            cols,
            rows,
            _ctx.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        if rows == 0 || cols == 0 {
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        let mut out: Vec<Vec<LiteralValue>> = vec![Vec::with_capacity(rows); cols];
        for (c, col) in out.iter_mut().enumerate().take(cols) {
            for r in 0..rows {
                col.push(view.get_cell(r, c));
            }
        }
        Ok(collapse_if_scalar(out, _ctx.date_system()))
    }
}

/* ───────────────────────── TAKE() ───────────────────────── */

#[derive(Debug)]
pub struct TakeFn;
/// Returns a subset from the start or end of rows and optional columns.
///
/// `TAKE` extracts leading or trailing portions of an array based on signed counts.
///
/// # Remarks
/// - Positive counts take from the start; negative counts take from the end.
/// - Provide at least one row or column count.
/// - A count larger than the source dimension keeps the whole dimension, as in Excel.
/// - A whole-column or whole-row reference has its full sheet height or width.
/// - Empty selections return `#CALC!`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Take top two rows"
/// grid:
///   A1: 10
///   A2: 20
///   A3: 30
/// formula: '=TAKE(A1:A3,2)'
/// expected: [[10],[20]]
/// ```
///
/// ```yaml,sandbox
/// title: "Take last row and last two columns"
/// grid:
///   A1: 1
///   B1: 2
///   C1: 3
///   A2: 4
///   B2: 5
///   C2: 6
/// formula: '=TAKE(A1:C2,-1,-2)'
/// expected: [[5,6]]
/// ```
///
/// ```yaml,docs
/// related:
///   - DROP
///   - CHOOSEROWS
///   - CHOOSECOLS
/// faq:
///   - q: "How are negative rows or columns interpreted?"
///     a: "Negative counts take from the end of the array, so TAKE(...,-1) returns the last row and TAKE(...,,-1) returns the last column."
///   - q: "What if the count is larger than the array?"
///     a: "TAKE keeps the whole array, as in Excel."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: TAKE
/// Type: TakeFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: TAKE(arg1: range@range, arg2: number@scalar, arg3?...: number@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for TakeFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "TAKE"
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
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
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
                    default: None,
                },
            ]
        });
        &SCHEMA
    }
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        dispatch_take_or_drop(self, args, ctx, take_window)
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let view = match args[0].range_view_or_scalar_with_sheet_bounds() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let (rows, cols) = view.dims();
        if rows == 0 || cols == 0 {
            return Err(ExcelError::new(ExcelErrorKind::Calc));
        }
        let window = take_window(args, rows, cols)?;
        if window.is_empty() {
            return Err(ExcelError::new(ExcelErrorKind::Calc));
        }
        Ok(kept_window_of_view(&view, window, _ctx.date_system()))
    }
}

/// The part of an array that `TAKE` or `DROP` keeps: rows `row_start..row_end` and columns
/// `column_start..column_end` (end exclusive), counted from the top left of the array.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct KeptWindow {
    row_start: usize,
    row_end: usize,
    column_start: usize,
    column_end: usize,
}

impl KeptWindow {
    fn height(&self) -> usize {
        self.row_end.saturating_sub(self.row_start)
    }

    fn width(&self) -> usize {
        self.column_end.saturating_sub(self.column_start)
    }

    /// A window with no row or no column, which `TAKE` and `DROP` report as `#CALC!`.
    fn is_empty(&self) -> bool {
        self.height() == 0 || self.width() == 0
    }
}

/// A row or column count of `TAKE` or `DROP`, truncated toward zero; a value that is not a
/// number counts as 0.
fn signed_count_argument(count_argument: &ArgumentHandle<'_, '_>) -> Result<i64, ExcelError> {
    Ok(match count_argument.value()?.into_literal() {
        LiteralValue::Int(count) => count,
        LiteralValue::Number(count) => count as i64,
        _ => 0,
    })
}

/// The window `TAKE` keeps of a `height` by `width` array. A count past the array keeps the
/// whole axis, as in Excel; an omitted count keeps the whole axis.
fn take_window(
    args: &[ArgumentHandle<'_, '_>],
    height: usize,
    width: usize,
) -> Result<KeptWindow, ExcelError> {
    let signed_height = height as i64;
    let signed_width = width as i64;
    let take_rows = if args[1].is_omitted() {
        signed_height
    } else {
        signed_count_argument(&args[1])?
    };
    let take_columns = args
        .get(2)
        .filter(|count_argument| !count_argument.is_omitted())
        .map(signed_count_argument)
        .transpose()?;

    // Excel keeps the whole array when more rows or columns are asked for than it has.
    let take_rows = take_rows.clamp(-signed_height, signed_height);
    let (row_start, row_end) = if take_rows >= 0 {
        (0usize, take_rows as usize)
    } else {
        ((signed_height + take_rows) as usize, height)
    };
    let (column_start, column_end) = match take_columns {
        Some(take_columns) => {
            let take_columns = take_columns.clamp(-signed_width, signed_width);
            if take_columns >= 0 {
                (0usize, take_columns as usize)
            } else {
                ((signed_width + take_columns) as usize, width)
            }
        }
        None => (0usize, width),
    };
    Ok(KeptWindow {
        row_start,
        row_end,
        column_start,
        column_end,
    })
}

/// The window `DROP` keeps of a `height` by `width` array.
fn drop_window(
    args: &[ArgumentHandle<'_, '_>],
    height: usize,
    width: usize,
) -> Result<KeptWindow, ExcelError> {
    let signed_height = height as i64;
    let signed_width = width as i64;
    let drop_rows = signed_count_argument(&args[1])?;
    let drop_columns = if args.len() >= 3 {
        Some(signed_count_argument(&args[2])?)
    } else {
        None
    };
    let (row_start, row_end) = if drop_rows >= 0 {
        (drop_rows.min(signed_height) as usize, height)
    } else {
        (0usize, (signed_height + drop_rows).max(0) as usize)
    };
    let (column_start, column_end) = match drop_columns {
        Some(drop_columns) if drop_columns >= 0 => (drop_columns.min(signed_width) as usize, width),
        Some(drop_columns) => (0usize, (signed_width + drop_columns).max(0) as usize),
        None => (0usize, width),
    };
    Ok(KeptWindow {
        row_start,
        row_end,
        column_start,
        column_end,
    })
}

/// The window `TAKE` or `DROP` keeps of a `height` by `width` array, given the call's arguments.
type ChooseKeptWindow =
    fn(&[ArgumentHandle<'_, '_>], usize, usize) -> Result<KeptWindow, ExcelError>;

/// Dispatch of `TAKE` and `DROP`. A reference argument is narrowed to the kept rectangle before
/// anything reads it ([`kept_window_of_reference`]). The default dispatch would first resolve
/// the whole reference to validate it, which reads a whole column and records a read of every
/// used cell in it, the formula's own cell included. Every other call is validated against the
/// schema and evaluated, as the default dispatch does.
fn dispatch_take_or_drop<'a, 'b, 'c>(
    function: &dyn Function,
    args: &'c [ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
    choose_window: ChooseKeptWindow,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    // Only the arities the schema accepts; validation reports the others.
    if (2..=3).contains(&args.len())
        && let Some(result) = kept_window_of_reference(&args[0], ctx, |height, width| {
            choose_window(args, height, width)
        })
    {
        return Ok(function.apply_format_propagation(result));
    }
    use crate::args::{ValidationOptions, validate_and_prepare_inline};
    if let Err(error) = validate_and_prepare_inline(
        args,
        function.arg_schema(),
        ValidationOptions {
            warn_only: false,
            min_args: function.min_args(),
        },
    ) {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
    }
    function
        .eval(args, ctx)
        .map(|result| function.apply_format_propagation(result))
}

/// `TAKE` or `DROP` of a reference, with the kept rectangle worked out from the reference's
/// bounds so that only that rectangle is read: a whole column reads only its used rows, the
/// blank rows below them stay virtual, and a runtime cycle check records only the kept cells.
/// The result is a lazy view of the workbook cells.
///
/// `None` hands the argument to the view path in the caller: an argument that is not a bounded
/// reference (an array, a computed value, a defined name, a whole axis over the array budget),
/// a count that is an error, an empty window, or a window over the array budget. The view path
/// reports those exactly as before.
fn kept_window_of_reference<'a, 'b>(
    array_argument: &ArgumentHandle<'a, 'b>,
    ctx: &dyn FunctionContext<'b>,
    choose_window: impl FnOnce(usize, usize) -> Result<KeptWindow, ExcelError>,
) -> Option<crate::traits::CalcValue<'b>> {
    if !array_argument.may_return_reference() {
        return None;
    }
    let Ok(FunctionResolution::Reference(reference)) = array_argument.resolve_reference_or_value()
    else {
        return None;
    };
    let array_cell_budget = ctx.materialized_array_cells();
    let bounded_reference =
        crate::reference::bounded_whole_axis(&reference, Some(array_cell_budget))
            .unwrap_or(reference);
    let ReferenceType::Range {
        sheet,
        start_row: Some(start_row),
        start_col: Some(start_column),
        end_row: Some(end_row),
        end_col: Some(end_column),
        ..
    } = bounded_reference
    else {
        return None;
    };
    let height = usize::try_from(end_row.checked_sub(start_row)?.checked_add(1)?).ok()?;
    let width = usize::try_from(end_column.checked_sub(start_column)?.checked_add(1)?).ok()?;
    let window = choose_window(height, width).ok()?;
    if window.is_empty()
        || crate::engine::resource_ledger::materialized_cells_exceed(
            window.height(),
            window.width(),
            array_cell_budget,
        )
        .is_some()
    {
        return None;
    }
    let offset = |position: usize| u32::try_from(position).ok();
    let kept_reference = ReferenceType::Range {
        sheet,
        start_row: Some(start_row.checked_add(offset(window.row_start)?)?),
        start_col: Some(start_column.checked_add(offset(window.column_start)?)?),
        end_row: Some(start_row.checked_add(offset(window.row_end - 1)?)?),
        end_col: Some(start_column.checked_add(offset(window.column_end - 1)?)?),
        start_row_abs: false,
        start_col_abs: false,
        end_row_abs: false,
        end_col_abs: false,
    };
    let kept_view = ctx
        .resolve_range_view(&kept_reference, ctx.current_sheet())
        .ok()?;
    let kept_view = array_argument.with_context_cancel_token(kept_view);
    if kept_view.dims() != (window.height(), window.width()) {
        return None;
    }
    Some(single_cell_as_scalar(kept_view, ctx.date_system()))
}

/// The `window` of `view` that `TAKE` or `DROP` keeps. A view of workbook cells is narrowed
/// without copying; an array or a computed view is copied into a dense array. Both are held
/// to the array budget of a dense copy.
fn kept_window_of_view<'b>(
    view: &crate::engine::range_view::RangeView<'b>,
    window: KeptWindow,
    date_system: crate::engine::DateSystem,
) -> crate::traits::CalcValue<'b> {
    if let Some(error) = view.window_materialization_error(
        window.row_start,
        window.column_start,
        window.height(),
        window.width(),
    ) {
        return crate::traits::CalcValue::Scalar(LiteralValue::Error(error));
    }
    if view.is_sheet_backed() {
        let kept_view = view.sub_view(
            window.row_start,
            window.column_start,
            window.height(),
            window.width(),
        );
        return single_cell_as_scalar(kept_view, date_system);
    }
    let mut kept_rows: Vec<Vec<LiteralValue>> = Vec::with_capacity(window.height());
    for row in window.row_start..window.row_end {
        let mut kept_row: Vec<LiteralValue> = Vec::with_capacity(window.width());
        for column in window.column_start..window.column_end {
            kept_row.push(view.get_cell(row, column));
        }
        kept_rows.push(kept_row);
    }
    collapse_if_scalar(kept_rows, date_system)
}

/// A one-cell view as the scalar a dense `TAKE` or `DROP` result of one cell gives; any larger
/// view unchanged.
fn single_cell_as_scalar<'b>(
    view: crate::engine::range_view::RangeView<'b>,
    date_system: crate::engine::DateSystem,
) -> crate::traits::CalcValue<'b> {
    if view.dims() == (1, 1) {
        return collapse_if_scalar(vec![vec![view.get_cell(0, 0)]], date_system);
    }
    crate::traits::CalcValue::Range(view)
}

/* ───────────────────────── DROP() ───────────────────────── */

#[derive(Debug)]
pub struct DropFn;
/// Removes rows and optional columns from the start or end of an array.
///
/// `DROP` is the complement of `TAKE` and returns the remaining spilled subset.
///
/// # Remarks
/// - Positive counts drop from the start; negative counts drop from the end.
/// - `rows` is required; `columns` is optional.
/// - Dropping all rows or columns returns `#CALC!`.
/// - Invalid source references propagate errors.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Drop header row"
/// grid:
///   A1: "Month"
///   A2: "Jan"
///   A3: "Feb"
/// formula: '=DROP(A1:A3,1)'
/// expected: [["Jan"],["Feb"]]
/// ```
///
/// ```yaml,sandbox
/// title: "Drop last column"
/// grid:
///   A1: 10
///   B1: 20
///   C1: 30
/// formula: '=DROP(A1:C1,0,-1)'
/// expected: [[10,20]]
/// ```
///
/// ```yaml,docs
/// related:
///   - TAKE
///   - CHOOSEROWS
///   - CHOOSECOLS
/// faq:
///   - q: "What does a negative drop count mean?"
///     a: "Negative counts drop from the end, so DROP(array,0,-1) removes the last column and keeps the leading columns."
///   - q: "What if DROP removes every row or column?"
///     a: "DROP returns #CALC! when no rows or columns remain."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: DROP
/// Type: DropFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: DROP(arg1: range@range, arg2: number@scalar, arg3?...: number@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for DropFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "DROP"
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
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Range],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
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
                    default: None,
                },
            ]
        });
        &SCHEMA
    }
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        dispatch_take_or_drop(self, args, ctx, drop_window)
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let view = match args[0].range_view_or_scalar_with_sheet_bounds() {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        let (rows, cols) = view.dims();
        if rows == 0 || cols == 0 {
            return Err(ExcelError::new(ExcelErrorKind::Calc));
        }
        let window = drop_window(args, rows, cols)?;
        if window.is_empty() {
            return Err(ExcelError::new(ExcelErrorKind::Calc));
        }
        Ok(kept_window_of_view(&view, window, _ctx.date_system()))
    }
}

pub fn register_builtins() {
    use crate::function_registry::register_builtin;
    use std::sync::Arc;
    register_builtin(Arc::new(XLookupFn));
    register_builtin(Arc::new(FilterFn));
    register_builtin(Arc::new(UniqueFn));
    register_builtin(Arc::new(SequenceFn));
    register_builtin(Arc::new(TransposeFn));
    register_builtin(Arc::new(TakeFn));
    register_builtin(Arc::new(DropFn));
    register_builtin(Arc::new(XMatchFn));
    register_builtin(Arc::new(SortFn));
    register_builtin(Arc::new(SortByFn));
    register_builtin(Arc::new(RandArrayFn));
    register_builtin(Arc::new(GroupByFn));
    register_builtin(Arc::new(PivotByFn));
}

/* ───────────────────────── tests ───────────────────────── */

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_parse::parser::{ASTNode, ASTNodeType, ReferenceType};
    use std::sync::Arc;

    #[test]
    fn test_all_dynamic_functions_registered() {
        // Ensure builtins are registered
        crate::builtins::load_builtins();

        let functions = [
            "XLOOKUP",
            "FILTER",
            "UNIQUE",
            "SEQUENCE",
            "TRANSPOSE",
            "TAKE",
            "DROP",
            "XMATCH",
            "SORT",
            "SORTBY",
            "RANDARRAY",
            "GROUPBY",
            "PIVOTBY",
        ];

        for name in &functions {
            let result = crate::function_registry::get("", name);
            assert!(result.is_some(), "Function {} should be registered", name);
        }
    }

    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    fn range(r: &str, sr: u32, sc: u32, er: u32, ec: u32) -> ASTNode {
        ASTNode::new(
            ASTNodeType::Reference {
                original: r.into(),
                reference: ReferenceType::range(None, Some(sr), Some(sc), Some(er), Some(ec)),
            },
            None,
        )
    }

    /// `{10;20;30}`, counting its evaluations.
    #[derive(Debug)]
    struct CountingArrayFn(Arc<std::sync::atomic::AtomicUsize>);
    impl Function for CountingArrayFn {
        func_caps!(PURE);
        fn name(&self) -> &'static str {
            "COUNTINGARRAY"
        }
        fn min_args(&self) -> usize {
            0
        }
        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(crate::traits::CalcValue::Scalar(LiteralValue::Array(
                [10.0, 20.0, 30.0]
                    .map(|n| vec![LiteralValue::Number(n)])
                    .to_vec(),
            )))
        }
    }

    #[test]
    fn xlookup_return_errors_are_values_for_counting_functions() {
        crate::builtins::load_builtins();
        let mut engine =
            crate::engine::Engine::new(TestWorkbook::new(), crate::engine::EvalConfig::default());
        for (row, formula) in [
            (1, "=COUNTA(XLOOKUP(1,A1:A3,Undefined()))"),
            (2, "=COUNTBLANK(XLOOKUP(1,A1:A3,Undefined()))"),
        ] {
            engine
                .set_cell_formula("Sheet1", row, 2, formualizer_parse::parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (row, expected) in [(1, 1.0), (2, 0.0)] {
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 2),
                Some(LiteralValue::Number(expected))
            );
        }
    }

    #[test]
    fn xlookup_reference_preserves_earlier_argument_errors() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        crate::builtins::load_builtins();
        let calls = Arc::new(AtomicUsize::new(0));
        let wb = TestWorkbook::new().with_function(Arc::new(CountingArrayFn(calls.clone())));
        let mut engine = crate::engine::Engine::new(wb, crate::engine::EvalConfig::default());
        for (i, formula) in [
            "=SUM(XLOOKUP(1/0,A1:A3,Undefined()))",
            "=SUM(XLOOKUP(1,1/0,Undefined()))",
            "=SUM(XLOOKUP(1/0,A1:A3,COUNTINGARRAY()))",
            "=SUM(XLOOKUP(1,1/0,COUNTINGARRAY()))",
        ]
        .iter()
        .enumerate()
        {
            engine
                .set_cell_formula(
                    "Sheet1",
                    i as u32 + 1,
                    2,
                    formualizer_parse::parser::parse(formula).unwrap(),
                )
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for row in 1..=4 {
            assert!(matches!(
                engine.get_cell_value("Sheet1", row, 2),
                Some(LiteralValue::Error(error)) if error.kind == ExcelErrorKind::Div
            ));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn xlookup_in_a_reference_position_evaluates_its_arguments_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        crate::builtins::load_builtins();
        for (formula, expected, stored) in [
            (
                "=SUM(XLOOKUP(2,{1;2;3},COUNTINGARRAY()))",
                LiteralValue::Number(20.0),
                20.,
            ),
            (
                "=ROWS(XLOOKUP(2,{1;2;3},COUNTINGARRAY()))",
                LiteralValue::Int(1),
                1.,
            ),
            (
                "=COLUMNS(XLOOKUP(2,{1;2;3},COUNTINGARRAY()))",
                LiteralValue::Int(1),
                1.,
            ),
        ] {
            // The interpreter's AST path.
            let calls = Arc::new(AtomicUsize::new(0));
            let wb = TestWorkbook::new().with_function(Arc::new(CountingArrayFn(calls.clone())));
            let ctx = wb.interpreter();
            let result = ctx
                .evaluate_ast(&formualizer_parse::parser::parse(formula).unwrap())
                .unwrap()
                .into_literal();
            assert_eq!(result, expected);
            assert_eq!(calls.load(Ordering::SeqCst), 1, "AST path");

            // The engine's arena path.
            let calls = Arc::new(AtomicUsize::new(0));
            let wb = TestWorkbook::new().with_function(Arc::new(CountingArrayFn(calls.clone())));
            let mut engine = crate::engine::Engine::new(wb, crate::engine::EvalConfig::default());
            engine
                .set_cell_formula(
                    "Sheet1",
                    1,
                    1,
                    formualizer_parse::parser::parse(formula).unwrap(),
                )
                .unwrap();
            engine.evaluate_all().unwrap();
            assert_eq!(
                engine.get_cell_value("Sheet1", 1, 1),
                Some(LiteralValue::Number(stored))
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1, "arena path");
        }
    }

    #[test]
    fn xlookup_basic_exact_and_if_not_found() {
        let wb = TestWorkbook::new().with_function(Arc::new(XLookupFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("a".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("b".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(20));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A2", 1, 1, 2, 1);
        let return_range = range("B1:B2", 1, 2, 2, 2);
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        let key_b = lit(LiteralValue::Text("b".into()));
        let args = vec![
            ArgumentHandle::new(&key_b, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(20.0));
        let key_missing = lit(LiteralValue::Text("z".into()));
        let if_nf = lit(LiteralValue::Text("NF".into()));
        let args_nf = vec![
            ArgumentHandle::new(&key_missing, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&if_nf, &ctx),
        ];
        let v_nf = f
            .dispatch(&args_nf, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v_nf, LiteralValue::Text("NF".into()));
    }

    #[test]
    fn xlookup_declared_length_mismatch_is_value_on_the_ast_path() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(XLookupFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(20));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        let key = lit(LiteralValue::Int(2));
        let not_found = lit(LiteralValue::Text("nf".into()));
        // B3 is blank: the declared length still differs. (Whole-column
        // references need an engine; see engine::tests::xlookup_declared_length.)
        let cases = [(range("A1:A2", 1, 1, 2, 1), range("B1:B3", 1, 2, 3, 2))];
        for (lookup, ret) in &cases {
            let args = vec![
                ArgumentHandle::new(&key, &ctx),
                ArgumentHandle::new(lookup, &ctx),
                ArgumentHandle::new(ret, &ctx),
                ArgumentHandle::new(&not_found, &ctx),
            ];
            match f
                .dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal()
            {
                LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Value),
                other => panic!("expected #VALUE!, got {other:?}"),
            }
        }
        // Equal declared lengths still search.
        let lookup = range("A1:A2", 1, 1, 2, 1);
        let ret = range("B1:B2", 1, 2, 2, 2);
        let args = vec![
            ArgumentHandle::new(&key, &ctx),
            ArgumentHandle::new(&lookup, &ctx),
            ArgumentHandle::new(&ret, &ctx),
        ];
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(20.0)
        );
    }

    #[test]
    fn modern_reverse_array_numeric_zero_only_matches_numeric_zero_candidates() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(XLookupFn))
            .with_function(Arc::new(XMatchFn));
        let ctx = wb.interpreter();
        let xlookup = ctx.context.get_function("", "XLOOKUP").unwrap();
        let xmatch = ctx.context.get_function("", "XMATCH").unwrap();
        let zero_mode = lit(LiteralValue::Int(0));
        let reverse = lit(LiteralValue::Int(-1));
        let not_found = lit(LiteralValue::Text("NF".into()));
        let needles = [LiteralValue::Number(0.0), LiteralValue::Number(-0.0)];

        for vertical in [false, true] {
            let candidates = vec![
                LiteralValue::Boolean(false),
                LiteralValue::Text("0".into()),
                LiteralValue::Number(-0.0),
                LiteralValue::Number(0.0),
                LiteralValue::Boolean(false),
                LiteralValue::Text("0".into()),
            ];
            let payloads = vec![
                LiteralValue::Int(10),
                LiteralValue::Int(20),
                LiteralValue::Int(30),
                LiteralValue::Int(40),
                LiteralValue::Int(50),
                LiteralValue::Int(60),
            ];
            let no_zero = vec![
                LiteralValue::Boolean(false),
                LiteralValue::Text("0".into()),
                LiteralValue::Text(String::new()),
                LiteralValue::Empty,
                LiteralValue::Text("0".into()),
                LiteralValue::Boolean(false),
            ];
            let rows = |values: Vec<LiteralValue>| {
                if vertical {
                    values.into_iter().map(|value| vec![value]).collect()
                } else {
                    vec![values]
                }
            };
            let lookup_array = lit(LiteralValue::Array(rows(candidates)));
            let return_array = lit(LiteralValue::Array(rows(payloads.clone())));
            let no_zero_array = lit(LiteralValue::Array(rows(no_zero)));
            let no_zero_returns = lit(LiteralValue::Array(rows(payloads)));

            for needle_value in needles.clone() {
                let needle = lit(needle_value);
                let xmatch_args = vec![
                    ArgumentHandle::new(&needle, &ctx),
                    ArgumentHandle::new(&lookup_array, &ctx),
                    ArgumentHandle::new(&zero_mode, &ctx),
                    ArgumentHandle::new(&reverse, &ctx),
                ];
                assert_eq!(
                    xmatch
                        .dispatch(&xmatch_args, &ctx.function_context(None))
                        .unwrap()
                        .into_literal(),
                    LiteralValue::Int(4)
                );

                let xlookup_args = vec![
                    ArgumentHandle::new(&needle, &ctx),
                    ArgumentHandle::new(&lookup_array, &ctx),
                    ArgumentHandle::new(&return_array, &ctx),
                    ArgumentHandle::new(&not_found, &ctx),
                    ArgumentHandle::new(&zero_mode, &ctx),
                    ArgumentHandle::new(&reverse, &ctx),
                ];
                assert_eq!(
                    xlookup
                        .dispatch(&xlookup_args, &ctx.function_context(None))
                        .unwrap()
                        .into_literal(),
                    LiteralValue::Number(40.0)
                );

                let missing_match_args = vec![
                    ArgumentHandle::new(&needle, &ctx),
                    ArgumentHandle::new(&no_zero_array, &ctx),
                    ArgumentHandle::new(&zero_mode, &ctx),
                    ArgumentHandle::new(&reverse, &ctx),
                ];
                let missing_match = xmatch
                    .dispatch(&missing_match_args, &ctx.function_context(None))
                    .unwrap()
                    .into_literal();
                assert!(
                    matches!(missing_match, LiteralValue::Error(ref error) if error.kind == ExcelErrorKind::Na),
                    "XMATCH should reject non-numeric zero candidates, got {missing_match:?}"
                );

                let missing_lookup_args = vec![
                    ArgumentHandle::new(&needle, &ctx),
                    ArgumentHandle::new(&no_zero_array, &ctx),
                    ArgumentHandle::new(&no_zero_returns, &ctx),
                    ArgumentHandle::new(&not_found, &ctx),
                    ArgumentHandle::new(&zero_mode, &ctx),
                    ArgumentHandle::new(&reverse, &ctx),
                ];
                assert_eq!(
                    xlookup
                        .dispatch(&missing_lookup_args, &ctx.function_context(None))
                        .unwrap()
                        .into_literal(),
                    LiteralValue::Text("NF".into())
                );
            }
        }
    }

    #[test]
    fn xlookup_match_modes_next_smaller_larger() {
        let wb = TestWorkbook::new().with_function(Arc::new(XLookupFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(3));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let return_range = range("B1:B3", 1, 2, 3, 2);
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        let needle_25 = lit(LiteralValue::Int(25));
        let mm_next_smaller = lit(LiteralValue::Int(-1));
        let nf_text = lit(LiteralValue::Text("NF".into()));
        let args_smaller = vec![
            ArgumentHandle::new(&needle_25, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf_text, &ctx),
            ArgumentHandle::new(&mm_next_smaller, &ctx),
        ];
        let v_smaller = f
            .dispatch(&args_smaller, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v_smaller, LiteralValue::Number(2.0));
        let mm_next_larger = lit(LiteralValue::Int(1));
        let nf_text2 = lit(LiteralValue::Text("NF".into()));
        let args_larger = vec![
            ArgumentHandle::new(&needle_25, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf_text2, &ctx),
            ArgumentHandle::new(&mm_next_larger, &ctx),
        ];
        let v_larger = f
            .dispatch(&args_larger, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v_larger, LiteralValue::Number(3.0));
    }

    #[test]
    fn xlookup_wildcard_and_not_found_default_na() {
        let wb = TestWorkbook::new().with_function(Arc::new(XLookupFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("Alpha".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Beta".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Gamma".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(100))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(200))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(300));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let return_range = range("B1:B3", 1, 2, 3, 2);
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        // Wildcard should match Beta (*et*) with match_mode 2
        let pattern = lit(LiteralValue::Text("*et*".into()));
        let match_mode_wild = lit(LiteralValue::Int(2));
        let nf_binding = lit(LiteralValue::Text("NF".into()));
        let args_wild = vec![
            ArgumentHandle::new(&pattern, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf_binding, &ctx),
            ArgumentHandle::new(&match_mode_wild, &ctx),
        ];
        let v_wild = f
            .dispatch(&args_wild, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v_wild, LiteralValue::Number(200.0));
        // Escaped wildcard literal ~* should not match Beta
        let pattern_lit_star = lit(LiteralValue::Text("~*eta".into()));
        let args_lit = vec![
            ArgumentHandle::new(&pattern_lit_star, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf_binding, &ctx),
            ArgumentHandle::new(&match_mode_wild, &ctx),
        ];
        let v_lit = f
            .dispatch(&args_lit, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v_lit {
            LiteralValue::Text(s) => assert_eq!(s, "NF"),
            other => panic!("expected NF text got {other:?}"),
        }
        // Not found without if_not_found -> #N/A
        let missing = lit(LiteralValue::Text("Zeta".into()));
        let args_nf = vec![
            ArgumentHandle::new(&missing, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
        ];
        let v_nf = f
            .dispatch(&args_nf, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v_nf {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Na),
            other => panic!("expected #N/A got {other:?}"),
        }
    }

    #[test]
    fn xlookup_unicode_exact_and_wildcard_are_case_insensitive() {
        let wb = TestWorkbook::new().with_function(Arc::new(XLookupFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("ИВАН".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Петр".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Иванов".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(100))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(200))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(300));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let return_range = range("B1:B3", 1, 2, 3, 2);
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        let nf = lit(LiteralValue::Text("NF".into()));

        let exact = lit(LiteralValue::Text("иван".into()));
        let exact_args = vec![
            ArgumentHandle::new(&exact, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf, &ctx),
        ];
        let exact_v = f
            .dispatch(&exact_args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(exact_v, LiteralValue::Number(100.0));

        let wildcard = lit(LiteralValue::Text("ив?н*".into()));
        let wildcard_mode = lit(LiteralValue::Int(2));
        let wildcard_args = vec![
            ArgumentHandle::new(&wildcard, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf, &ctx),
            ArgumentHandle::new(&wildcard_mode, &ctx),
        ];
        let wildcard_v = f
            .dispatch(&wildcard_args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(wildcard_v, LiteralValue::Number(100.0));
    }

    #[test]
    fn xlookup_unicode_reverse_search_uses_prepared_matcher() {
        let wb = TestWorkbook::new().with_function(Arc::new(XLookupFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("ИВАН".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Петр".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Иванов".into()))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Text("ИВАН".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(100))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(200))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(300))
            .with_cell_a1("Sheet1", "B4", LiteralValue::Int(400));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A4", 1, 1, 4, 1);
        let return_range = range("B1:B4", 1, 2, 4, 2);
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        let nf = lit(LiteralValue::Text("NF".into()));
        let reverse = lit(LiteralValue::Int(-1));
        let exact_mode = lit(LiteralValue::Int(0));

        let exact = lit(LiteralValue::Text("иван".into()));
        let exact_args = vec![
            ArgumentHandle::new(&exact, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf, &ctx),
            ArgumentHandle::new(&exact_mode, &ctx),
            ArgumentHandle::new(&reverse, &ctx),
        ];
        let exact_v = f
            .dispatch(&exact_args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(exact_v, LiteralValue::Number(400.0));

        let wildcard = lit(LiteralValue::Text("ив?н*".into()));
        let wildcard_mode = lit(LiteralValue::Int(2));
        let wildcard_args = vec![
            ArgumentHandle::new(&wildcard, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf, &ctx),
            ArgumentHandle::new(&wildcard_mode, &ctx),
            ArgumentHandle::new(&reverse, &ctx),
        ];
        let wildcard_v = f
            .dispatch(&wildcard_args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(wildcard_v, LiteralValue::Number(400.0));
    }

    #[test]
    fn xlookup_reverse_search_mode_picks_last() {
        let wb = TestWorkbook::new().with_function(Arc::new(XLookupFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Text("First".into()))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Text("Mid".into()))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Text("Last".into()));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let return_range = range("B1:B3", 1, 2, 3, 2);
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        let needle_one = lit(LiteralValue::Int(1));
        let search_rev = lit(LiteralValue::Int(-1));
        let nf_binding2 = lit(LiteralValue::Text("NF".into()));
        let match_mode_zero = lit(LiteralValue::Int(0));
        let args_rev = vec![
            ArgumentHandle::new(&needle_one, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
            ArgumentHandle::new(&nf_binding2, &ctx),
            /* match_mode default */ ArgumentHandle::new(&match_mode_zero, &ctx),
            ArgumentHandle::new(&search_rev, &ctx),
        ];
        let v_rev = f
            .dispatch(&args_rev, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v_rev, LiteralValue::Text("Last".into()));
    }

    #[test]
    fn xlookup_horizontal_returns_column_vector_for_matrix_return() {
        let wb = TestWorkbook::new().with_function(Arc::new(XLookupFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "C2", LiteralValue::Int(3))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(4))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(5))
            .with_cell_a1("Sheet1", "C3", LiteralValue::Int(6));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:C1", 1, 1, 1, 3);
        let return_range = range("A2:C3", 2, 1, 3, 3);
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        let needle = lit(LiteralValue::Int(20));
        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(
                    a,
                    vec![
                        vec![LiteralValue::Number(2.0)],
                        vec![LiteralValue::Number(5.0)]
                    ]
                );
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn xlookup_vertical_returns_row_vector_for_matrix_return() {
        let wb = TestWorkbook::new().with_function(Arc::new(XLookupFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(101))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Int(102))
            .with_cell_a1("Sheet1", "D1", LiteralValue::Int(103))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(201))
            .with_cell_a1("Sheet1", "C2", LiteralValue::Int(202))
            .with_cell_a1("Sheet1", "D2", LiteralValue::Int(203))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(301))
            .with_cell_a1("Sheet1", "C3", LiteralValue::Int(302))
            .with_cell_a1("Sheet1", "D3", LiteralValue::Int(303));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let return_range = range("B1:D3", 1, 2, 3, 4);
        let f = ctx.context.get_function("", "XLOOKUP").unwrap();
        let needle = lit(LiteralValue::Int(20));
        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&return_range, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(
                    a,
                    vec![vec![
                        LiteralValue::Number(201.0),
                        LiteralValue::Number(202.0),
                        LiteralValue::Number(203.0)
                    ]]
                );
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn filter_basic_and_if_empty() {
        let wb = TestWorkbook::new().with_function(Arc::new(FilterFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Boolean(true))
            .with_cell_a1("Sheet1", "C2", LiteralValue::Boolean(false));
        let ctx = wb.interpreter();
        let array_range = range("A1:B2", 1, 1, 2, 2);
        let include_range = range("C1:C2", 1, 3, 2, 3);
        let f = ctx.context.get_function("", "FILTER").unwrap();
        let args = vec![
            ArgumentHandle::new(&array_range, &ctx),
            ArgumentHandle::new(&include_range, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 1);
                assert_eq!(
                    a[0],
                    vec![LiteralValue::Number(1.0), LiteralValue::Number(10.0)]
                );
            }
            other => panic!("expected array got {other:?}"),
        }
        let wb2 = wb
            .with_cell_a1("Sheet1", "C1", LiteralValue::Boolean(false))
            .with_cell_a1("Sheet1", "C2", LiteralValue::Boolean(false));
        let ctx2 = wb2.interpreter();
        let f2 = ctx2.context.get_function("", "FILTER").unwrap();
        let empty_text = lit(LiteralValue::Text("EMPTY".into()));
        let args_empty = vec![
            ArgumentHandle::new(&array_range, &ctx2),
            ArgumentHandle::new(&include_range, &ctx2),
            ArgumentHandle::new(&empty_text, &ctx2),
        ];
        let v_empty = f2
            .dispatch(&args_empty, &ctx2.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v_empty, LiteralValue::Text("EMPTY".into()));
    }

    /// `include` is usually a computed boolean array (`B2:B5="Jakarta"`) rather
    /// than a bare reference. The existing coverage only ever passed a
    /// reference, so a `by_ref` schema on that argument went unnoticed while
    /// rejecting every idiomatic call with #REF!.
    #[test]
    fn filter_accepts_computed_include() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(FilterFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "FILTER").unwrap();

        let array_range = range("A1:A3", 1, 1, 3, 1);
        // {TRUE;FALSE;TRUE} as an inline array rather than a reference
        let include_array = ASTNode::new(
            ASTNodeType::Array(vec![
                vec![lit(LiteralValue::Boolean(true))],
                vec![lit(LiteralValue::Boolean(false))],
                vec![lit(LiteralValue::Boolean(true))],
            ]),
            None,
        );

        let v = f
            .dispatch(
                &[
                    ArgumentHandle::new(&array_range, &ctx),
                    ArgumentHandle::new(&include_array, &ctx),
                ],
                &ctx.function_context(None),
            )
            .unwrap()
            .into_literal();

        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 2, "expected the two included rows, got {a:?}");
                assert_eq!(a[0], vec![LiteralValue::Number(10.0)]);
                assert_eq!(a[1], vec![LiteralValue::Number(30.0)]);
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn unique_keeps_empty_text_distinct_from_ignorable_text_numbers_and_blanks() {
        crate::builtins::load_builtins();
        let t = |s: &str| LiteralValue::Text(s.into());
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Empty)
            .with_cell_a1("Sheet1", "A2", t(""))
            .with_cell_a1("Sheet1", "A3", t("\u{ad}"))
            .with_cell_a1("Sheet1", "A4", t("\u{200b}"))
            .with_cell_a1("Sheet1", "A5", LiteralValue::Int(0))
            .with_cell_a1("Sheet1", "A6", LiteralValue::Number(0.0));
        let ctx = wb.interpreter();
        let eval = |formula: &str| {
            ctx.evaluate_ast(&formualizer_parse::parser::parse(formula).unwrap())
                .unwrap()
                .into_literal()
        };
        for formula in [
            "=UNIQUE(A1:A6)",
            "=TRANSPOSE(UNIQUE(TRANSPOSE(A1:A6),TRUE))",
        ] {
            let LiteralValue::Array(rows) = eval(formula) else {
                panic!("expected a four-row array: {formula}");
            };
            assert_eq!(rows.len(), 4, "{formula}: {rows:?}");
            assert_eq!(
                rows[..3],
                [vec![LiteralValue::Empty], vec![t("")], vec![t("\u{ad}")]],
                "{formula}"
            );
            assert_eq!(rows[3].len(), 1);
            assert!(
                matches!(rows[3][0], LiteralValue::Number(n) if n == 0.0)
                    || matches!(rows[3][0], LiteralValue::Int(0)),
                "{formula}: {:?}",
                rows[3]
            );
        }
        // The two ignorable strings share a key, as do Int and Number zero.
        assert_eq!(
            eval("=UNIQUE(A1:A6,FALSE,TRUE)"),
            LiteralValue::Array(vec![vec![LiteralValue::Empty], vec![t("")]])
        );
    }

    #[test]
    fn unique_folds_unicode_case_equivalents() {
        crate::builtins::load_builtins();
        let t = |s: &str| LiteralValue::Text(s.into());
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", t("Σ"))
            .with_cell_a1("Sheet1", "A2", t("σ"))
            .with_cell_a1("Sheet1", "A3", t("ς"))
            .with_cell_a1("Sheet1", "A4", t("ΟΔΟΣ"))
            .with_cell_a1("Sheet1", "A5", t("οδος"))
            .with_cell_a1("Sheet1", "A6", t("οδοσ"));
        let ctx = wb.interpreter();
        let eval = |formula: &str| {
            ctx.evaluate_ast(&formualizer_parse::parser::parse(formula).unwrap())
                .unwrap()
                .into_literal()
        };
        // Capital, medial and final sigma are one letter; the first spelling
        // of each word is kept.
        assert_eq!(
            eval("=UNIQUE(A1:A6)"),
            LiteralValue::Array(vec![vec![t("Σ")], vec![t("ΟΔΟΣ")]])
        );
        match eval("=UNIQUE(A1:A6,FALSE,TRUE)") {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Calc),
            other => panic!("expected #CALC!, got {other:?}"),
        }
    }

    #[test]
    fn unique_folds_text_case_and_keeps_the_first_spelling() {
        crate::builtins::load_builtins();
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("x".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("y".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Y".into()))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Text("X".into()))
            .with_cell_a1("Sheet1", "A5", LiteralValue::Text("z".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Number(2.0))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Number(2.0))
            .with_cell_a1("Sheet1", "B4", LiteralValue::Number(1.0))
            .with_cell_a1("Sheet1", "B5", LiteralValue::Number(3.0));
        let ctx = wb.interpreter();
        let eval = |formula: &str| {
            ctx.evaluate_ast(&formualizer_parse::parser::parse(formula).unwrap())
                .unwrap()
                .into_literal()
        };
        let t = |s: &str| LiteralValue::Text(s.into());
        // Excel: "x"/"X" and "y"/"Y" are duplicates; the first spelling wins.
        assert_eq!(
            eval("=UNIQUE(A1:A5)"),
            LiteralValue::Array(vec![vec![t("x")], vec![t("y")], vec![t("z")]])
        );
        assert_eq!(eval("=UNIQUE(A1:A5,FALSE,TRUE)"), t("z"));
        // Nothing occurs exactly once: #CALC!, by row and by column.
        for formula in [
            "=UNIQUE(A1:A4,FALSE,TRUE)",
            "=UNIQUE(TRANSPOSE(A1:A4),TRUE,TRUE)",
        ] {
            match eval(formula) {
                LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Calc, "{formula}"),
                other => panic!("{formula}: expected #CALC!, got {other:?}"),
            }
        }
        // Rows compare field by field under the same identity; Int 1 and
        // Number 1 are the same value.
        match eval("=UNIQUE(A1:B5)") {
            LiteralValue::Array(rows) => assert_eq!(rows.len(), 3, "{rows:?}"),
            other => panic!("expected array got {other:?}"),
        }
        // By column: the columns {"x";"y"} and {"X";"Y"} are duplicates.
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("x".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("y".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Text("X".into()))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Text("Y".into()));
        let ctx = wb.interpreter();
        let v = ctx
            .evaluate_ast(&formualizer_parse::parser::parse("=UNIQUE(A1:B2,TRUE)").unwrap())
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Array(vec![vec![t("x")], vec![t("y")]]));
    }

    #[test]
    fn unique_basic_and_exactly_once() {
        let wb = TestWorkbook::new().with_function(Arc::new(UniqueFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Int(3));
        let ctx = wb.interpreter();
        let range = range("A1:A4", 1, 1, 4, 1);
        let f = ctx.context.get_function("", "UNIQUE").unwrap();
        let args = vec![ArgumentHandle::new(&range, &ctx)];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 3);
                assert_eq!(a[0][0], LiteralValue::Number(1.0));
            }
            _ => panic!("expected array"),
        }
    }

    #[test]
    fn generated_array_guard_boundaries() {
        // Exactly at the total-cells cap: allowed (4096 * 4096 == 2^24).
        assert!(
            generated_array_too_large(
                4096,
                4096,
                crate::builtins::utils::GENERATED_ARRAY_MAX_CELLS
            )
            .is_none()
        );
        // One past the cap: #NUM!.
        assert!(
            generated_array_too_large(
                4096,
                4097,
                crate::builtins::utils::GENERATED_ARRAY_MAX_CELLS
            )
            .is_some()
        );
        // Per-dimension Excel sheet limits.
        assert!(
            generated_array_too_large(
                1_048_576,
                1,
                crate::builtins::utils::GENERATED_ARRAY_MAX_CELLS
            )
            .is_none()
        );
        assert!(
            generated_array_too_large(
                1_048_577,
                1,
                crate::builtins::utils::GENERATED_ARRAY_MAX_CELLS
            )
            .is_some()
        );
        assert!(
            generated_array_too_large(1, 16_384, crate::builtins::utils::GENERATED_ARRAY_MAX_CELLS)
                .is_none()
        );
        assert!(
            generated_array_too_large(1, 16_385, crate::builtins::utils::GENERATED_ARRAY_MAX_CELLS)
                .is_some()
        );
        // checked_mul overflow path fails closed.
        assert!(
            generated_array_too_large(
                i64::MAX,
                i64::MAX,
                crate::builtins::utils::GENERATED_ARRAY_MAX_CELLS
            )
            .is_some()
        );
    }

    #[test]
    fn sequence_oversized_returns_num_error_quickly() {
        let wb = TestWorkbook::new().with_function(Arc::new(SequenceFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "SEQUENCE").unwrap();
        // =SEQUENCE(1e6, 1e6): 10^12 cells must fail fast, not allocate.
        let rows = lit(LiteralValue::Number(1e6));
        let cols = lit(LiteralValue::Number(1e6));
        let args = vec![
            ArgumentHandle::new(&rows, &ctx),
            ArgumentHandle::new(&cols, &ctx),
        ];
        let started = std::time::Instant::now();
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        let elapsed = started.elapsed();
        match v {
            LiteralValue::Error(e) => {
                assert_eq!(e.kind, formualizer_common::ExcelErrorKind::Num)
            }
            other => panic!("expected #NUM! got {other:?}"),
        }
        assert!(
            elapsed.as_millis() < 250,
            "oversized SEQUENCE must short-circuit, took {elapsed:?}"
        );

        // Total-cells cap: full-sheet request (1,048,576 x 16,384) is #NUM!.
        let rows = lit(LiteralValue::Int(1_048_576));
        let cols = lit(LiteralValue::Int(16_384));
        let args = vec![
            ArgumentHandle::new(&rows, &ctx),
            ArgumentHandle::new(&cols, &ctx),
        ];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Error(e) => {
                assert_eq!(e.kind, formualizer_common::ExcelErrorKind::Num)
            }
            other => panic!("expected #NUM! got {other:?}"),
        }
    }

    #[test]
    fn sequence_large_but_legal_succeeds() {
        // A full Excel column (1,048,576 x 1) stays under the cap and works.
        let wb = TestWorkbook::new().with_function(Arc::new(SequenceFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "SEQUENCE").unwrap();
        let rows = lit(LiteralValue::Int(1_048_576));
        let args = vec![ArgumentHandle::new(&rows, &ctx)];
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 1_048_576);
                assert_eq!(a[0][0], LiteralValue::Number(1.0));
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn sequence_negative_and_zero_dims_keep_value_error() {
        let wb = TestWorkbook::new().with_function(Arc::new(SequenceFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "SEQUENCE").unwrap();
        for (r, c) in [(0i64, 5i64), (-3, 5), (5, 0), (5, -1)] {
            let rows = lit(LiteralValue::Int(r));
            let cols = lit(LiteralValue::Int(c));
            let args = vec![
                ArgumentHandle::new(&rows, &ctx),
                ArgumentHandle::new(&cols, &ctx),
            ];
            match f
                .dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal()
            {
                LiteralValue::Error(e) => {
                    assert_eq!(
                        e.kind,
                        formualizer_common::ExcelErrorKind::Value,
                        "SEQUENCE({r},{c})"
                    )
                }
                other => panic!("expected #VALUE! for SEQUENCE({r},{c}), got {other:?}"),
            }
        }
    }

    #[test]
    fn randarray_oversized_returns_num_error_quickly() {
        let wb = TestWorkbook::new().with_function(Arc::new(RandArrayFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "RANDARRAY").unwrap();
        let rows = lit(LiteralValue::Number(1e6));
        let cols = lit(LiteralValue::Number(1e6));
        let args = vec![
            ArgumentHandle::new(&rows, &ctx),
            ArgumentHandle::new(&cols, &ctx),
        ];
        let started = std::time::Instant::now();
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        let elapsed = started.elapsed();
        match v {
            LiteralValue::Error(e) => {
                assert_eq!(e.kind, formualizer_common::ExcelErrorKind::Num)
            }
            other => panic!("expected #NUM! got {other:?}"),
        }
        assert!(
            elapsed.as_millis() < 250,
            "oversized RANDARRAY must short-circuit, took {elapsed:?}"
        );
    }

    #[test]
    fn sequence_basic_rows_cols_step() {
        let wb = TestWorkbook::new().with_function(Arc::new(SequenceFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "SEQUENCE").unwrap();
        let rows = lit(LiteralValue::Int(2));
        let cols = lit(LiteralValue::Int(3));
        let start = lit(LiteralValue::Int(5));
        let step = lit(LiteralValue::Int(2));
        let args = vec![
            ArgumentHandle::new(&rows, &ctx),
            ArgumentHandle::new(&cols, &ctx),
            ArgumentHandle::new(&start, &ctx),
            ArgumentHandle::new(&step, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 2);
                assert_eq!(a[0][0], LiteralValue::Number(5.0));
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    fn eval_sequence_formula(formula: &str, wb: TestWorkbook) -> LiteralValue {
        let wb = wb.with_function(Arc::new(SequenceFn));
        let ctx = wb.interpreter();
        match ctx.evaluate_ast(&formualizer_parse::parser::parse(formula).unwrap()) {
            Ok(value) => value.into_literal(),
            Err(error) => LiteralValue::Error(error),
        }
    }

    #[test]
    fn sequence_omitted_optional_arguments_use_documented_defaults() {
        // https://support.microsoft.com/en-us/office/sequence-function-57467a98-57e0-4817-9f14-2eb78519ca90
        // documents columns, start and step as optional with a default of 1.
        let cases = [
            ("=SEQUENCE(3,,2)", vec![vec![2.0], vec![3.0], vec![4.0]]),
            ("=SEQUENCE(3,1,,2)", vec![vec![1.0], vec![3.0], vec![5.0]]),
            ("=SEQUENCE(3,1,2,)", vec![vec![2.0], vec![3.0], vec![4.0]]),
            ("=SEQUENCE(3,,,2)", vec![vec![1.0], vec![3.0], vec![5.0]]),
        ];

        for (formula, expected) in cases {
            let expected = expected
                .into_iter()
                .map(|row| row.into_iter().map(LiteralValue::Number).collect())
                .collect();
            assert_eq!(
                eval_sequence_formula(formula, TestWorkbook::new()),
                LiteralValue::Array(expected),
                "{formula}"
            );
        }
    }

    #[test]
    fn sequence_explicit_values_do_not_use_omission_defaults() {
        assert_eq!(
            eval_sequence_formula("=SEQUENCE(3,1,0,0)", TestWorkbook::new()),
            LiteralValue::Array(vec![
                vec![LiteralValue::Number(0.0)],
                vec![LiteralValue::Number(0.0)],
                vec![LiteralValue::Number(0.0)],
            ])
        );

        match eval_sequence_formula("=SEQUENCE(3,1,1,1/0)", TestWorkbook::new()) {
            LiteralValue::Error(error) => assert_eq!(error.kind, ExcelErrorKind::Div),
            other => panic!("expected #DIV/0!, got {other:?}"),
        }
    }

    #[test]
    fn transpose_basic() {
        let wb = TestWorkbook::new().with_function(Arc::new(TransposeFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(20));
        let ctx = wb.interpreter();
        let arr = range("A1:B2", 1, 1, 2, 2);
        let f = ctx.context.get_function("", "TRANSPOSE").unwrap();
        let args = vec![ArgumentHandle::new(&arr, &ctx)];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 2);
                assert_eq!(
                    a[0],
                    vec![LiteralValue::Number(1.0), LiteralValue::Number(2.0)]
                );
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn take_basic() {
        let wb = TestWorkbook::new().with_function(Arc::new(TakeFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(2));
        let ctx = wb.interpreter();
        let arr = range("A1:A2", 1, 1, 2, 1);
        let f = ctx.context.get_function("", "TAKE").unwrap();
        let one = lit(LiteralValue::Int(1));
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&one, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(1.0));
    }

    #[test]
    fn drop_basic() {
        let wb = TestWorkbook::new().with_function(Arc::new(DropFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(2));
        let ctx = wb.interpreter();
        let arr = range("A1:A2", 1, 1, 2, 1);
        let f = ctx.context.get_function("", "DROP").unwrap();
        let one = lit(LiteralValue::Int(1));
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&one, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(2.0));
    }

    #[test]
    fn xmatch_exact_match_default() {
        let wb = TestWorkbook::new().with_function(Arc::new(XMatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("apple".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("banana".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("cherry".into()));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "XMATCH").unwrap();
        let key = lit(LiteralValue::Text("banana".into()));
        let args = vec![
            ArgumentHandle::new(&key, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(2));
    }

    #[test]
    fn xmatch_exact_or_next_smaller() {
        let wb = TestWorkbook::new().with_function(Arc::new(XMatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "XMATCH").unwrap();
        let needle = lit(LiteralValue::Int(25));
        let match_mode = lit(LiteralValue::Int(-1)); // exact or next smaller
        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&match_mode, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(2)); // 20 is the largest <= 25
    }

    #[test]
    fn xmatch_exact_or_next_larger() {
        let wb = TestWorkbook::new().with_function(Arc::new(XMatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "XMATCH").unwrap();
        let needle = lit(LiteralValue::Int(25));
        let match_mode = lit(LiteralValue::Int(1)); // exact or next larger
        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&match_mode, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(3)); // 30 is the smallest >= 25
    }

    #[test]
    fn xmatch_wildcard() {
        let wb = TestWorkbook::new().with_function(Arc::new(XMatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("alpha".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("beta".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("gamma".into()));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "XMATCH").unwrap();
        let pattern = lit(LiteralValue::Text("*eta".into()));
        let match_mode = lit(LiteralValue::Int(2)); // wildcard
        let args = vec![
            ArgumentHandle::new(&pattern, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&match_mode, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(2)); // "beta" matches "*eta"
    }

    #[test]
    fn xmatch_unicode_wildcard_is_case_insensitive() {
        let wb = TestWorkbook::new().with_function(Arc::new(XMatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("ИВАН".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Петр".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Иванов".into()));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "XMATCH").unwrap();
        let pattern = lit(LiteralValue::Text("ив?н*".into()));
        let match_mode = lit(LiteralValue::Int(2));
        let args = vec![
            ArgumentHandle::new(&pattern, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&match_mode, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(1));
    }

    #[test]
    fn xmatch_reverse_search() {
        let wb = TestWorkbook::new().with_function(Arc::new(XMatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(1)); // duplicate
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "XMATCH").unwrap();
        let needle = lit(LiteralValue::Int(1));
        let match_mode = lit(LiteralValue::Int(0));
        let search_mode = lit(LiteralValue::Int(-1)); // last to first
        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
            ArgumentHandle::new(&match_mode, &ctx),
            ArgumentHandle::new(&search_mode, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(3)); // last occurrence of 1
    }

    #[test]
    fn xmatch_not_found() {
        let wb = TestWorkbook::new().with_function(Arc::new(XMatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(3));
        let ctx = wb.interpreter();
        let lookup_range = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "XMATCH").unwrap();
        let needle = lit(LiteralValue::Int(5));
        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&lookup_range, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Na),
            other => panic!("expected #N/A got {other:?}"),
        }
    }

    #[test]
    fn sort_basic_ascending() {
        let wb = TestWorkbook::new().with_function(Arc::new(SortFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(20));
        let ctx = wb.interpreter();
        let arr = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "SORT").unwrap();
        let args = vec![ArgumentHandle::new(&arr, &ctx)];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 3);
                assert_eq!(a[0][0], LiteralValue::Number(10.0));
                assert_eq!(a[1][0], LiteralValue::Number(20.0));
                assert_eq!(a[2][0], LiteralValue::Number(30.0));
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn sort_descending() {
        let wb = TestWorkbook::new().with_function(Arc::new(SortFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(20));
        let ctx = wb.interpreter();
        let arr = range("A1:A3", 1, 1, 3, 1);
        let f = ctx.context.get_function("", "SORT").unwrap();
        let sort_index = lit(LiteralValue::Int(1));
        let sort_order = lit(LiteralValue::Int(-1)); // descending
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&sort_index, &ctx),
            ArgumentHandle::new(&sort_order, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 3);
                assert_eq!(a[0][0], LiteralValue::Number(30.0));
                assert_eq!(a[1][0], LiteralValue::Number(20.0));
                assert_eq!(a[2][0], LiteralValue::Number(10.0));
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn sort_by_column() {
        let wb = TestWorkbook::new().with_function(Arc::new(SortFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("Charlie".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Alice".into()))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Bob".into()))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(20));
        let ctx = wb.interpreter();
        let arr = range("A1:B3", 1, 1, 3, 2);
        let f = ctx.context.get_function("", "SORT").unwrap();
        let sort_index = lit(LiteralValue::Int(2)); // sort by column B
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&sort_index, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 3);
                // Should be sorted by column B: Alice(10), Bob(20), Charlie(30)
                assert_eq!(a[0][0], LiteralValue::Text("Alice".into()));
                assert_eq!(a[1][0], LiteralValue::Text("Bob".into()));
                assert_eq!(a[2][0], LiteralValue::Text("Charlie".into()));
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn sortby_basic() {
        let wb = TestWorkbook::new().with_function(Arc::new(SortByFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("Charlie".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Alice".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Bob".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(3))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(2));
        let ctx = wb.interpreter();
        let arr = range("A1:A3", 1, 1, 3, 1);
        let by_arr = range("B1:B3", 1, 2, 3, 2);
        let f = ctx.context.get_function("", "SORTBY").unwrap();
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&by_arr, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 3);
                // Should be sorted by B values: Alice(1), Bob(2), Charlie(3)
                assert_eq!(a[0][0], LiteralValue::Text("Alice".into()));
                assert_eq!(a[1][0], LiteralValue::Text("Bob".into()));
                assert_eq!(a[2][0], LiteralValue::Text("Charlie".into()));
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn sortby_descending() {
        let wb = TestWorkbook::new().with_function(Arc::new(SortByFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("Charlie".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Alice".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Bob".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(3))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(2));
        let ctx = wb.interpreter();
        let arr = range("A1:A3", 1, 1, 3, 1);
        let by_arr = range("B1:B3", 1, 2, 3, 2);
        let sort_order = lit(LiteralValue::Int(-1)); // descending
        let f = ctx.context.get_function("", "SORTBY").unwrap();
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&by_arr, &ctx),
            ArgumentHandle::new(&sort_order, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 3);
                // Should be sorted by B values descending: Charlie(3), Bob(2), Alice(1)
                assert_eq!(a[0][0], LiteralValue::Text("Charlie".into()));
                assert_eq!(a[1][0], LiteralValue::Text("Bob".into()));
                assert_eq!(a[2][0], LiteralValue::Text("Alice".into()));
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn randarray_basic() {
        let wb = TestWorkbook::new().with_function(Arc::new(RandArrayFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "RANDARRAY").unwrap();

        // Test basic 2x3 array with defaults
        let rows = lit(LiteralValue::Int(2));
        let cols = lit(LiteralValue::Int(3));
        let args = vec![
            ArgumentHandle::new(&rows, &ctx),
            ArgumentHandle::new(&cols, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 2);
                assert_eq!(a[0].len(), 3);
                // Check all values are between 0 and 1
                for row in &a {
                    for cell in row {
                        match cell {
                            LiteralValue::Number(n) => {
                                assert!(*n >= 0.0 && *n < 1.0, "Value {n} not in [0, 1)");
                            }
                            other => panic!("expected Number got {other:?}"),
                        }
                    }
                }
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn randarray_whole_numbers() {
        let wb = TestWorkbook::new().with_function(Arc::new(RandArrayFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "RANDARRAY").unwrap();

        // Test 3x2 array with whole numbers between 1 and 10
        let rows = lit(LiteralValue::Int(3));
        let cols = lit(LiteralValue::Int(2));
        let min = lit(LiteralValue::Int(1));
        let max = lit(LiteralValue::Int(10));
        let whole = lit(LiteralValue::Boolean(true));
        let args = vec![
            ArgumentHandle::new(&rows, &ctx),
            ArgumentHandle::new(&cols, &ctx),
            ArgumentHandle::new(&min, &ctx),
            ArgumentHandle::new(&max, &ctx),
            ArgumentHandle::new(&whole, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 3);
                assert_eq!(a[0].len(), 2);
                // Check all values are integers between 1 and 10
                for row in &a {
                    for cell in row {
                        let n = match cell {
                            LiteralValue::Int(n) => *n as f64,
                            LiteralValue::Number(n) => *n,
                            other => panic!("expected Int or Number got {other:?}"),
                        };
                        assert!((1.0..=10.0).contains(&n), "Value {n} not in [1, 10]");
                        // Verify it's actually a whole number
                        assert!(n.fract() == 0.0, "Value {n} is not a whole number");
                    }
                }
            }
            other => panic!("expected array got {other:?}"),
        }
    }
}
