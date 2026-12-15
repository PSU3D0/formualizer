//! Classic lookup & reference essentials: MATCH, VLOOKUP, HLOOKUP (Sprint 4 subset)
//!
//! Implementation notes:
//! - MATCH supports match_type: 0 exact, 1 approximate (largest <= lookup), -1 approximate (smallest >= lookup)
//! - Approximate modes assume data sorted ascending (1) or descending (-1).
//! - Unsorted-data behavior: both MATCH and VLOOKUP/HLOOKUP approximate modes
//!   validate ascending/descending order and return #N/A when the data is not
//!   sorted. This matches LibreOffice behavior and prevents silently wrong
//!   results. Excel documents approximate results on unsorted data as "may not
//!   be correct" rather than erroring; we choose safety. See issue #283.
//! - Binary search used for approximate modes for efficiency; linear scan for exact or when data has fewer than 8 searchable elements to avoid overhead.
//! - VLOOKUP/HLOOKUP wrap MATCH logic; VLOOKUP: vertical first column; HLOOKUP: horizontal first row.
//! - Error handling: lookup-value errors propagate; error cells in approximate lookup vectors are skipped.
//! - Text ordering & coercion: approximate text searches compare text cells only using Formualizer's
//!   invariant approximation of Excel's text order (validated on Windows / en-GB); numeric-looking text
//!   needles are not coerced to numbers. Approximate numeric/boolean searches keep lenient coercion, and
//!   exact text matches compare case-insensitively with optional wildcards.

use super::lookup_utils::{SearchedVector, cmp_for_lookup, find_exact_index};
use crate::args::{
    ArgSchema, CoercionPolicy, ShapeKind, ValidationOptions, validate_and_prepare_inline,
};
use crate::engine::{DateSystem, lookup_index_cache::LookupAxis};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::ArgKind;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;
use formualizer_parse::parser::ReferenceType;

/// Approximate search over a lookup vector, returning a position in the
/// *original* vector.
///
/// Entries the search must ignore — blanks, and entries outside the needle's
/// value class — are projected out first, so they neither occupy a matchable
/// position nor disturb the binary search's ordering assumption. Error cells
/// in the lookup vector are skipped by the same projection.
///
/// Like the reference-backed MATCH path, this validates that the projected
/// vector is ordered for the requested mode (ascending for `mode == 1`,
/// descending for `mode == -1`) and returns `None` (surfaces as `#N/A`) when it
/// is not. This keeps the array-literal MATCH branch consistent with the
/// reference branch and with VLOOKUP/HLOOKUP, all of which refuse unsorted
/// approximate data rather than returning a silently wrong row. (#283)
pub(crate) fn binary_search_match(
    slice: &[LiteralValue],
    needle: &LiteralValue,
    mode: i32,
    date_system: DateSystem,
) -> Result<Option<usize>, ExcelError> {
    if mode == 0 || slice.is_empty() {
        return Ok(None);
    }
    let searched = SearchedVector::new(slice, needle, date_system)?;

    let is_sorted = match mode {
        1 => searched.is_sorted_ascending(),
        -1 => searched.is_sorted_descending(),
        _ => return Ok(None),
    };
    if !is_sorted {
        return Ok(None);
    }

    Ok(binary_search_searched(&searched, needle, mode, date_system)
        .map(|i| searched.original_position(i)))
}

/// Same search, but over an already-projected vector and returning an index
/// into that projection.
fn binary_search_searched(
    searched: &SearchedVector<'_>,
    needle: &LiteralValue,
    mode: i32,
    date_system: DateSystem,
) -> Option<usize> {
    if mode == 0 || searched.is_empty() {
        return None;
    }
    if let LiteralValue::Text(needle_text) = needle {
        let cmp = crate::text_collation::CompareTo::new(needle_text);
        let cmp_at = |idx: usize| match searched.get(idx) {
            LiteralValue::Text(cell_text) => cmp.compare(cell_text),
            _ => unreachable!("SearchedVector for a text needle contains only text entries"),
        };
        return if mode == 1 {
            let mut lo = 0usize;
            let mut hi = searched.len();
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if cmp_at(mid) == std::cmp::Ordering::Greater {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            if lo == 0 { None } else { Some(lo - 1) }
        } else if mode == -1 {
            let mut lo = 0usize;
            let mut hi = searched.len();
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if cmp_at(mid) == std::cmp::Ordering::Greater {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if lo < searched.len() && cmp_at(lo) == std::cmp::Ordering::Equal {
                Some(lo)
            } else if lo > 0 {
                Some(lo - 1)
            } else {
                None
            }
        } else {
            None
        };
    }
    if mode == 1 {
        // largest <= needle
        let mut lo = 0usize;
        let mut hi = searched.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match cmp_for_lookup(searched.get(mid), needle, date_system) {
                Some(c) => {
                    if c > 0 {
                        hi = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
                None => unreachable!(
                    "SearchedVector contains only entries comparable with the lookup value"
                ),
            }
        }
        if lo == 0 { None } else { Some(lo - 1) }
    } else if mode == -1 {
        // smallest >= needle on descending input: first exact match if present,
        // otherwise last entry strictly > needle.
        let mut lo = 0usize;
        let mut hi = searched.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match cmp_for_lookup(searched.get(mid), needle, date_system) {
                Some(c) => {
                    if c > 0 {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                None => unreachable!(
                    "SearchedVector contains only entries comparable with the lookup value"
                ),
            }
        }
        if lo < searched.len() && cmp_for_lookup(searched.get(lo), needle, date_system) == Some(0) {
            Some(lo)
        } else if lo > 0 {
            Some(lo - 1)
        } else {
            None
        }
    } else {
        None
    }
}

/// Normalized bounds of a worksheet cell or finite range reference eligible
/// for narrowed `VLOOKUP`/`HLOOKUP` runtime reads (search vector + matched
/// cell only). Open ranges, defined names, tables, 3D/external references and
/// out-of-grid coordinates return `None` and stay on the legacy full-view path.
#[derive(Clone, Debug)]
struct BoundedTable {
    sheet: Option<String>,
    top: u32,
    left: u32,
    rows: u32,
    cols: u32,
}

impl BoundedTable {
    fn from_reference(reference: &ReferenceType) -> Option<Self> {
        const MAX_ROW1: u32 = formualizer_common::PackedSheetCell::MAX_ROW0 + 1;
        const MAX_COL1: u32 = formualizer_common::PackedSheetCell::MAX_COL0 + 1;
        match reference {
            ReferenceType::Cell {
                sheet, row, col, ..
            } => {
                if !(1..=MAX_ROW1).contains(row) || !(1..=MAX_COL1).contains(col) {
                    return None;
                }
                Some(Self {
                    sheet: sheet.clone(),
                    top: *row,
                    left: *col,
                    rows: 1,
                    cols: 1,
                })
            }
            ReferenceType::Range {
                sheet,
                start_row: Some(sr),
                start_col: Some(sc),
                end_row: Some(er),
                end_col: Some(ec),
                ..
            } => {
                let top = (*sr).min(*er);
                let bottom = (*sr).max(*er);
                let left = (*sc).min(*ec);
                let right = (*sc).max(*ec);
                if top == 0 || bottom > MAX_ROW1 || left == 0 || right > MAX_COL1 {
                    return None;
                }
                let rows = bottom.checked_sub(top)?.checked_add(1)?;
                let cols = right.checked_sub(left)?.checked_add(1)?;
                Some(Self {
                    sheet: sheet.clone(),
                    top,
                    left,
                    rows,
                    cols,
                })
            }
            _ => None,
        }
    }

    /// The vector a lookup searches: the first row for `HLOOKUP`, the first
    /// column for `VLOOKUP`.
    fn search_vector(&self, horizontal: bool) -> ReferenceType {
        let (rows, cols) = if horizontal {
            (1, self.cols)
        } else {
            (self.rows, 1)
        };
        self.sub_range(rows, cols)
    }

    /// The whole table.
    fn rectangle(&self) -> ReferenceType {
        self.sub_range(self.rows, self.cols)
    }

    fn sub_range(&self, rows: u32, cols: u32) -> ReferenceType {
        ReferenceType::range(
            self.sheet.clone(),
            Some(self.top),
            Some(self.left),
            Some(self.top + rows - 1),
            Some(self.left + cols - 1),
        )
    }

    fn cell(&self, row_offset: usize, col_offset: usize) -> Option<ReferenceType> {
        let row = self.top.checked_add(u32::try_from(row_offset).ok()?)?;
        let col = self.left.checked_add(u32::try_from(col_offset).ok()?)?;
        // Resolve as a 1x1 range rather than a bare Cell reference so resolvers
        // whose `resolve_cell_reference` distinguishes unset cells (like
        // `TestWorkbook`) still return `Empty` for blank cells inside a range,
        // while `Engine` maps both to the same 1x1 `RangeView` and single-cell
        // read record.
        Some(ReferenceType::range(
            self.sheet.clone(),
            Some(row),
            Some(col),
            Some(row),
            Some(col),
        ))
    }

    fn work_cost(&self) -> u64 {
        (self.rows as u64).saturating_mul(self.cols as u64).max(1)
    }
}

/// Per-call classification of `table_array` for `VLOOKUP`/`HLOOKUP`, resolved
/// once without opening a full-table view for eligible bounded references.
/// Genuine evaluation failures stay distinct from both successful error-valued
/// tables and failed reference attempts that defer to `args[1].value()` on the
/// legacy fallback path.
enum ClassifiedTable<'b> {
    Bounded(BoundedTable),
    FullReference(ReferenceType),
    Value(CalcValue<'b>),
    DeferredValueFallback,
    Error(ExcelError),
}

/// Lazy per-call caches reused across lifted lookup needles so the search axis,
/// legacy full view, or array table is resolved at most once per call.
#[derive(Default)]
struct TableLookupState<'b> {
    search_view: Option<Result<crate::engine::range_view::RangeView<'b>, ExcelError>>,
    full_view: Option<Result<crate::engine::range_view::RangeView<'b>, ExcelError>>,
    array_table: Option<Result<Vec<Vec<LiteralValue>>, ExcelError>>,
}

fn resolve_search_view<'s, 'b>(
    table_arg: &ArgumentHandle<'_, 'b>,
    search_ref: impl FnOnce() -> ReferenceType,
    ctx: &dyn FunctionContext<'b>,
    state: &'s mut TableLookupState<'b>,
) -> &'s Result<crate::engine::range_view::RangeView<'b>, ExcelError> {
    state.search_view.get_or_insert_with(|| {
        let reference = search_ref();
        ctx.resolve_range_view(&reference, ctx.current_sheet())
            .map(|rv| table_arg.with_context_cancel_token(rv))
    })
}

fn classify_table<'b>(arg: &ArgumentHandle<'_, 'b>) -> Result<ClassifiedTable<'b>, ExcelError> {
    use crate::function::FunctionResolution;
    match arg.resolve_reference_or_value() {
        Ok(FunctionResolution::Reference(reference)) => {
            if let Some(bounded) = BoundedTable::from_reference(&reference) {
                Ok(ClassifiedTable::Bounded(bounded))
            } else {
                Ok(ClassifiedTable::FullReference(reference))
            }
        }
        Ok(FunctionResolution::ReferenceError(error)) => {
            if error.kind == ExcelErrorKind::Cancelled {
                Err(error)
            } else {
                Ok(ClassifiedTable::DeferredValueFallback)
            }
        }
        Err(error) => {
            if error.kind == ExcelErrorKind::Cancelled {
                Err(error)
            } else {
                Ok(ClassifiedTable::Error(error))
            }
        }
        Ok(FunctionResolution::Value(value)) => Ok(ClassifiedTable::Value(value)),
    }
}

fn resolve_array_table<'s, 'b>(
    table_arg: &ArgumentHandle<'_, 'b>,
    table: &ClassifiedTable<'b>,
    state: &'s mut TableLookupState<'b>,
) -> &'s Result<Vec<Vec<LiteralValue>>, ExcelError> {
    state.array_table.get_or_insert_with(|| {
        let value = match table {
            ClassifiedTable::Value(value) => value.clone(),
            ClassifiedTable::DeferredValueFallback => table_arg.value()?,
            ClassifiedTable::Error(error) => return Err(error.clone()),
            ClassifiedTable::Bounded(_) | ClassifiedTable::FullReference(_) => {
                unreachable!("reference tables handled separately")
            }
        };
        Ok(match value.into_literal() {
            LiteralValue::Array(rows) => rows,
            other => vec![vec![other]],
        })
    })
}

fn resolve_full_table_view<'s, 'b>(
    table_arg: &ArgumentHandle<'_, 'b>,
    table_ref: &ReferenceType,
    ctx: &dyn FunctionContext<'b>,
    state: &'s mut TableLookupState<'b>,
) -> &'s Result<crate::engine::range_view::RangeView<'b>, ExcelError> {
    state.full_view.get_or_insert_with(|| {
        ctx.resolve_range_view(table_ref, ctx.current_sheet())
            .map(|rv| table_arg.with_context_cancel_token(rv))
    })
}

/// The work one lookup into `table` is charged, as `lookup_cost` charges it
/// through `ArgumentHandle::range_view`: the cells of the table, or one unit
/// when it does not resolve to a view.
fn table_work_cost<'b>(
    table_arg: &ArgumentHandle<'_, 'b>,
    table: &ClassifiedTable<'b>,
    ctx: &dyn FunctionContext<'b>,
    state: &mut TableLookupState<'b>,
    horizontal: bool,
) -> u64 {
    match table {
        // Inspected rather than resolved, so estimating the cost reads no
        // cell: a missing sheet is an error, as `range_view` was. A context
        // that cannot inspect references resolves the search vector, which
        // resolves exactly when the whole table does and is the vector the
        // lookups search.
        ClassifiedTable::Bounded(bounded) => match ctx.inspect_reference(&bounded.rectangle()) {
            Ok(Some(_)) => bounded.work_cost(),
            Ok(None) => {
                match resolve_search_view(
                    table_arg,
                    || bounded.search_vector(horizontal),
                    ctx,
                    state,
                ) {
                    Ok(_) => bounded.work_cost(),
                    Err(_) => 1,
                }
            }
            Err(_) => 1,
        },
        ClassifiedTable::FullReference(table_ref) => {
            match resolve_full_table_view(table_arg, table_ref, ctx, state) {
                Ok(view) => {
                    let (rows, cols) = view.dims();
                    (rows as u64).saturating_mul(cols as u64).max(1)
                }
                Err(_) => 1,
            }
        }
        ClassifiedTable::Value(value) => match value {
            CalcValue::Range(view) => {
                let (rows, cols) = view.dims();
                (rows as u64).saturating_mul(cols as u64).max(1)
            }
            CalcValue::Scalar(LiteralValue::Array(rows))
            | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
                // The cells of the view `RangeView::try_from_owned_rows` would
                // build (ragged rows padded to the widest), or one unit when
                // that conversion refuses the array.
                let r = rows.len();
                let c = rows.iter().map(Vec::len).max().unwrap_or(0);
                if crate::engine::range_view::RangeView::owned_rows_exceed_backstop(r, c).is_some()
                {
                    1
                } else {
                    (r as u64).saturating_mul(c as u64).max(1)
                }
            }
            _ => 1,
        },
        ClassifiedTable::DeferredValueFallback | ClassifiedTable::Error(_) => 1,
    }
}

fn search_in_view<'b>(
    view: &crate::engine::range_view::RangeView<'b>,
    axis: LookupAxis,
    lookup_value: &LiteralValue,
    approximate: bool,
    ctx: &dyn FunctionContext<'b>,
) -> Result<Option<usize>, ExcelError> {
    if !approximate {
        let wildcard_mode =
            matches!(lookup_value, LiteralValue::Text(s) if s.contains(['*', '?', '~']));
        if !wildcard_mode && let Some(index) = ctx.get_lookup_index(view, axis) {
            return Ok(index.find_first_exact(lookup_value));
        }
        let (rows, cols) = view.dims();
        let axis_view = match axis {
            LookupAxis::ColumnInView(0) if cols == 1 => None,
            LookupAxis::RowInView(0) if rows == 1 => None,
            LookupAxis::ColumnInView(c) => Some(view.sub_view(0, c, rows, 1)),
            LookupAxis::RowInView(r) => Some(view.sub_view(r, 0, 1, cols)),
        };
        let target = axis_view.as_ref().unwrap_or(view);
        super::lookup_utils::find_exact_index_in_view(
            target,
            lookup_value,
            wildcard_mode,
            ctx.date_system(),
        )
    } else if let Some(index) = ctx.get_lookup_index(view, axis) {
        // Cached sorted projection on the lookup index: O(1) sortedness guard
        // and O(log N) binary search with zero per-call materialization.
        Ok(index.find_approximate(lookup_value, 1))
    } else {
        // Below-threshold / uncached approximate mode: single-pass streaming
        // over Arrow chunks without materializing a Vec.
        super::lookup_utils::approximate_search_in_view(
            view,
            axis,
            lookup_value,
            1,
            ctx.date_system(),
        )
    }
}

fn materialize_bounded_cell<'b>(
    ctx: &dyn FunctionContext<'b>,
    table: &BoundedTable,
    row_offset: usize,
    col_offset: usize,
) -> Result<CalcValue<'b>, ExcelError> {
    let cell_ref = table
        .cell(row_offset, col_offset)
        .ok_or_else(ExcelError::new_ref)?;
    let view = ctx.resolve_range_view(&cell_ref, ctx.current_sheet())?;
    // Empty stays Empty so enclosing formulas see a blank while bare formula
    // cells finalize to 0, matching `IndexFn::materialize_reference`.
    Ok(CalcValue::Scalar(
        view.as_1x1().unwrap_or(LiteralValue::Empty),
    ))
}

/// Shared reference-table lookup for `VLOOKUP` and `HLOOKUP`, handling both
/// narrowed bounded tables (search vector + matched cell) and legacy full
/// references so search and error order cannot drift between the two paths.
#[allow(clippy::too_many_arguments)]
fn lookup_reference_table<'b>(
    table_arg: &ArgumentHandle<'_, 'b>,
    table: &ClassifiedTable<'b>,
    state: &mut TableLookupState<'b>,
    ctx: &dyn FunctionContext<'b>,
    lookup_value: &LiteralValue,
    index: i64,
    approximate: bool,
    horizontal: bool,
) -> Result<CalcValue<'b>, ExcelError> {
    let (search_view, extent, bounded_table) = match table {
        ClassifiedTable::Bounded(bounded) => {
            let extent = if horizontal {
                let rows = bounded.rows as usize;
                if usize::try_from(index).ok().is_none_or(|r| r > rows) {
                    return Ok(CalcValue::Scalar(LiteralValue::Error(ExcelError::new(
                        ExcelErrorKind::Ref,
                    ))));
                }
                rows
            } else {
                bounded.cols as usize
            };
            let rv =
                resolve_search_view(table_arg, || bounded.search_vector(horizontal), ctx, state)
                    .as_ref()
                    .map_err(Clone::clone)?;
            (rv, extent, Some(bounded))
        }
        ClassifiedTable::FullReference(table_ref) => {
            let rv = resolve_full_table_view(table_arg, table_ref, ctx, state)
                .as_ref()
                .map_err(Clone::clone)?;
            let (rows, cols) = rv.dims();
            let extent = if horizontal {
                if usize::try_from(index).ok().is_none_or(|r| r > rows) {
                    return Ok(CalcValue::Scalar(LiteralValue::Error(ExcelError::new(
                        ExcelErrorKind::Ref,
                    ))));
                }
                rows
            } else {
                cols
            };
            (rv, extent, None)
        }
        ClassifiedTable::Value(_)
        | ClassifiedTable::DeferredValueFallback
        | ClassifiedTable::Error(_) => unreachable!("non-reference tables handled separately"),
    };

    let axis = if horizontal {
        LookupAxis::RowInView(0)
    } else {
        LookupAxis::ColumnInView(0)
    };
    let Some(match_idx) = search_in_view(search_view, axis, lookup_value, approximate, ctx)? else {
        return Ok(CalcValue::Scalar(LiteralValue::Error(ExcelError::new(
            ExcelErrorKind::Na,
        ))));
    };

    let target_idx = if horizontal {
        (index - 1) as usize
    } else {
        vlookup_result_column(index, extent)?
    };
    let (row_idx, col_idx) = if horizontal {
        (target_idx, match_idx)
    } else {
        (match_idx, target_idx)
    };
    if let Some(bounded) = bounded_table
        && target_idx > 0
    {
        materialize_bounded_cell(ctx, bounded, row_idx, col_idx)
    } else {
        // An empty matched cell stays Empty, as in Excel: an enclosing
        // function sees a blank (`ISBLANK` is TRUE, `&""` gives ""), and only
        // a formula cell holding the result shows 0 (result finalization).
        Ok(CalcValue::Scalar(search_view.get_cell(row_idx, col_idx)))
    }
}

/// Dispatch `VLOOKUP` or `HLOOKUP` while classifying `table_array` once
/// without opening a full-table view for bounded references, preserving each
/// function's arity, lookup-value error precedence, and ordered validation on
/// the remaining arguments (including excess-argument detection after earlier
/// arguments validate).
fn dispatch_table_lookup<'a, 'b>(
    function: &dyn Function,
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
    check_lookup_value_error_first: bool,
    eval_with_table: fn(
        &[ArgumentHandle<'a, 'b>],
        &dyn FunctionContext<'b>,
        &ClassifiedTable<'b>,
    ) -> Result<CalcValue<'b>, ExcelError>,
) -> Result<CalcValue<'b>, ExcelError> {
    let schema = function.arg_schema();
    let min_args = function.min_args();
    debug_assert!(schema.len() >= 4 && min_args >= 3);
    if args.len() < min_args {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "Too few arguments: expected at least {min_args}, got {}",
                args.len()
            )),
        )));
    }
    if check_lookup_value_error_first && (min_args..=schema.len()).contains(&args.len()) {
        let scalar = match args[0].value()? {
            CalcValue::Range(view) => view.as_1x1(),
            CalcValue::Scalar(value) | CalcValue::AnnotatedScalar(value, _) => Some(value),
            CalcValue::Callable(_) => None,
        };
        if let Some(error @ LiteralValue::Error(_)) = scalar {
            return Ok(CalcValue::Scalar(error));
        }
    } else {
        // Evaluate the lookup value before the table, as argument validation
        // did before table narrowing. Its outcome is memoized, and the lookup
        // reports it only after the remaining arguments validate.
        let _ = args[0].value();
    }

    // A cancelled table stops the lookup here, before the remaining arguments
    // are validated. This is intended: the dispatch before table narrowing
    // reported a validation error of a later argument first.
    let table = classify_table(&args[1])?;

    if let Err(error) = validate_and_prepare_inline(
        &args[2..],
        &schema[2..],
        ValidationOptions {
            warn_only: false,
            min_args: min_args - 2,
        },
    ) {
        return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
    }

    eval_with_table(args, ctx, &table).map(|value| function.apply_format_propagation(value))
}

/// Preserve lookup-value errors ahead of validation errors in the optional
/// match mode or return index.
fn dispatch_lookup<'a, 'b>(
    function: &dyn Function,
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Result<CalcValue<'b>, ExcelError> {
    let schema = function.arg_schema();
    let min_args = function.min_args();
    if (min_args..=schema.len()).contains(&args.len()) {
        let scalar = match args[0].value()? {
            CalcValue::Range(view) => view.as_1x1(),
            CalcValue::Scalar(value) | CalcValue::AnnotatedScalar(value, _) => Some(value),
            CalcValue::Callable(_) => None,
        };
        if let Some(error @ LiteralValue::Error(_)) = scalar {
            return Ok(CalcValue::Scalar(error));
        }
    }
    if let Err(error) = validate_and_prepare_inline(
        args,
        schema,
        ValidationOptions {
            warn_only: false,
            min_args,
        },
    ) {
        return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
    }
    function
        .eval(args, ctx)
        .map(|value| function.apply_format_propagation(value))
}

#[derive(Debug)]
pub struct MatchFn;
/// Returns the relative position of a lookup value in a one-dimensional array.
///
/// `MATCH` supports exact and approximate modes and returns a 1-based position.
///
/// # Remarks
/// - `match_type` defaults to `1` (approximate, ascending).
/// - `match_type=0` performs exact matching and supports `*`, `?`, and `~` wildcards for text.
/// - Exact matching never selects a blank candidate. A blank lookup value retains numeric-zero semantics and can select a real numeric zero, but not blank, text, or boolean candidates.
/// - `match_type=1` looks for the largest value less than or equal to the lookup value.
/// - `match_type=-1` looks for the smallest value greater than or equal to the lookup value.
/// - Approximate modes require sorted data. MATCH detects unsorted input and returns `#N/A`, matching the same guard applied by VLOOKUP and HLOOKUP.
/// - Approximate text searches compare text cells only using an invariant approximation of Excel's text order (validated on Windows / en-GB); numeric-looking text needles are not coerced to numbers.
/// - If no match is found, returns `#N/A`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Exact text match"
/// grid:
///   A1: "A"
///   A2: "B"
///   A3: "C"
/// formula: '=MATCH("B",A1:A3,0)'
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Approximate numeric match"
/// grid:
///   A1: 10
///   A2: 20
///   A3: 30
///   A4: 40
/// formula: '=MATCH(27,A1:A4,1)'
/// expected: 2
/// ```
///
/// ```yaml,docs
/// related:
///   - XMATCH
///   - XLOOKUP
///   - VLOOKUP
/// faq:
///   - q: "Why does MATCH with match_type 1 or -1 return #N/A on unsorted data?"
///     a: "Approximate modes assume ordered lookup data; this implementation treats detected unsorted inputs as no valid match and returns #N/A."
///   - q: "When are wildcards interpreted in MATCH?"
///     a: "Wildcard patterns (*, ?, ~ escapes) are only applied in exact mode (match_type=0) for text lookup values."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: MATCH
/// Type: MatchFn
/// Min args: 2
/// Max args: 3
/// Variadic: false
/// Signature: MATCH(arg1: any@scalar, arg2: any@range, arg3?: number@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}
/// Caps: PURE, LOOKUP
/// [formualizer-docgen:schema:end]
impl Function for MatchFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Lookup)
    }
    fn name(&self) -> &'static str {
        "MATCH"
    }
    fn min_args(&self) -> usize {
        2
    }
    func_caps!(PURE, LOOKUP);
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                // lookup_value (any scalar)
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
                // lookup_array (accepts both references and array literals)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Any],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // match_type (optional numeric, default 1)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Number(1.0)),
                },
            ]
        });
        &SCHEMA
    }
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        dispatch_lookup(self, args, ctx)
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 2 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Na),
            )));
        }
        // An array (or multi-cell range) of lookup values lifts the call, as
        // in Excel: one MATCH per element, giving an array of results.
        match args[0].value()?.into_literal() {
            LiteralValue::Array(needles) => {
                let cost = super::lookup_utils::lookup_cost(&args[1]);
                let mut array_values = None;
                super::lookup_utils::lift_lookup_values(ctx, needles, cost, |needle| {
                    MatchFn::lookup_one(args, ctx, needle, &mut array_values)
                })
            }
            lookup_value => MatchFn::lookup_one(args, ctx, lookup_value, &mut None),
        }
    }
}

/// The exact MATCH search, shared by lifted lookup values and plain scalar probes.
pub(crate) fn exact_position_in_view<'b>(
    view: &crate::engine::range_view::RangeView<'b>,
    needle: &LiteralValue,
    ctx: &dyn FunctionContext<'b>,
) -> Result<LiteralValue, ExcelError> {
    let wildcard = matches!(needle, LiteralValue::Text(s) if s.contains(['*', '?', '~']));
    let axis = match view.dims() {
        (_, 1) => Some(LookupAxis::ColumnInView(0)),
        (1, _) => Some(LookupAxis::RowInView(0)),
        _ => None,
    };
    let position = if !wildcard
        && let Some(index) = axis.and_then(|axis| ctx.get_lookup_index(view, axis))
    {
        index.find_first_exact(needle)
    } else {
        super::lookup_utils::find_exact_index_in_view(view, needle, wildcard, ctx.date_system())?
    };
    Ok(position.map_or_else(
        || LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)),
        |i| LiteralValue::Int((i + 1) as i64),
    ))
}

impl MatchFn {
    /// One `MATCH` of a single lookup value (the arity is already checked).
    fn lookup_one<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
        lookup_value: LiteralValue,
        array_values: &mut Option<Result<Vec<LiteralValue>, ExcelError>>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if let LiteralValue::Error(e) = lookup_value {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        let mut match_type = 1.0; // default
        if args.len() >= 3 {
            // Defensive: value() currently materializes omission as Number(0), so this is redundant.
            if args[2].is_omitted() {
                match_type = 0.0;
            } else {
                let mt_val = args[2].value()?.into_literal();
                if let LiteralValue::Error(e) = mt_val {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                }
                match mt_val {
                    LiteralValue::Number(n) => match_type = n,
                    LiteralValue::Int(i) => match_type = i as f64,
                    LiteralValue::Boolean(b) => match_type = if b { 1.0 } else { 0.0 },
                    LiteralValue::Text(s) => {
                        if let Ok(n) = s.parse::<f64>() {
                            match_type = n;
                        }
                    }
                    _ => {}
                }
            }
        }
        let mt = if match_type > 0.0 {
            1
        } else if match_type < 0.0 {
            -1
        } else {
            0
        };
        let lookup_array = &args[1];
        let lookup_view = match lookup_array.bare_reference() {
            // Validation already resolved ordinary worksheet references.
            // Reuse that view, including its range bounds and cancellation.
            Some(ReferenceType::Cell { .. } | ReferenceType::Range { .. }) => {
                Some(lookup_array.range_view())
            }
            reference => reference
                .or_else(|| lookup_array.as_reference_or_eval().ok())
                .map(|r| ctx.resolve_range_view(&r, ctx.current_sheet())),
        };
        if let Some(view) = lookup_view {
            match view {
                Ok(rv) => {
                    if mt == 0 {
                        return exact_position_in_view(&rv, &lookup_value, ctx)
                            .map(CalcValue::Scalar);
                    }

                    // Approximate modes: use the cached sorted projection on the
                    // lookup index when warmed (O(1) sortedness guard + O(log N)
                    // binary search), or stream directly over Arrow chunks without
                    // materializing a column Vec when below the cache threshold.
                    let axis = if rv.dims().1 == 1 {
                        Some(LookupAxis::ColumnInView(0))
                    } else if rv.dims().0 == 1 {
                        Some(LookupAxis::RowInView(0))
                    } else {
                        None
                    };
                    let idx = if let Some(axis) = axis {
                        if let Some(index) = ctx.get_lookup_index(&rv, axis) {
                            index.find_approximate(&lookup_value, mt)
                        } else {
                            super::lookup_utils::approximate_search_in_view(
                                &rv,
                                axis,
                                &lookup_value,
                                mt,
                                ctx.date_system(),
                            )?
                        }
                    } else {
                        let mut owned: Vec<LiteralValue> = Vec::new();
                        if let Err(e) = rv.for_each_cell(&mut |v| {
                            owned.push(v.clone());
                            Ok(())
                        }) {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                        }
                        binary_search_match(&owned, &lookup_value, mt, ctx.date_system())?
                    };
                    match idx {
                        Some(i) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
                            (i + 1) as i64,
                        ))),
                        None => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new(ExcelErrorKind::Na),
                        ))),
                    }
                }
                Err(e) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
            }
        } else {
            // The argument's value is already memoized. Reuse its flattened
            // array so each lifted lookup need not clone and reshape it again.
            let values = array_values
                .get_or_insert_with(|| {
                    Ok(match args[1].value()?.into_literal() {
                        LiteralValue::Array(mut rows) if rows.len() == 1 => rows.pop().unwrap(),
                        LiteralValue::Array(rows) => rows.into_iter().flatten().collect(),
                        value => vec![value],
                    })
                })
                .as_ref()
                .map_err(Clone::clone)?;
            let idx = if mt == 0 {
                let wildcard_mode = matches!(lookup_value, LiteralValue::Text(ref s) if s.contains('*') || s.contains('?') || s.contains('~'));
                find_exact_index(values, &lookup_value, wildcard_mode, ctx.date_system())
            } else {
                binary_search_match(values, &lookup_value, mt, ctx.date_system())?
            };
            match idx {
                Some(i) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(
                    (i + 1) as i64,
                ))),
                None => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Na),
                ))),
            }
        }
    }
}

fn range_lookup_is_approximate<'a, 'b>(
    args: &[ArgumentHandle<'a, 'b>],
    absent_default: bool,
) -> Result<bool, ExcelError> {
    if args.len() < 4 {
        return Ok(absent_default);
    }
    if args[3].is_omitted() {
        return Ok(false);
    }
    crate::coercion::to_logical(&args[3].value()?.into_literal())
}

#[derive(Debug)]
pub struct VLookupFn;
/// Looks up a value in the first column of a table and returns a value from another column.
///
/// `VLOOKUP` searches vertically and returns the matching row's value from `col_index_num`.
///
/// # Remarks
/// - `col_index_num` is 1-based. On a match, a column beyond the table width returns `#REF!`.
/// - `range_lookup` defaults to `TRUE`, matching Excel and LibreOffice.
/// - When `range_lookup=TRUE`, approximate match logic is used against the first column.
/// - In exact mode, a blank candidate never matches. A blank lookup value matches a real numeric zero, but not blank, text, or boolean candidates.
/// - Approximate matching assumes the first column is sorted ascending. Unsorted data is detected and returns `#N/A` rather than a silently wrong row, matching LibreOffice Calc (#283).
/// - Approximate text searches compare text cells only using an invariant approximation of Excel's text order (validated on Windows / en-GB); numeric-looking text needles are not coerced to numbers.
/// - Numeric `range_lookup` values use logical coercion: zero is exact and nonzero is approximate.
/// - If the lookup value is not found, returns `#N/A`.
/// - If `col_index_num` is invalid, returns `#REF!` (or `#VALUE!` if non-numeric).
/// - A matched empty target cell is materialized as numeric `0`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Exact match in a key/value table"
/// grid:
///   A1: "SKU-1"
///   B1: 12.5
///   A2: "SKU-2"
///   B2: 18
/// formula: '=VLOOKUP("SKU-2",A1:B2,2,FALSE)'
/// expected: 18
/// ```
///
/// ```yaml,sandbox
/// title: "Approximate tier lookup"
/// grid:
///   A1: 0
///   B1: "Bronze"
///   A2: 1000
///   B2: "Silver"
///   A3: 5000
///   B3: "Gold"
/// formula: '=VLOOKUP(3200,A1:B3,2,TRUE)'
/// expected: "Silver"
/// ```
///
/// ```yaml,docs
/// related:
///   - HLOOKUP
///   - XLOOKUP
///   - MATCH
/// faq:
///   - q: "What is the default behavior when range_lookup is omitted?"
///     a: "VLOOKUP defaults range_lookup to TRUE, so it performs approximate matching; pass FALSE or 0 for exact matching."
///   - q: "What happens if col_index_num points outside the table?"
///     a: "A numeric out-of-range column index returns #REF!, while a non-numeric col_index_num returns #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: VLOOKUP
/// Type: VLookupFn
/// Min args: 3
/// Max args: 4
/// Variadic: false
/// Signature: VLOOKUP(arg1: any@scalar, arg2: any@range, arg3: number@scalar, arg4?: logical@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberStrict,max=None,repeating=None,default=false}; arg4{kinds=logical,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}
/// Caps: PURE, LOOKUP
/// [formualizer-docgen:schema:end]
impl Function for VLookupFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Lookup)
    }
    fn name(&self) -> &'static str {
        "VLOOKUP"
    }
    fn min_args(&self) -> usize {
        3
    }
    func_caps!(PURE, LOOKUP);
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
                // table_array (accepts both references and array literals)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Any],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // col_index_num (strict number)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberStrict,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // range_lookup (optional logical, default TRUE to match Excel)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Logical],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::Logical,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Boolean(true)),
                },
            ]
        });
        &SCHEMA
    }
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        dispatch_table_lookup(self, args, ctx, true, VLookupFn::eval_with_table)
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Na),
            )));
        }
        let table = classify_table(&args[1])?;
        VLookupFn::eval_with_table(args, ctx, &table)
    }
}

/// Validate the return column only after a row matches. A lookup miss takes
/// priority over a column above the table width.
fn vlookup_result_column(index: i64, width: usize) -> Result<usize, ExcelError> {
    usize::try_from(index - 1)
        .ok()
        .filter(|&column| column < width)
        .ok_or_else(ExcelError::new_ref)
}

impl VLookupFn {
    fn eval_with_table<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
        table: &ClassifiedTable<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let mut state = TableLookupState::default();
        // An array (or multi-cell range) of lookup values lifts the call, as
        // in Excel: one VLOOKUP per element, giving an array of results.
        match args[0].value()?.into_literal() {
            LiteralValue::Array(needles) => {
                let cost = table_work_cost(&args[1], table, ctx, &mut state, false);
                super::lookup_utils::lift_lookup_values(ctx, needles, cost, |needle| {
                    VLookupFn::lookup_one(args, ctx, table, &mut state, needle)
                })
            }
            lookup_value => VLookupFn::lookup_one(args, ctx, table, &mut state, lookup_value),
        }
    }

    /// One `VLOOKUP` of a single lookup value (the arity is already checked).
    fn lookup_one<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
        table: &ClassifiedTable<'b>,
        state: &mut TableLookupState<'b>,
        lookup_value: LiteralValue,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if let LiteralValue::Error(error) = lookup_value {
            return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
        }
        let col_index = match args[2].value()?.into_literal() {
            LiteralValue::Int(i) => i,
            LiteralValue::Number(n) => n as i64,
            _ => {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }
        };
        if col_index < 1 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }
        let approximate = range_lookup_is_approximate(args, true)?;
        let result = match table {
            ClassifiedTable::Bounded(_) | ClassifiedTable::FullReference(_) => {
                lookup_reference_table(
                    &args[1],
                    table,
                    state,
                    ctx,
                    &lookup_value,
                    col_index,
                    approximate,
                    false,
                )
            }
            ClassifiedTable::Value(_)
            | ClassifiedTable::DeferredValueFallback
            | ClassifiedTable::Error(_) => {
                (|| -> Result<crate::traits::CalcValue<'b>, ExcelError> {
                    let table = resolve_array_table(&args[1], table, state)
                        .as_ref()
                        .map_err(Clone::clone)?;
                    if table.is_empty() {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new(ExcelErrorKind::Na),
                        )));
                    }
                    let width = table.first().map(|r| r.len()).unwrap_or(0);

                    // First column values for lookup
                    let first_col: Vec<LiteralValue> =
                        table.iter().filter_map(|r| r.first().cloned()).collect();
                    let row_idx_opt = if !approximate {
                        let wildcard_mode = matches!(lookup_value, LiteralValue::Text(ref s) if s.contains('*') || s.contains('?') || s.contains('~'));
                        find_exact_index(
                            &first_col,
                            &lookup_value,
                            wildcard_mode,
                            ctx.date_system(),
                        )
                    } else {
                        binary_search_match(&first_col, &lookup_value, 1, ctx.date_system())?
                    };

                    match row_idx_opt {
                        Some(i) => {
                            let target_col_idx = vlookup_result_column(col_index, width)?;
                            let val = table
                                .get(i)
                                .and_then(|r| r.get(target_col_idx))
                                .cloned()
                                .unwrap_or(LiteralValue::Empty);
                            let val = match val {
                                LiteralValue::Empty => LiteralValue::Number(0.0),
                                other => other,
                            };
                            Ok(crate::traits::CalcValue::Scalar(val))
                        }
                        None => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new(ExcelErrorKind::Na),
                        ))),
                    }
                })()
            }
        };
        args[1].record_table_result_diagnostics(&result);
        result
    }
}

#[derive(Debug)]
pub struct HLookupFn;
/// Looks up a value in the first row of a table and returns a value from another row.
///
/// `HLOOKUP` searches horizontally and returns the matching column's value from `row_index_num`.
///
/// # Remarks
/// - `row_index_num` is 1-based and must be within the table height.
/// - `range_lookup` defaults to `TRUE`, matching Excel and LibreOffice.
/// - When `range_lookup=TRUE`, approximate match logic is used against the first row.
/// - In exact mode, a blank candidate never matches. A blank lookup value matches a real numeric zero, but not blank, text, or boolean candidates.
/// - Approximate matching assumes the first row is sorted ascending. Unsorted data is detected and returns `#N/A` rather than a silently wrong column, matching LibreOffice Calc (#283).
/// - Approximate text searches compare text cells only using an invariant approximation of Excel's text order (validated on Windows / en-GB); numeric-looking text needles are not coerced to numbers.
/// - Numeric `range_lookup` values use logical coercion: zero is exact and nonzero is approximate.
/// - If the lookup value is not found, returns `#N/A`.
/// - If `row_index_num` is invalid, returns `#REF!` (or `#VALUE!` if non-numeric).
/// - A matched empty target cell is materialized as numeric `0`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Exact match across header row"
/// grid:
///   A1: "Jan"
///   B1: "Feb"
///   A2: 120
///   B2: 150
/// formula: '=HLOOKUP("Feb",A1:B2,2,FALSE)'
/// expected: 150
/// ```
///
/// ```yaml,sandbox
/// title: "Approximate threshold lookup"
/// grid:
///   A1: 0
///   B1: 50
///   C1: 80
///   A2: "F"
///   B2: "C"
///   C2: "A"
/// formula: '=HLOOKUP(72,A1:C2,2,TRUE)'
/// expected: "C"
/// ```
///
/// ```yaml,docs
/// related:
///   - VLOOKUP
///   - XLOOKUP
///   - MATCH
/// faq:
///   - q: "Does HLOOKUP default to exact or approximate matching?"
///     a: "It defaults to approximate matching because range_lookup defaults to TRUE; pass FALSE or 0 for exact matching."
///   - q: "How are invalid row_index_num values reported?"
///     a: "If row_index_num is outside table height HLOOKUP returns #REF!; if it is non-numeric it returns #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: HLOOKUP
/// Type: HLookupFn
/// Min args: 3
/// Max args: 4
/// Variadic: false
/// Signature: HLOOKUP(arg1: any@scalar, arg2: any@range, arg3: number@scalar, arg4?: logical@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberStrict,max=None,repeating=None,default=false}; arg4{kinds=logical,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}
/// Caps: PURE, LOOKUP
/// [formualizer-docgen:schema:end]
impl Function for HLookupFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Lookup)
    }
    fn name(&self) -> &'static str {
        "HLOOKUP"
    }
    fn min_args(&self) -> usize {
        3
    }
    func_caps!(PURE, LOOKUP);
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
                // table_array (accepts both references and array literals)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Any],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // row_index_num (strict number)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberStrict,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // range_lookup (optional logical, default TRUE to match Excel)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Logical],
                    required: false,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::Logical,
                    max: None,
                    repeating: None,
                    default: Some(LiteralValue::Boolean(true)),
                },
            ]
        });
        &SCHEMA
    }
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        dispatch_table_lookup(self, args, ctx, false, HLookupFn::eval_with_table)
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Na),
            )));
        }
        let table = classify_table(&args[1])?;
        HLookupFn::eval_with_table(args, ctx, &table)
    }
}

impl HLookupFn {
    fn eval_with_table<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
        table: &ClassifiedTable<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let mut state = TableLookupState::default();
        // An array (or multi-cell range) of lookup values lifts the call, as
        // in Excel: one HLOOKUP per element, giving an array of results.
        match args[0].value()?.into_literal() {
            LiteralValue::Array(needles) => {
                let cost = table_work_cost(&args[1], table, ctx, &mut state, true);
                super::lookup_utils::lift_lookup_values(ctx, needles, cost, |needle| {
                    HLookupFn::lookup_one(args, ctx, table, &mut state, needle)
                })
            }
            lookup_value => HLookupFn::lookup_one(args, ctx, table, &mut state, lookup_value),
        }
    }

    /// One `HLOOKUP` of a single lookup value (the arity is already checked).
    fn lookup_one<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
        table: &ClassifiedTable<'b>,
        state: &mut TableLookupState<'b>,
        lookup_value: LiteralValue,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let row_index = match args[2].value()?.into_literal() {
            LiteralValue::Int(i) => i,
            LiteralValue::Number(n) => n as i64,
            _ => {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }
        };
        if row_index < 1 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value),
            )));
        }
        let approximate = range_lookup_is_approximate(args, true)?;
        let result = match table {
            ClassifiedTable::Bounded(_) | ClassifiedTable::FullReference(_) => {
                lookup_reference_table(
                    &args[1],
                    table,
                    state,
                    ctx,
                    &lookup_value,
                    row_index,
                    approximate,
                    true,
                )
            }
            ClassifiedTable::Value(_)
            | ClassifiedTable::DeferredValueFallback
            | ClassifiedTable::Error(_) => {
                (|| -> Result<crate::traits::CalcValue<'b>, ExcelError> {
                    let table = resolve_array_table(&args[1], table, state)
                        .as_ref()
                        .map_err(Clone::clone)?;
                    if table.is_empty() {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new(ExcelErrorKind::Na),
                        )));
                    }
                    let height = table.len();
                    if usize::try_from(row_index).ok().is_none_or(|r| r > height) {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new(ExcelErrorKind::Ref),
                        )));
                    }

                    // First row values for lookup
                    let first_row: Vec<LiteralValue> = table.first().cloned().unwrap_or_default();
                    let col_idx_opt = if approximate {
                        binary_search_match(&first_row, &lookup_value, 1, ctx.date_system())?
                    } else {
                        let wildcard_mode = matches!(lookup_value, LiteralValue::Text(ref s) if s.contains('*') || s.contains('?') || s.contains('~'));
                        find_exact_index(
                            &first_row,
                            &lookup_value,
                            wildcard_mode,
                            ctx.date_system(),
                        )
                    };

                    match col_idx_opt {
                        Some(i) => {
                            let target_row_idx = (row_index - 1) as usize;
                            let val = table
                                .get(target_row_idx)
                                .and_then(|r| r.get(i))
                                .cloned()
                                .unwrap_or(LiteralValue::Empty);
                            let val = match val {
                                LiteralValue::Empty => LiteralValue::Number(0.0),
                                other => other,
                            };
                            Ok(crate::traits::CalcValue::Scalar(val))
                        }
                        None => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new(ExcelErrorKind::Na),
                        ))),
                    }
                })()
            }
        };
        args[1].record_table_result_diagnostics(&result);
        result
    }
}

pub fn register_builtins() {
    use crate::function_registry::register_builtin;
    use std::sync::Arc;
    register_builtin(Arc::new(MatchFn));
    register_builtin(Arc::new(VLookupFn));
    register_builtin(Arc::new(HLookupFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_parse::parser::{ASTNode, ASTNodeType, ReferenceType};
    use std::sync::Arc;
    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    #[test]
    fn match_wildcard_and_descending_and_unsorted() {
        // Wildcard: A1:A4 = "foo", "fob", "bar", "baz"
        let wb = TestWorkbook::new().with_function(Arc::new(MatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("foo".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("fob".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("bar".into()))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Text("baz".into()));
        let ctx = wb.interpreter();
        let range = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:A4".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(4), Some(1)),
            },
            None,
        );
        let f = ctx.context.get_function("", "MATCH").unwrap();
        // Wildcard *o* matches "foo" (1) and "fob" (2), should return first match (1)
        let pat = lit(LiteralValue::Text("*o*".into()));
        let zero = lit(LiteralValue::Int(0));
        let args = vec![
            ArgumentHandle::new(&pat, &ctx),
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&zero, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(1));
        // Wildcard b?z matches "baz" (4)
        let pat2 = lit(LiteralValue::Text("b?z".into()));
        let args2 = vec![
            ArgumentHandle::new(&pat2, &ctx),
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&zero, &ctx),
        ];
        let v2 = f
            .dispatch(&args2, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v2, LiteralValue::Int(4));
        // No match
        let pat3 = lit(LiteralValue::Text("z*".into()));
        let args3 = vec![
            ArgumentHandle::new(&pat3, &ctx),
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&zero, &ctx),
        ];
        let v3 = f
            .dispatch(&args3, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(matches!(v3, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na));

        // Descending approximate: 50,40,30,20,10; match_type = -1
        let wb2 = TestWorkbook::new()
            .with_function(Arc::new(MatchFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(50))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(40))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A5", LiteralValue::Int(10));
        let ctx2 = wb2.interpreter();
        let range2 = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:A5".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(5), Some(1)),
            },
            None,
        );
        let minus1 = lit(LiteralValue::Int(-1));
        let thirty = lit(LiteralValue::Int(30));
        let args_desc = vec![
            ArgumentHandle::new(&thirty, &ctx2),
            ArgumentHandle::new(&range2, &ctx2),
            ArgumentHandle::new(&minus1, &ctx2),
        ];
        let v_desc = f
            .dispatch(&args_desc, &ctx2.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v_desc, LiteralValue::Int(3));
        // Descending, not found (needle > max)
        let sixty = lit(LiteralValue::Int(60));
        let args_desc2 = vec![
            ArgumentHandle::new(&sixty, &ctx2),
            ArgumentHandle::new(&range2, &ctx2),
            ArgumentHandle::new(&minus1, &ctx2),
        ];
        let v_desc2 = f
            .dispatch(&args_desc2, &ctx2.function_context(None))
            .unwrap()
            .into_literal();
        assert!(matches!(v_desc2, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na));

        // Unsorted detection: 10, 30, 20, 40, 50 (not sorted ascending)
        let wb3 = TestWorkbook::new()
            .with_function(Arc::new(MatchFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Int(40))
            .with_cell_a1("Sheet1", "A5", LiteralValue::Int(50));
        let ctx3 = wb3.interpreter();
        let range3 = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:A5".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(5), Some(1)),
            },
            None,
        );
        let args_unsorted = vec![
            ArgumentHandle::new(&thirty, &ctx3),
            ArgumentHandle::new(&range3, &ctx3),
        ];
        let v_unsorted = f
            .dispatch(&args_unsorted, &ctx3.function_context(None))
            .unwrap()
            .into_literal();
        assert!(matches!(v_unsorted, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na));
        // Unsorted detection descending: 50, 30, 40, 20, 10
        let wb4 = TestWorkbook::new()
            .with_function(Arc::new(MatchFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(50))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(40))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A5", LiteralValue::Int(10));
        let ctx4 = wb4.interpreter();
        let range4 = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:A5".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(5), Some(1)),
            },
            None,
        );
        let args_unsorted_desc = vec![
            ArgumentHandle::new(&thirty, &ctx4),
            ArgumentHandle::new(&range4, &ctx4),
            ArgumentHandle::new(&minus1, &ctx4),
        ];
        let v_unsorted_desc = f
            .dispatch(&args_unsorted_desc, &ctx4.function_context(None))
            .unwrap()
            .into_literal();
        assert!(matches!(v_unsorted_desc, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na));
    }

    #[test]
    fn match_unicode_exact_and_wildcard_are_case_insensitive() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(MatchFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("ИВАН".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Петр".into()))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Text("Иванов".into()));
        let ctx = wb.interpreter();
        let range = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:A3".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(3), Some(1)),
            },
            None,
        );
        let f = ctx.context.get_function("", "MATCH").unwrap();
        let zero = lit(LiteralValue::Int(0));

        let exact = lit(LiteralValue::Text("иван".into()));
        let exact_args = vec![
            ArgumentHandle::new(&exact, &ctx),
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&zero, &ctx),
        ];
        let exact_v = f
            .dispatch(&exact_args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(exact_v, LiteralValue::Int(1));

        let pat = lit(LiteralValue::Text("ив?н*".into()));
        let pat_args = vec![
            ArgumentHandle::new(&pat, &ctx),
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&zero, &ctx),
        ];
        let pat_v = f
            .dispatch(&pat_args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(pat_v, LiteralValue::Int(1));
    }

    #[test]
    fn match_exact_and_approx() {
        let wb = TestWorkbook::new().with_function(Arc::new(MatchFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Int(40))
            .with_cell_a1("Sheet1", "A5", LiteralValue::Int(50));
        let ctx = wb.interpreter();
        let range = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:A5".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(5), Some(1)),
            },
            None,
        );
        let f = ctx.context.get_function("", "MATCH").unwrap();
        let thirty = lit(LiteralValue::Int(30));
        let zero = lit(LiteralValue::Int(0));
        let args = vec![
            ArgumentHandle::new(&thirty, &ctx),
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&zero, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(3));
        let thirty_seven = lit(LiteralValue::Int(37));
        let args = vec![
            ArgumentHandle::new(&thirty_seven, &ctx),
            ArgumentHandle::new(&range, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Int(3));
    }

    #[test]
    fn vlookup_basic() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(VLookupFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("Key1".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("Key2".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(100))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(200));
        let ctx = wb.interpreter();
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:B2".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(2), Some(2)),
            },
            None,
        );
        let f = ctx.context.get_function("", "VLOOKUP").unwrap();
        let key2 = lit(LiteralValue::Text("Key2".into()));
        let two = lit(LiteralValue::Int(2));
        let false_lit = lit(LiteralValue::Boolean(false));
        let args = vec![
            ArgumentHandle::new(&key2, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&false_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(200.0));
    }

    #[test]
    fn vlookup_named_range_reference() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(VLookupFn))
            .with_named_range(
                "Split",
                vec![
                    vec![
                        LiteralValue::Text("Professional".into()),
                        LiteralValue::Int(123),
                    ],
                    vec![LiteralValue::Text("Support".into()), LiteralValue::Int(77)],
                ],
            );
        let ctx = wb.interpreter();
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "Split".into(),
                reference: ReferenceType::NamedRange("Split".into()),
            },
            None,
        );
        let f = ctx.context.get_function("", "VLOOKUP").unwrap();
        let key = lit(LiteralValue::Text("Professional".into()));
        let two = lit(LiteralValue::Int(2));
        let false_lit = lit(LiteralValue::Boolean(false));
        let args = vec![
            ArgumentHandle::new(&key, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&false_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(123.0));
    }

    #[test]
    fn vlookup_blank_target_cell_returns_empty() {
        // An empty matched cell is passed on as Empty (ISBLANK of the result
        // is TRUE in Excel); a formula cell holding it shows 0 after
        // result finalization.
        let wb = TestWorkbook::new()
            .with_function(Arc::new(VLookupFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1));

        let ctx = wb.interpreter();
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:B1".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(1), Some(2)),
            },
            None,
        );
        let f = ctx.context.get_function("", "VLOOKUP").unwrap();
        let key1 = lit(LiteralValue::Int(1));
        let two = lit(LiteralValue::Int(2));
        let false_lit = lit(LiteralValue::Boolean(false));
        let args = vec![
            ArgumentHandle::new(&key1, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&false_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Empty);
    }

    #[test]
    fn lookup_range_lookup_oracle_lo_verified() {
        // oracle: lo-verified; D1:E3 = {1,"a";2,"b";3,"c"}, lookup 2.5
        let wb = TestWorkbook::new()
            .with_function(Arc::new(VLookupFn))
            .with_cell_a1("Sheet1", "D1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "E1", LiteralValue::Text("a".into()))
            .with_cell_a1("Sheet1", "D2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "E2", LiteralValue::Text("b".into()))
            .with_cell_a1("Sheet1", "D3", LiteralValue::Int(3))
            .with_cell_a1("Sheet1", "E3", LiteralValue::Text("c".into()))
            .with_cell_a1("Sheet1", "F1", LiteralValue::Empty)
            .with_cell_a1("Sheet1", "F2", LiteralValue::Int(99));
        let ctx = wb.interpreter();
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "D1:E3".into(),
                reference: ReferenceType::range(None, Some(1), Some(4), Some(3), Some(5)),
            },
            None,
        );
        let f = ctx.context.get_function("", "VLOOKUP").unwrap();
        let run = |range_lookup: Option<ASTNode>| {
            let key = lit(LiteralValue::Number(2.5));
            let col = lit(LiteralValue::Int(2));
            let mut args = vec![
                ArgumentHandle::new(&key, &ctx),
                ArgumentHandle::new(&table, &ctx),
                ArgumentHandle::new(&col, &ctx),
            ];
            if let Some(ref value) = range_lookup {
                args.push(ArgumentHandle::new(value, &ctx));
            }
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal()
        };
        // oracle: lo-verified - absent defaults to approximate.
        assert_eq!(run(None), LiteralValue::Text("b".into()));
        // oracle: lo-verified - explicit TRUE is approximate.
        assert_eq!(
            run(Some(lit(LiteralValue::Boolean(true)))),
            LiteralValue::Text("b".into())
        );
        // oracle: lo-verified - explicit FALSE is exact.
        assert!(matches!(
            run(Some(lit(LiteralValue::Boolean(false)))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        // oracle: lo-verified - numeric 1 is approximate.
        assert_eq!(
            run(Some(lit(LiteralValue::Int(1)))),
            LiteralValue::Text("b".into())
        );
        // oracle: lo-verified - numeric 0 is exact.
        assert!(matches!(
            run(Some(lit(LiteralValue::Int(0)))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        // oracle: lo-verified - explicitly omitted is exact.
        assert!(matches!(
            run(Some(ASTNode::new(ASTNodeType::Omitted, None))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));

        // Logical coercion follows the engine convention: TRUE/FALSE text is
        // accepted, other text is #VALUE!, and a blank reference is FALSE.
        assert!(matches!(
            run(Some(lit(LiteralValue::Text("FALSE".into())))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        assert_eq!(
            run(Some(lit(LiteralValue::Text("TRUE".into())))),
            LiteralValue::Text("b".into())
        );
        assert!(matches!(
            run(Some(lit(LiteralValue::Text("maybe".into())))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value
        ));
        let blank_ref = ASTNode::new(
            ASTNodeType::Reference {
                original: "F1".into(),
                reference: ReferenceType::cell(None, 1, 6),
            },
            None,
        );
        assert!(matches!(
            run(Some(blank_ref)),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        let propagated_error = lit(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)));
        assert!(matches!(
            run(Some(propagated_error)),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Div
        ));

        // oracle: lo-verified; H1:J2 is the transposed table.
        let wb = TestWorkbook::new()
            .with_function(Arc::new(HLookupFn))
            .with_cell_a1("Sheet1", "H1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "I1", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "J1", LiteralValue::Int(3))
            .with_cell_a1("Sheet1", "H2", LiteralValue::Text("a".into()))
            .with_cell_a1("Sheet1", "I2", LiteralValue::Text("b".into()))
            .with_cell_a1("Sheet1", "J2", LiteralValue::Text("c".into()))
            .with_cell_a1("Sheet1", "K1", LiteralValue::Empty)
            .with_cell_a1("Sheet1", "K2", LiteralValue::Int(99));
        let ctx = wb.interpreter();
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "H1:J2".into(),
                reference: ReferenceType::range(None, Some(1), Some(8), Some(2), Some(10)),
            },
            None,
        );
        let f = ctx.context.get_function("", "HLOOKUP").unwrap();
        let run = |range_lookup: Option<ASTNode>| {
            let key = lit(LiteralValue::Number(2.5));
            let row = lit(LiteralValue::Int(2));
            let mut args = vec![
                ArgumentHandle::new(&key, &ctx),
                ArgumentHandle::new(&table, &ctx),
                ArgumentHandle::new(&row, &ctx),
            ];
            if let Some(ref value) = range_lookup {
                args.push(ArgumentHandle::new(value, &ctx));
            }
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal()
        };
        // oracle: lo-verified - HLOOKUP has the same six distinctions.
        assert_eq!(run(None), LiteralValue::Text("b".into()));
        assert_eq!(
            run(Some(lit(LiteralValue::Boolean(true)))),
            LiteralValue::Text("b".into())
        );
        assert!(matches!(
            run(Some(lit(LiteralValue::Boolean(false)))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        assert_eq!(
            run(Some(lit(LiteralValue::Int(1)))),
            LiteralValue::Text("b".into())
        );
        assert!(matches!(
            run(Some(lit(LiteralValue::Int(0)))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        assert!(matches!(
            run(Some(ASTNode::new(ASTNodeType::Omitted, None))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        assert!(matches!(
            run(Some(lit(LiteralValue::Text("FALSE".into())))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        assert_eq!(
            run(Some(lit(LiteralValue::Text("TRUE".into())))),
            LiteralValue::Text("b".into())
        );
        assert!(matches!(
            run(Some(lit(LiteralValue::Text("maybe".into())))),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value
        ));
        let blank_ref = ASTNode::new(
            ASTNodeType::Reference {
                original: "K1".into(),
                reference: ReferenceType::cell(None, 1, 11),
            },
            None,
        );
        assert!(matches!(
            run(Some(blank_ref)),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
        ));
        let propagated_error = lit(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)));
        assert!(matches!(
            run(Some(propagated_error)),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Div
        ));
    }

    #[test]
    fn hlookup_basic() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(HLookupFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Text("Key1".into()))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Text("Key2".into()))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(100))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(200));
        let ctx = wb.interpreter();
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:B2".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(2), Some(2)),
            },
            None,
        );
        let f = ctx.context.get_function("", "HLOOKUP").unwrap();
        let key1 = lit(LiteralValue::Text("Key1".into()));
        let two = lit(LiteralValue::Int(2));
        let false_lit = lit(LiteralValue::Boolean(false));
        let args = vec![
            ArgumentHandle::new(&key1, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&false_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(100.0));
    }

    #[test]
    fn hlookup_blank_target_cell_returns_empty() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(HLookupFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1));

        let ctx = wb.interpreter();
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:B2".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(2), Some(2)),
            },
            None,
        );
        let f = ctx.context.get_function("", "HLOOKUP").unwrap();
        let key1 = lit(LiteralValue::Int(1));
        let two = lit(LiteralValue::Int(2));
        let false_lit = lit(LiteralValue::Boolean(false));
        let args = vec![
            ArgumentHandle::new(&key1, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&false_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Empty);
    }

    #[test]
    fn vlookup_approximate_returns_na_on_unsorted_data() {
        // Regression test for #283: VLOOKUP with range_lookup=TRUE on unsorted
        // data must return #N/A rather than silently wrong results.
        let wb = TestWorkbook::new()
            .with_function(Arc::new(VLookupFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(50))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A5", LiteralValue::Int(40))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Text("a".into()))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Text("b".into()))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Text("c".into()))
            .with_cell_a1("Sheet1", "B4", LiteralValue::Text("d".into()))
            .with_cell_a1("Sheet1", "B5", LiteralValue::Text("e".into()));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "VLOOKUP").unwrap();

        let needle = lit(LiteralValue::Int(25));
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:B5".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(5), Some(2)),
            },
            None,
        );
        let two = lit(LiteralValue::Int(2));
        let true_lit = lit(LiteralValue::Boolean(true));

        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&true_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(
            matches!(v, LiteralValue::Error(ref e) if e.kind == ExcelErrorKind::Na),
            "VLOOKUP on unsorted data should return #N/A, got {v:?}"
        );
    }

    #[test]
    fn vlookup_approximate_works_on_sorted_data() {
        // Sanity check: VLOOKUP approximate still works on properly sorted data.
        let wb = TestWorkbook::new()
            .with_function(Arc::new(VLookupFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "A4", LiteralValue::Int(40))
            .with_cell_a1("Sheet1", "A5", LiteralValue::Int(50))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Text("a".into()))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Text("b".into()))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Text("c".into()))
            .with_cell_a1("Sheet1", "B4", LiteralValue::Text("d".into()))
            .with_cell_a1("Sheet1", "B5", LiteralValue::Text("e".into()));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "VLOOKUP").unwrap();

        let needle = lit(LiteralValue::Int(25));
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:B5".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(5), Some(2)),
            },
            None,
        );
        let two = lit(LiteralValue::Int(2));
        let true_lit = lit(LiteralValue::Boolean(true));

        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&true_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        // 25 is between 20 and 30; approximate match returns largest <= needle = 20 at row 2
        assert_eq!(v, LiteralValue::Text("b".into()));
    }

    #[test]
    fn hlookup_approximate_returns_na_on_unsorted_data() {
        // Regression test for #283: HLOOKUP with range_lookup=TRUE on unsorted
        // first-row data must return #N/A, mirroring VLOOKUP.
        let wb = TestWorkbook::new()
            .with_function(Arc::new(HLookupFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(30))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Int(50))
            .with_cell_a1("Sheet1", "D1", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "E1", LiteralValue::Int(40))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Text("a".into()))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Text("b".into()))
            .with_cell_a1("Sheet1", "C2", LiteralValue::Text("c".into()))
            .with_cell_a1("Sheet1", "D2", LiteralValue::Text("d".into()))
            .with_cell_a1("Sheet1", "E2", LiteralValue::Text("e".into()));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "HLOOKUP").unwrap();

        let needle = lit(LiteralValue::Int(25));
        let table = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:E2".into(),
                reference: ReferenceType::range(None, Some(1), Some(1), Some(2), Some(5)),
            },
            None,
        );
        let two = lit(LiteralValue::Int(2));
        let true_lit = lit(LiteralValue::Boolean(true));

        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&true_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(
            matches!(v, LiteralValue::Error(ref e) if e.kind == ExcelErrorKind::Na),
            "HLOOKUP on unsorted data should return #N/A, got {v:?}"
        );
    }

    #[test]
    fn exact_array_literal_blank_needle_only_selects_numeric_zero() {
        let candidates = vec![
            LiteralValue::Empty,
            LiteralValue::Text(String::new()),
            LiteralValue::Boolean(false),
            LiteralValue::Number(-0.0),
            LiteralValue::Number(0.0),
            LiteralValue::Empty,
            LiteralValue::Boolean(false),
            LiteralValue::Text("0".into()),
        ];
        let blank = lit(LiteralValue::Empty);
        let zero = lit(LiteralValue::Int(0));
        let false_lit = lit(LiteralValue::Boolean(false));

        let match_wb = TestWorkbook::new().with_function(Arc::new(MatchFn));
        let match_ctx = match_wb.interpreter();
        let match_array = lit(LiteralValue::Array(vec![candidates.clone()]));
        let match_args = vec![
            ArgumentHandle::new(&blank, &match_ctx),
            ArgumentHandle::new(&match_array, &match_ctx),
            ArgumentHandle::new(&zero, &match_ctx),
        ];
        assert_eq!(
            match_ctx
                .context
                .get_function("", "MATCH")
                .unwrap()
                .dispatch(&match_args, &match_ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Int(4)
        );

        let vlookup_wb = TestWorkbook::new().with_function(Arc::new(VLookupFn));
        let vlookup_ctx = vlookup_wb.interpreter();
        let vlookup_table = lit(LiteralValue::Array(
            candidates
                .iter()
                .cloned()
                .enumerate()
                .map(|(i, candidate)| vec![candidate, LiteralValue::Int((i as i64 + 1) * 10)])
                .collect(),
        ));
        let two = lit(LiteralValue::Int(2));
        let vlookup_args = vec![
            ArgumentHandle::new(&blank, &vlookup_ctx),
            ArgumentHandle::new(&vlookup_table, &vlookup_ctx),
            ArgumentHandle::new(&two, &vlookup_ctx),
            ArgumentHandle::new(&false_lit, &vlookup_ctx),
        ];
        assert_eq!(
            vlookup_ctx
                .context
                .get_function("", "VLOOKUP")
                .unwrap()
                .dispatch(&vlookup_args, &vlookup_ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Int(40)
        );

        let hlookup_wb = TestWorkbook::new().with_function(Arc::new(HLookupFn));
        let hlookup_ctx = hlookup_wb.interpreter();
        let hlookup_table = lit(LiteralValue::Array(vec![
            candidates,
            vec![
                LiteralValue::Int(10),
                LiteralValue::Int(20),
                LiteralValue::Int(30),
                LiteralValue::Int(40),
                LiteralValue::Int(50),
                LiteralValue::Int(60),
                LiteralValue::Int(70),
                LiteralValue::Int(80),
            ],
        ]));
        let hlookup_args = vec![
            ArgumentHandle::new(&blank, &hlookup_ctx),
            ArgumentHandle::new(&hlookup_table, &hlookup_ctx),
            ArgumentHandle::new(&two, &hlookup_ctx),
            ArgumentHandle::new(&false_lit, &hlookup_ctx),
        ];
        assert_eq!(
            hlookup_ctx
                .context
                .get_function("", "HLOOKUP")
                .unwrap()
                .dispatch(&hlookup_args, &hlookup_ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Int(40)
        );
    }

    #[test]
    fn classic_exact_array_literals_reject_non_numeric_zero_candidates() {
        let candidates = vec![
            LiteralValue::Boolean(false),
            LiteralValue::Text("0".into()),
            LiteralValue::Text(String::new()),
            LiteralValue::Empty,
            LiteralValue::Text("0".into()),
            LiteralValue::Boolean(false),
        ];
        let needles = [
            LiteralValue::Number(0.0),
            LiteralValue::Number(-0.0),
            LiteralValue::Empty,
        ];
        let zero = lit(LiteralValue::Int(0));
        let two = lit(LiteralValue::Int(2));
        let false_lit = lit(LiteralValue::Boolean(false));

        for needle_value in needles {
            let needle = lit(needle_value);

            let match_wb = TestWorkbook::new().with_function(Arc::new(MatchFn));
            let match_ctx = match_wb.interpreter();
            let match_array = lit(LiteralValue::Array(vec![candidates.clone()]));
            let match_args = vec![
                ArgumentHandle::new(&needle, &match_ctx),
                ArgumentHandle::new(&match_array, &match_ctx),
                ArgumentHandle::new(&zero, &match_ctx),
            ];
            let match_value = match_ctx
                .context
                .get_function("", "MATCH")
                .unwrap()
                .dispatch(&match_args, &match_ctx.function_context(None))
                .unwrap()
                .into_literal();
            assert!(
                matches!(match_value, LiteralValue::Error(ref error) if error.kind == ExcelErrorKind::Na),
                "MATCH should reject non-numeric zero candidates, got {match_value:?}"
            );

            let vlookup_wb = TestWorkbook::new().with_function(Arc::new(VLookupFn));
            let vlookup_ctx = vlookup_wb.interpreter();
            let vlookup_table = lit(LiteralValue::Array(
                candidates
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(i, candidate)| vec![candidate, LiteralValue::Int((i + 1) as i64 * 10)])
                    .collect(),
            ));
            let vlookup_args = vec![
                ArgumentHandle::new(&needle, &vlookup_ctx),
                ArgumentHandle::new(&vlookup_table, &vlookup_ctx),
                ArgumentHandle::new(&two, &vlookup_ctx),
                ArgumentHandle::new(&false_lit, &vlookup_ctx),
            ];
            let vlookup_value = vlookup_ctx
                .context
                .get_function("", "VLOOKUP")
                .unwrap()
                .dispatch(&vlookup_args, &vlookup_ctx.function_context(None))
                .unwrap()
                .into_literal();
            assert!(
                matches!(vlookup_value, LiteralValue::Error(ref error) if error.kind == ExcelErrorKind::Na),
                "VLOOKUP should reject non-numeric zero candidates, got {vlookup_value:?}"
            );

            let hlookup_wb = TestWorkbook::new().with_function(Arc::new(HLookupFn));
            let hlookup_ctx = hlookup_wb.interpreter();
            let hlookup_table = lit(LiteralValue::Array(vec![
                candidates.clone(),
                (1..=candidates.len())
                    .map(|i| LiteralValue::Int(i as i64 * 10))
                    .collect(),
            ]));
            let hlookup_args = vec![
                ArgumentHandle::new(&needle, &hlookup_ctx),
                ArgumentHandle::new(&hlookup_table, &hlookup_ctx),
                ArgumentHandle::new(&two, &hlookup_ctx),
                ArgumentHandle::new(&false_lit, &hlookup_ctx),
            ];
            let hlookup_value = hlookup_ctx
                .context
                .get_function("", "HLOOKUP")
                .unwrap()
                .dispatch(&hlookup_args, &hlookup_ctx.function_context(None))
                .unwrap()
                .into_literal();
            assert!(
                matches!(hlookup_value, LiteralValue::Error(ref error) if error.kind == ExcelErrorKind::Na),
                "HLOOKUP should reject non-numeric zero candidates, got {hlookup_value:?}"
            );
        }
    }

    #[test]
    fn approximate_search_preserves_positions_around_skipped_values() {
        let error = LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div));
        let ascending = vec![
            LiteralValue::Text("header".into()),
            LiteralValue::Int(10),
            LiteralValue::Empty,
            error.clone(),
            LiteralValue::Int(20),
            LiteralValue::Int(30),
        ];
        assert_eq!(
            binary_search_match(&ascending, &LiteralValue::Int(25), 1, DateSystem::Excel1900)
                .unwrap(),
            Some(4)
        );

        let descending = vec![
            LiteralValue::Text("header".into()),
            LiteralValue::Int(30),
            LiteralValue::Empty,
            error,
            LiteralValue::Int(20),
            LiteralValue::Int(10),
        ];
        assert_eq!(
            binary_search_match(
                &descending,
                &LiteralValue::Int(25),
                -1,
                DateSystem::Excel1900
            )
            .unwrap(),
            Some(1)
        );

        let unsorted = vec![
            LiteralValue::Text("header".into()),
            LiteralValue::Int(10),
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
            LiteralValue::Int(30),
            LiteralValue::Empty,
            LiteralValue::Int(20),
        ];
        assert_eq!(
            binary_search_match(&unsorted, &LiteralValue::Int(25), 1, DateSystem::Excel1900)
                .unwrap(),
            None
        );
    }

    #[test]
    fn hlookup_approximate_array_literal_returns_na_on_unsorted_data() {
        // Regression test for #283: the array-literal HLOOKUP path must apply
        // the same sortedness guard as the reference path.
        let wb = TestWorkbook::new().with_function(Arc::new(HLookupFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "HLOOKUP").unwrap();

        // {30,10,50,20,40 ; "a","b","c","d","e"} — first row unsorted.
        let needle = lit(LiteralValue::Int(25));
        let table = lit(LiteralValue::Array(vec![
            vec![
                LiteralValue::Int(30),
                LiteralValue::Int(10),
                LiteralValue::Int(50),
                LiteralValue::Int(20),
                LiteralValue::Int(40),
            ],
            vec![
                LiteralValue::Text("a".into()),
                LiteralValue::Text("b".into()),
                LiteralValue::Text("c".into()),
                LiteralValue::Text("d".into()),
                LiteralValue::Text("e".into()),
            ],
        ]));
        let two = lit(LiteralValue::Int(2));
        let true_lit = lit(LiteralValue::Boolean(true));

        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&true_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(
            matches!(v, LiteralValue::Error(ref e) if e.kind == ExcelErrorKind::Na),
            "HLOOKUP array-literal on unsorted data should return #N/A, got {v:?}"
        );
    }

    #[test]
    fn hlookup_approximate_array_literal_works_on_sorted_data() {
        // Sanity check: the array-literal HLOOKUP path still resolves an
        // approximate match on properly sorted data.
        let wb = TestWorkbook::new().with_function(Arc::new(HLookupFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "HLOOKUP").unwrap();

        // {0,50,80 ; "F","C","A"} — sorted ascending.
        let needle = lit(LiteralValue::Int(72));
        let table = lit(LiteralValue::Array(vec![
            vec![
                LiteralValue::Int(0),
                LiteralValue::Int(50),
                LiteralValue::Int(80),
            ],
            vec![
                LiteralValue::Text("F".into()),
                LiteralValue::Text("C".into()),
                LiteralValue::Text("A".into()),
            ],
        ]));
        let two = lit(LiteralValue::Int(2));
        let true_lit = lit(LiteralValue::Boolean(true));

        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&table, &ctx),
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&true_lit, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        // 72 falls between 50 and 80; largest <= needle is 50 at column 2 -> "C".
        assert_eq!(v, LiteralValue::Text("C".into()));
    }

    #[test]
    fn match_approximate_array_literal_returns_na_on_unsorted_data() {
        // Regression test for #283: MATCH's array-literal branch previously
        // called the unguarded search, so MATCH(2.5, {3,2,1}, 1) returned 3
        // while VLOOKUP(2.5, {3,...;...}, 2, TRUE) returned #N/A. The guard is
        // now shared, so an ascending MATCH over descending data is #N/A.
        let wb = TestWorkbook::new().with_function(Arc::new(MatchFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "MATCH").unwrap();

        let needle = lit(LiteralValue::Number(2.5));
        let array = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(3),
            LiteralValue::Int(2),
            LiteralValue::Int(1),
        ]]));
        let one = lit(LiteralValue::Int(1));

        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&array, &ctx),
            ArgumentHandle::new(&one, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(
            matches!(v, LiteralValue::Error(ref e) if e.kind == ExcelErrorKind::Na),
            "MATCH(2.5, {{3,2,1}}, 1) should return #N/A on unsorted data, got {v:?}"
        );
    }

    #[test]
    fn match_approximate_array_literal_descending_matches() {
        // Companion to the guard test: match_type -1 over descending data still
        // resolves through the array-literal branch.
        let wb = TestWorkbook::new().with_function(Arc::new(MatchFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "MATCH").unwrap();

        let needle = lit(LiteralValue::Number(2.5));
        let array = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(3),
            LiteralValue::Int(2),
            LiteralValue::Int(1),
        ]]));
        let minus_one = lit(LiteralValue::Int(-1));

        let args = vec![
            ArgumentHandle::new(&needle, &ctx),
            ArgumentHandle::new(&array, &ctx),
            ArgumentHandle::new(&minus_one, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        // match_type -1 finds the smallest value >= 2.5 on descending data: 3 at position 1.
        assert_eq!(v, LiteralValue::Int(1));
    }

    #[test]
    fn match_coerces_boolean_match_type_issue_582() {
        use crate::engine::{Engine, EvalConfig};
        use formualizer_parse::parse;

        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        // Exact repro layout from #582:
        // A1:C1 = unsorted text "Zeta", "Alpha", "Mid"
        // A2:C2 = sorted numbers 1, 2, 3
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Text("Zeta".into()))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 1, 2, LiteralValue::Text("Alpha".into()))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 1, 3, LiteralValue::Text("Mid".into()))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(1.0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(2.0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, 3, LiteralValue::Number(3.0))
            .unwrap();

        let formulas = [
            (1, r#"=MATCH("Alpha",A1:C1,FALSE)"#, Some(2.0)),
            (2, r#"=MATCH("Alpha",A1:C1,0)"#, Some(2.0)),
            (3, r#"=MATCH(2.5,A2:C2,FALSE)"#, None),
            (4, r#"=MATCH(2.5,A2:C2,TRUE)"#, Some(2.0)),
            (5, r#"=MATCH("Alpha",A1:C1,1=0)"#, Some(2.0)),
            (6, r#"=MATCH(2.5,A2:C2,1=1)"#, Some(2.0)),
            (
                7,
                r#"=MATCH("Alpha",{"Zeta","Alpha","Mid"},FALSE)"#,
                Some(2.0),
            ),
            (8, r#"=MATCH(2.5,{1,2,3},FALSE)"#, None),
            (9, r#"=MATCH(2.5,{1,2,3},TRUE)"#, Some(2.0)),
        ];

        for (row, formula, _) in formulas {
            engine
                .set_cell_formula("Sheet1", row, 5, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();

        for (row, formula, expected) in formulas {
            let got = engine
                .get_cell_value("Sheet1", row, 5)
                .unwrap_or(LiteralValue::Empty);
            match expected {
                Some(want) => {
                    let matched = matches!(got, LiteralValue::Number(n) if n == want)
                        || matches!(got, LiteralValue::Int(i) if i as f64 == want);
                    assert!(matched, "E{row} ({formula}): expected {want}, got {got:?}");
                }
                None => {
                    assert!(
                        matches!(got, LiteralValue::Error(ref e) if e.kind == ExcelErrorKind::Na),
                        "E{row} ({formula}): expected #N/A, got {got:?}"
                    );
                }
            }
        }
    }
}
