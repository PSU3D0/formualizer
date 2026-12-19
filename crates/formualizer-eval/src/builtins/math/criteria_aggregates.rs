use super::super::utils::{
    ARG_ANY_ONE, CriteriaMatcher, EqualityCounts, WorkPoll, coerce_num, criteria_match_for,
};
use super::{AggregateArgument, resolve_aggregate_argument};
use crate::args::ArgSchema;
use crate::compute_prelude::boolean;
use crate::function::Function;
use crate::function_contract::{CriteriaValueRange, FunctionArityRule, FunctionDependencyContract};
use crate::traits::{ArgumentHandle, FunctionContext};
use arrow_array::{Array as _, BooleanArray, Float64Array};
use formualizer_common::{ExcelError, LiteralValue};
use formualizer_macros::func_caps;

// Prepare each range through resolve_once, just as the reduction does.
// Scalar preparation of A1:INDEX(...) would evaluate its endpoint twice.
static PROJECTED_ARGS: std::sync::LazyLock<[ArgSchema; 3]> = std::sync::LazyLock::new(|| {
    let range = ArgSchema {
        shape: crate::args::ShapeKind::Range,
        ..ArgSchema::any()
    };
    [
        range.clone(),
        ArgSchema::any(),
        ArgSchema {
            required: false,
            ..range
        },
    ]
});

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::Cell;

    thread_local! {
        static CACHED_MASK_SLICE_FAST: Cell<usize> = const { Cell::new(0) };
        static CACHED_MASK_PAD_PARTIAL: Cell<usize> = const { Cell::new(0) };
        static CACHED_MASK_PAD_ALL_FILL: Cell<usize> = const { Cell::new(0) };
    }

    pub fn reset_cached_mask_counters() {
        CACHED_MASK_SLICE_FAST.with(|c| c.set(0));
        CACHED_MASK_PAD_PARTIAL.with(|c| c.set(0));
        CACHED_MASK_PAD_ALL_FILL.with(|c| c.set(0));
    }

    pub fn cached_mask_counters() -> (usize, usize, usize) {
        let a = CACHED_MASK_SLICE_FAST.with(|c| c.get());
        let b = CACHED_MASK_PAD_PARTIAL.with(|c| c.get());
        let d = CACHED_MASK_PAD_ALL_FILL.with(|c| c.get());
        (a, b, d)
    }

    pub(crate) fn inc_slice_fast() {
        CACHED_MASK_SLICE_FAST.with(|c| c.set(c.get() + 1));
    }
    pub(crate) fn inc_pad_partial() {
        CACHED_MASK_PAD_PARTIAL.with(|c| c.set(c.get() + 1));
    }
    pub(crate) fn inc_pad_all_fill() {
        CACHED_MASK_PAD_ALL_FILL.with(|c| c.set(c.get() + 1));
    }
}

/*
Criteria-driven aggregation functions:
  - SUMIF(range, criteria, [sum_range])
  - SUMIFS(sum_range, criteria_range1, criteria1, ...)
  - COUNTIF(range, criteria)
  - COUNTIFS(criteria_range1, criteria1, ...)
  - AVERAGEIFS(avg_range, criteria_range1, criteria1, ...)  (moved here from aggregate.rs)
  - COUNTA(value1, value2, ...)
  - COUNTBLANK(range_or_values...)

Design notes:
  * Validation of shape parity for multi-criteria aggregations (#VALUE! on mismatch).
  * Criteria parsing reused via crate::args::parse_criteria and criteria_match helper in utils.
  * Streaming optimization deferred (TODO(perf)).
*/

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggregationType {
    Sum,
    Count,
    Average,
}

enum RangeOrScalar<'a> {
    Range(crate::engine::range_view::RangeView<'a>),
    Scalar(LiteralValue),
    ReferenceError(ExcelError),
}

// Blank-sensitive counts must retain the logical extent of whole rows/columns.
// Ordinary aggregate resolution trims those references to their used region.
// Keep a physically bounded view and carry only an arithmetic logical cell
// count alongside it. Expanding to the full Excel rectangle here would introduce
// huge unstored-column work. Cached resolution also avoids executing reference-
// producing expressions twice. u64 keeps whole-sheet counts safe on wasm32.
fn resolve_count_argument<'a, 'b>(
    arg: &ArgumentHandle<'a, 'b>,
    ctx: &dyn FunctionContext<'b>,
) -> Result<(AggregateArgument<'b>, Option<u64>), ExcelError> {
    use formualizer_parse::parser::ReferenceType;

    let unbounded = match arg.resolve_reference_or_value()? {
        crate::function::FunctionResolution::Reference(
            reference @ ReferenceType::Range {
                start_row,
                end_row,
                start_col,
                end_col,
                ..
            },
        ) if start_row.is_none()
            || end_row.is_none()
            || start_col.is_none()
            || end_col.is_none() =>
        {
            Some(reference)
        }
        _ => None,
    };
    let argument = resolve_aggregate_argument(arg, ctx)?;
    if let AggregateArgument::Range(mut view) = argument {
        let (rows, cols) = view.dims();
        let mut logical_cells = rows as u64 * cols as u64;
        if let Some(mut reference) = unbounded {
            let ReferenceType::Range {
                start_row,
                end_row,
                start_col,
                end_col,
                start_row_abs,
                end_row_abs,
                start_col_abs,
                end_col_abs,
                ..
            } = &mut reference
            else {
                unreachable!()
            };
            let (r1, r2) = (start_row.unwrap_or(1), end_row.unwrap_or(1_048_576));
            let (c1, c2) = (start_col.unwrap_or(1), end_col.unwrap_or(16_384));
            let logical_rows = r1.abs_diff(r2) as u64 + 1;
            let logical_cols = c1.abs_diff(c2) as u64 + 1;
            logical_cells = logical_rows * logical_cols;
            // Use already-resolved coordinates (including shared-formula rebasing).
            let (sr, sc) = (view.start_row() as u32 + 1, view.start_col() as u32 + 1);
            let er = (sr as u64 - 1 + logical_rows).min(view.sheet().nrows as u64) as u32;
            let ec = (sc as u64 - 1 + logical_cols).min(view.sheet().columns.len() as u64) as u32;
            let physical_rows = er.saturating_sub(sr.saturating_sub(1)) as usize;
            let physical_cols = ec.saturating_sub(sc.saturating_sub(1)) as usize;
            if physical_rows > 0
                && physical_cols > 0
                && (physical_rows > rows || physical_cols > cols)
            {
                // Generic whole-axis resolution can trim to graph placements,
                // which excludes spill members beyond their anchor. Re-resolve
                // only this finite physical rectangle through the context so
                // computed/spill authority is retained. The argument expression
                // stays cached; neither the whole Excel axis nor its AST is expanded.
                *start_row = Some(sr);
                *end_row = Some(er);
                *start_col = Some(sc);
                *end_col = Some(ec);
                *start_row_abs = true;
                *end_row_abs = true;
                *start_col_abs = true;
                *end_col_abs = true;
                view = arg.with_context_cancel_token(
                    ctx.resolve_range_view(&reference, ctx.current_sheet())?,
                );
            }
        }
        if view.tail().is_some() {
            return Ok((AggregateArgument::Range(view), Some(logical_cells)));
        }
        let (rows, cols) = view.dims();
        let physical_rows =
            rows.min((view.sheet().nrows as usize).saturating_sub(view.start_row()));
        let physical_cols = cols.min(view.sheet().columns.len().saturating_sub(view.start_col()));
        return Ok((
            AggregateArgument::Range(view.sub_view(0, 0, physical_rows, physical_cols)),
            Some(logical_cells),
        ));
    }
    Ok((argument, None))
}

/// Whole-axis references retain their Excel shape even when a view only
/// covers the populated extent. This applies both to bare references and to
/// computed references (`IF`, `CHOOSE`, `OFFSET`, `INDIRECT`, ...): the
/// declared shape comes from the reference the argument resolved to, not from
/// the populated extent of its view.
pub(crate) fn criteria_range_dims(
    arg: &ArgumentHandle<'_, '_>,
    view: Option<&crate::engine::range_view::RangeView<'_>>,
) -> (usize, usize) {
    use formualizer_parse::parser::ReferenceType;

    fn declared_shape(reference: &ReferenceType) -> Option<(usize, usize)> {
        match reference {
            ReferenceType::Range {
                start_row,
                end_row,
                start_col,
                end_col,
                ..
            } => Some((
                (start_row
                    .unwrap_or(1)
                    .abs_diff(end_row.unwrap_or(1_048_576))
                    + 1) as usize,
                (start_col.unwrap_or(1).abs_diff(end_col.unwrap_or(16_384)) + 1) as usize,
            )),
            ReferenceType::Cell { .. } => Some((1, 1)),
            _ => None,
        }
    }

    let shape = match arg.bare_reference() {
        Some(reference) => declared_shape(&reference),
        // A computed reference was already resolved (and memoized) by the
        // caller's range resolution, so this reads the cached resolution and
        // does not evaluate the argument again.
        None if arg.may_return_reference() => match arg.resolve_reference_or_value() {
            Ok(crate::function::FunctionResolution::Reference(reference)) => {
                declared_shape(&reference)
            }
            _ => None,
        },
        None => None,
    };
    if let Some(shape) = shape {
        return shape;
    }
    view.map_or((1, 1), |view| view.dims())
}

fn range_or_scalar<'a, 'b>(
    arg: &ArgumentHandle<'a, 'b>,
    ctx: &dyn FunctionContext<'b>,
) -> Result<RangeOrScalar<'b>, ExcelError> {
    Ok(match resolve_aggregate_argument(arg, ctx)? {
        AggregateArgument::Range(view) => RangeOrScalar::Range(view),
        // An error value where a range belongs is the result, as in Excel: a
        // `#REF!` left by a deleted column must not read as a range that
        // matches nothing.
        AggregateArgument::Scalar(LiteralValue::Error(error))
        | AggregateArgument::ReferenceError(error) => RangeOrScalar::ReferenceError(error),
        AggregateArgument::Scalar(value) => RangeOrScalar::Scalar(value),
    })
}

// Bound additional retained masks per invocation; an over-budget mask is still
// used for the current chunk, but is not retained. Keep the row-major reduction
// order unchanged (including floating-point summation order).
const CRITERIA_MASK_MEMO_BYTES: usize = 1024 * 1024;

#[derive(Default)]
struct CriteriaMaskMemo {
    masks: rustc_hash::FxHashMap<(usize, usize), Option<std::sync::Arc<BooleanArray>>>,
    bytes: usize,
}

impl CriteriaMaskMemo {
    fn get_or_build(
        &mut self,
        key: (usize, usize),
        build: impl FnOnce() -> Option<std::sync::Arc<BooleanArray>>,
    ) -> Option<std::sync::Arc<BooleanArray>> {
        if let Some(mask) = self.masks.get(&key) {
            return mask.clone();
        }
        let mask = build();
        // Include the BooleanArray allocation and full backing buffers. The extra
        // 512 bytes conservatively cover its Arc header, two Arrow buffer owners,
        // allocator overhead, and hash buckets (including growth slack). Charge
        // unsupported predicates too, so memo metadata remains bounded.
        let bytes = mask
            .as_ref()
            .map_or(0, |m| m.get_array_memory_size())
            .saturating_add(512);
        if bytes <= CRITERIA_MASK_MEMO_BYTES.saturating_sub(self.bytes) {
            self.bytes += bytes;
            self.masks.insert(key, mask.clone());
        }
        mask
    }
}

/// The argument positions of the criteria of an `*IF`/`*IFS` call of
/// `n` arguments, or `None` when the arity is invalid (the core reports it).
fn criteria_arg_indices(n: usize, agg_type: AggregationType, multi: bool) -> Option<Vec<usize>> {
    if !multi {
        return (2..=3).contains(&n).then(|| vec![1]);
    }
    if agg_type == AggregationType::Count {
        (n >= 2 && n.is_multiple_of(2)).then(|| (1..n).step_by(2).collect())
    } else {
        (n >= 3 && (n - 1).is_multiple_of(2)).then(|| (2..n).step_by(2).collect())
    }
}

/// The shape of a criterion that lifts the call: an array (or multi-cell
/// range) of more than one element. A 1x1 array is one criterion.
fn lifting_shape(value: &LiteralValue) -> Option<(usize, usize)> {
    match value {
        LiteralValue::Array(rows) => {
            let shape = (rows.len(), rows.first().map_or(0, |r| r.len()));
            (shape.0 * shape.1 > 1).then_some(shape)
        }
        _ => None,
    }
}

/// From this many criteria elements, one pass over `COUNTIF`'s range replaces a
/// walk per element. Below it the walk wins: its vectorized number comparison
/// and shared masks cost less than a pass that reads every cell.
pub(crate) const EQUALITY_COUNTS_MIN_ELEMENTS: usize = 32;

/// The equality counts of `COUNTIF`'s range. `None` when the argument is not a
/// range or cannot be read; each element then takes the walk, which reports it.
fn count_argument_equalities<'a, 'b>(
    arg: &ArgumentHandle<'a, 'b>,
    ctx: &dyn FunctionContext<'b>,
) -> Option<EqualityCounts> {
    let (AggregateArgument::Range(view), logical_cells) = resolve_count_argument(arg, ctx).ok()?
    else {
        return None;
    };
    let mut counts = EqualityCounts::new(ctx.date_system());
    view.for_each_cell(&mut |cell| {
        counts.add(cell);
        Ok(())
    })
    .ok()?;
    let (rows, cols) = view.dims();
    let stored_cells = rows as u64 * cols as u64;
    counts.add_blanks(logical_cells.map_or(0, |cells| cells.saturating_sub(stored_cells)));
    Some(counts.sorted())
}

/// `SUMIF(S)`, `COUNTIF(S)`, `AVERAGEIF(S)`. A criterion that is an array or
/// a multi-cell range lifts the call, as in Excel: the result is an array
/// with one aggregate per criterion element (`SUMIFS(B:B, A:A, {"a","b"})`
/// is `{sum for a, sum for b}`). Several array criteria broadcast against
/// each other (a row by a column gives a grid); an element past a shorter
/// array's end is `#N/A`, which as a criterion matches nothing. Scalar
/// criteria take the single-criterion path unchanged.
fn eval_if_family<'a, 'b>(
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
    agg_type: AggregationType,
    multi: bool,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    let Some(indices) = criteria_arg_indices(args.len(), agg_type, multi) else {
        if multi {
            // A criteria range with no criterion after it (Excel refuses the
            // formula when it is entered).
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value().with_message(format!(
                    "Function expects criteria range and criterion pairs, got {} arguments",
                    args.len()
                )),
            )));
        }
        return eval_if_core(args, ctx, agg_type, multi, &[]);
    };
    let mut values = Vec::with_capacity(indices.len());
    for &i in &indices {
        values.push(args[i].value()?.into_literal());
    }
    if !values.iter().any(|v| lifting_shape(v).is_some()) {
        let preds: Vec<_> = values
            .iter()
            .map(|v| crate::args::parse_criteria_for(v, ctx.date_system()))
            .collect();
        return eval_if_core(args, ctx, agg_type, multi, &preds);
    }

    let shapes: Vec<Option<(usize, usize)>> = values.iter().map(lifting_shape).collect();
    let rows = shapes.iter().flatten().map(|s| s.0).max().unwrap_or(1);
    let cols = shapes.iter().flatten().map(|s| s.1).max().unwrap_or(1);
    if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
        rows,
        cols,
        ctx.materialized_array_cells(),
    ) {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
    }
    // Many of COUNTIF's equality criteria share one pass over the range, read
    // when the first is reached; the walk answers every other predicate.
    let use_equality_counts =
        !multi && agg_type == AggregationType::Count && rows * cols >= EQUALITY_COUNTS_MIN_ELEMENTS;
    let mut equality_counts: Option<Option<EqualityCounts>> = None;
    // One aggregate per criteria element is `elements x range` work in a
    // single call: stop between elements on cancellation, the deadline or the
    // work budget, charging each element the cells its pass reads.
    let token = ctx.cancellation_token();
    let pass_cost = args[0].range_view().map_or(1, |view| {
        let (rows, cols) = view.dims();
        (rows as u64).saturating_mul(cols as u64).max(1)
    });
    let mut out = Vec::with_capacity(rows);
    for r in 0..rows {
        let mut out_row = Vec::with_capacity(cols);
        for c in 0..cols {
            crate::engine::cancel::checkpoint(token.as_ref(), pass_cost)?;
            let preds: Vec<_> = values
                .iter()
                .zip(&shapes)
                .map(|(value, shape)| {
                    let (LiteralValue::Array(arr), Some((ar, ac))) = (value, shape) else {
                        return crate::args::parse_criteria_for(value, ctx.date_system());
                    };
                    let rr = if *ar == 1 { 0 } else { r };
                    let cc = if *ac == 1 { 0 } else { c };
                    match arr.get(rr).and_then(|row| row.get(cc)) {
                        // An error element (or one past a shorter array's
                        // end) matches nothing; the other elements still
                        // aggregate.
                        Some(LiteralValue::Error(e)) => Ok(crate::args::CriteriaPredicate::Eq(
                            LiteralValue::Error(e.clone()),
                        )),
                        Some(element) => {
                            crate::args::parse_criteria_for(element, ctx.date_system())
                        }
                        None => Ok(crate::args::CriteriaPredicate::Eq(LiteralValue::Error(
                            ExcelError::new(formualizer_common::ExcelErrorKind::Na),
                        ))),
                    }
                })
                .collect();
            let counted = match preds.as_slice() {
                [Ok(pred)] if use_equality_counts && EqualityCounts::answers(pred) => {
                    equality_counts
                        .get_or_insert_with(|| count_argument_equalities(&args[0], ctx))
                        .as_ref()
                        .and_then(|counts| counts.count(pred))
                }
                _ => None,
            };
            out_row.push(match counted {
                Some(count) => LiteralValue::Number(count as f64),
                None => match eval_if_core(args, ctx, agg_type, multi, &preds) {
                    Ok(value) => value.into_literal(),
                    Err(e) => LiteralValue::Error(e),
                },
            });
        }
        out.push(out_row);
    }
    Ok(crate::traits::CalcValue::Scalar(LiteralValue::Array(out)))
}

/// One column of a row chunk of a criteria range matched cell by cell, for a
/// criterion without a criteria mask. Rows `decided` holds (a number lane's
/// verdicts) are kept; its null rows, or every row without it, are matched.
///
/// A mask that stops at the deadline or on cancellation is reported as no
/// mask, so the walk is a stop check of its own (`poll`, shared by every
/// column of the call), a long text counting as several steps: matching a
/// text costs time in its length.
fn match_cells(
    view: &crate::engine::range_view::RangeView<'_>,
    col: usize,
    row_start: usize,
    row_len: usize,
    matcher: &CriteriaMatcher<'_>,
    decided: Option<&BooleanArray>,
    poll: &mut WorkPoll,
) -> Result<BooleanArray, ExcelError> {
    let mut mask = arrow_array::builder::BooleanBuilder::with_capacity(row_len);
    for i in 0..row_len {
        if let Some(decided) = decided
            && decided.is_valid(i)
        {
            mask.append_value(decided.value(i));
            continue;
        }
        let cell = view.get_cell(row_start + i, col);
        let weight = match &cell {
            LiteralValue::Text(text) => 1 + text.len() / 64,
            _ => 1,
        };
        poll.advance(weight as u64)?;
        mask.append_value(matcher.matches(&cell));
    }
    Ok(mask.finish())
}

/// Scan a horizontal SUMIF(S) or COUNTIF(S) in reading order, avoiding one
/// single-cell Arrow mask per column per criterion. Counts have no target.
fn sum_or_count_if_row(
    criteria: &crate::engine::range_view::RangeView<'_>,
    target: Option<&crate::engine::range_view::RangeView<'_>>,
    matches: impl Fn(usize, &LiteralValue) -> bool,
    date_system: crate::engine::DateSystem,
) -> Result<LiteralValue, ExcelError> {
    use crate::engine::{lookup_index_cache::LookupAxis, range_view::range_numeric_value};
    use std::ops::ControlFlow;

    let mut total = 0.0;
    let mut matched_error = None;
    criteria.visit_axis_values(LookupAxis::RowInView(0), &mut |col, value| {
        if matches(col, &value) {
            let Some(target) = target else {
                total += 1.0;
                return ControlFlow::Continue(());
            };
            let cell = target.get_cell(0, col);
            if let LiteralValue::Error(error) = cell {
                matched_error = Some(error);
                return ControlFlow::Break(());
            }
            if let Some(number) = range_numeric_value(&cell, date_system) {
                total += number;
            }
        }
        ControlFlow::Continue(())
    })?;
    Ok(matched_error.map_or_else(
        || super::super::utils::aggregate_result(total),
        LiteralValue::Error,
    ))
}

/// One aggregate for one predicate per criteria pair (`preds`, in argument
/// order; a criterion's parse error is reported where the walk reaches it).
fn eval_if_core<'a, 'b>(
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
    agg_type: AggregationType,
    multi: bool,
    preds: &[Result<crate::args::CriteriaPredicate, ExcelError>],
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    let date_system = ctx.date_system();
    let mut sum_view: Option<crate::engine::range_view::RangeView<'_>> = None;
    let mut explicit_dims = None;
    let mut sum_scalar: Option<LiteralValue> = None;
    let mut crit_specs = Vec::new();
    let mut logical_count_cells = None;

    macro_rules! resolve_range_or_scalar {
        ($arg:expr) => {
            match range_or_scalar($arg, ctx)? {
                RangeOrScalar::Range(view) => (Some(view), None),
                RangeOrScalar::Scalar(value) => (None, Some(value)),
                RangeOrScalar::ReferenceError(error) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
            }
        };
    }

    if !multi {
        // Single criterion: IF(range, criteria, [target_range])
        if args.len() < 2 || args.len() > 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value().with_message(format!(
                    "Function expects 2 or 3 arguments, got {}",
                    args.len()
                )),
            )));
        }
        let pred = preds.first().cloned().ok_or_else(ExcelError::new_value)??;
        let (crit_rv, crit_val) = if agg_type == AggregationType::Count {
            let (argument, logical_cells) = resolve_count_argument(&args[0], ctx)?;
            logical_count_cells = logical_cells;
            match argument {
                AggregateArgument::Range(view) => (Some(view), None),
                AggregateArgument::Scalar(LiteralValue::Error(error))
                | AggregateArgument::ReferenceError(error) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
                AggregateArgument::Scalar(value) => (None, Some(value)),
            }
        } else {
            resolve_range_or_scalar!(&args[0])
        };
        crit_specs.push((crit_rv, pred, crit_val));

        if agg_type != AggregationType::Count {
            if args.len() == 3 {
                let (view, scalar) = resolve_range_or_scalar!(&args[2]);
                if let Some(view) = view {
                    let crit_dims = crit_specs[0].0.as_ref().map(|v| v.dims()).unwrap_or((1, 1));
                    let projected = view.expand_to(crit_dims.0, crit_dims.1);
                    let (rows, cols) = view.dims();
                    if (crit_dims.0 > rows || crit_dims.1 > cols) && projected.is_sheet_backed() {
                        // Resolution already recorded the written target. A longer
                        // criteria range can extend over the formula itself. Only
                        // matching cells in that extension are live cycle edges.
                        if args[2].needs_projection_matches() {
                            explicit_dims = Some((rows, cols));
                        } else {
                            args[2].record_projection(&projected);
                        }
                    }
                    sum_view = Some(projected);
                } else {
                    sum_scalar = scalar;
                }
            } else {
                // Default target is criteria range. The cached resolution is shared
                // with the criteria side above, so the argument cannot execute again.
                (sum_view, sum_scalar) = resolve_range_or_scalar!(&args[0]);
            }
        }
    } else {
        let first_pair = usize::from(agg_type != AggregationType::Count);
        if first_pair == 1 {
            (sum_view, sum_scalar) = resolve_range_or_scalar!(&args[0]);
        }
        let mut expected =
            (first_pair == 1).then(|| criteria_range_dims(&args[0], sum_view.as_ref()));
        for (k, i) in (first_pair..args.len()).step_by(2).enumerate() {
            let (rv, val) = resolve_range_or_scalar!(&args[i]);
            // Literal scalar conditions retain their existing broadcast behavior.
            // A worksheet reference, including a single cell, has a fixed shape.
            if rv.is_some() || args[i].may_return_reference() {
                let shape = criteria_range_dims(&args[i], rv.as_ref());
                if expected.is_some_and(|expected| shape != expected) {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                        ExcelError::new_value(),
                    )));
                }
                expected = Some(shape);
            }
            let pred = preds.get(k).cloned().ok_or_else(ExcelError::new_value)??;
            crit_specs.push((rv, pred, val));
        }
    }

    if let Some((Some(criteria), first, _)) = crit_specs.first()
        && criteria.dims().0 == 1
        && criteria.dims().1 > 1
        && match agg_type {
            AggregationType::Sum => sum_view
                .as_ref()
                .is_some_and(|target| target.dims() == criteria.dims() && target.tail().is_none()),
            // Trimmed references may include implicit blank cells, counted below.
            AggregationType::Count => {
                logical_count_cells.is_none_or(|n| n == criteria.dims().1 as u64)
            }
            AggregationType::Average => false,
        }
        && crit_specs.iter().all(|(view, predicate, _)| {
            view.as_ref().is_some_and(|view| {
                view.tail().is_none()
                    && view.dims() == criteria.dims()
                    && (agg_type == AggregationType::Sum
                        || (view.is_sheet_backed()
                            && view.start_row() < view.sheet().nrows as usize))
            }) && crate::numeric_cmp::NumericCmpOp::from_predicate(predicate).is_some()
        })
    {
        // Test in argument order, reading additional ranges only for columns
        // still in contention. Date-window bounds often share the first row.
        let matches = |col, value: &LiteralValue| {
            if !criteria_match_for(first, value, date_system) {
                return false;
            }
            if let Some((_, cols)) = explicit_dims
                && col >= cols
                && let Some(target) = &sum_view
            {
                args[2].record_projection(&target.sub_view(0, col, 1, 1));
            }
            crit_specs[1..].iter().all(|(view, pred, _)| {
                let view = view.as_ref().unwrap();
                if std::ptr::eq(criteria.sheet(), view.sheet())
                    && criteria.start_row() == view.start_row()
                    && criteria.start_col() == view.start_col()
                {
                    criteria_match_for(pred, value, date_system)
                } else {
                    criteria_match_for(pred, &view.get_cell(0, col), date_system)
                }
            })
        };
        return sum_or_count_if_row(criteria, sum_view.as_ref(), matches, date_system)
            .map(crate::traits::CalcValue::Scalar);
    }

    // Determine union dimensions
    let mut dims = (1usize, 1usize);
    if let Some(ref sv) = sum_view {
        dims = sv.dims();
    }
    for (rv, _, _) in &crit_specs {
        if let Some(v) = rv {
            let vd = v.dims();
            dims.0 = dims.0.max(vd.0);
            dims.1 = dims.1.max(vd.1);
        }
    }

    // Excel SUMIF rules: if target_range is given, it expands from its top-left to match criteria range dims
    // Equal whole-axis references can have different populated extents.

    let mut total_sum = 0.0f64;
    let mut total_count = 0i64;

    // Use a driver view for chunked iteration. Prefer the default range, then upgrade
    // to any participating view with greater row coverage (such as a tailed view whose
    // synthetic tail extends beyond physically stored sheet rows).
    let effective_row_coverage = |v: &crate::engine::range_view::RangeView<'_>| -> usize {
        if v.tail().is_some() {
            v.dims().0
        } else {
            (v.sheet().nrows as usize)
                .saturating_sub(v.start_row())
                .min(v.dims().0)
        }
    };
    let mut driver = if !multi && crit_specs[0].0.is_some() {
        crit_specs[0].0.as_ref()
    } else {
        sum_view
            .as_ref()
            .or_else(|| crit_specs.iter().find_map(|(rv, _, _)| rv.as_ref()))
    };
    if let Some(mut best) = driver {
        let mut best_cov = effective_row_coverage(best);
        let mut best_tailed = best.tail().is_some();
        for candidate in sum_view
            .as_ref()
            .into_iter()
            .chain(crit_specs.iter().filter_map(|(rv, _, _)| rv.as_ref()))
        {
            let cov = effective_row_coverage(candidate);
            let tailed = candidate.tail().is_some();
            if cov > best_cov || (tailed && !best_tailed && cov == best_cov) {
                best = candidate;
                best_cov = cov;
                best_tailed = tailed;
            }
        }
        driver = Some(best);
    }

    if let Some(driver) = driver {
        let mut criteria_masks = CriteriaMaskMemo::default();
        // Criteria without a mask are matched cell by cell, with their text
        // operands folded once, when the first such column is reached.
        let matchers: Vec<std::cell::OnceCell<CriteriaMatcher<'_>>> = crit_specs
            .iter()
            .map(|_| std::cell::OnceCell::new())
            .collect();
        let mut poll = WorkPoll::new(ctx.cancellation_token());
        let mut visited_rows = 0usize;
        for bounds in driver.iter_row_chunk_bounds() {
            let (row_start, row_len) = bounds?;
            visited_rows = visited_rows.max(row_start + row_len);
            if row_len == 0 {
                continue;
            }

            // Numeric fallback lanes are materialized only if a mask is unsupported.
            // Text fallback uses get_cell, not lowered-text lanes.
            let mut crit_num_slices = vec![None; crit_specs.len()];

            let sum_slices = sum_view
                .as_ref()
                .map(|v| v.slice_numbers(row_start, row_len));

            // Preserve row positions while building each column's criteria mask.
            let mut contributions = if agg_type == AggregationType::Count {
                Vec::new()
            } else {
                // Unmatched columns share this immutable all-null lane.
                let empty = std::sync::Arc::new(Float64Array::new_null(row_len));
                vec![empty; dims.1]
            };
            let mut first_error: Option<(usize, ExcelError)> = None;
            for c in 0..dims.1 {
                let mut mask_opt: Option<BooleanArray> = None;
                let mut impossible = false;

                for (j, (_, pred, scalar_val)) in crit_specs.iter().enumerate() {
                    if crit_specs[j].0.is_none() {
                        if let Some(sv) = scalar_val {
                            if !criteria_match_for(pred, sv, date_system) {
                                impossible = true;
                                break;
                            }
                            continue;
                        }
                        if !criteria_match_for(pred, &LiteralValue::Empty, date_system) {
                            impossible = true;
                            break;
                        }
                        continue;
                    }

                    // Try cache
                    let cur_cached = if let Some(ref view) = crit_specs[j].0 {
                        criteria_masks
                            .get_or_build((j, c), || ctx.get_criteria_mask(view, c, pred))
                            .map(|m| {
                                let fill =
                                    criteria_match_for(pred, &LiteralValue::Empty, date_system);
                                let m_len = m.len();

                                // The cached mask may be shorter than the current driver's chunk
                                // (e.g., whole-column references trimmed to different used-regions).
                                // Treat out-of-bounds rows as Empty cells.
                                if row_start + row_len <= m_len {
                                    #[cfg(test)]
                                    test_hooks::inc_slice_fast();
                                    let sl = m.slice(row_start, row_len);
                                    return sl
                                        .as_any()
                                        .downcast_ref::<arrow_array::BooleanArray>()
                                        .expect("cached criteria mask slice downcast")
                                        .clone();
                                }

                                let mut bb =
                                    arrow_array::builder::BooleanBuilder::with_capacity(row_len);
                                if row_start < m_len {
                                    #[cfg(test)]
                                    test_hooks::inc_pad_partial();
                                    let take_len = row_len.min(m_len - row_start);
                                    let sl = m.slice(row_start, take_len);
                                    let ba = sl
                                        .as_any()
                                        .downcast_ref::<arrow_array::BooleanArray>()
                                        .expect("cached criteria mask slice downcast");
                                    bb.append_array(ba);
                                    bb.append_n(row_len - take_len, fill);
                                } else {
                                    #[cfg(test)]
                                    test_hooks::inc_pad_all_fill();
                                    bb.append_n(row_len, fill);
                                }

                                bb.finish()
                            })
                    } else {
                        None
                    };

                    if let Some(cm) = cur_cached {
                        mask_opt = Some(match mask_opt {
                            None => cm,
                            Some(prev) => boolean::and_kleene(&prev, &cm).unwrap(),
                        });
                        continue;
                    }

                    // Compute mask for this chunk.
                    use crate::args::CriteriaPredicate;
                    if matches!(
                        pred,
                        CriteriaPredicate::Gt(_)
                            | CriteriaPredicate::Ge(_)
                            | CriteriaPredicate::Lt(_)
                            | CriteriaPredicate::Le(_)
                            | CriteriaPredicate::Eq(LiteralValue::Number(_) | LiteralValue::Int(_))
                            | CriteriaPredicate::Ne(LiteralValue::Number(_) | LiteralValue::Int(_))
                    ) && crit_num_slices[j].is_none()
                    {
                        crit_num_slices[j] = Some(
                            crit_specs[j]
                                .0
                                .as_ref()
                                .unwrap()
                                .slice_numbers(row_start, row_len),
                        );
                    }
                    let num_col = crit_num_slices[j]
                        .as_ref()
                        .and_then(|cols| cols.get(c).and_then(|a| a.as_ref()));

                    // Ordering criteria over a number lane are vectorized: its
                    // null rows (text, blanks, booleans) never match. `=n` and
                    // `<>n` match those rows cell by cell, so numeric text
                    // equals its number. Everything else is matched cell by
                    // cell (`match_cells`). Scalar criteria were handled above.
                    let view = crit_specs[j].0.as_ref().unwrap();
                    let (numeric, fill_nulls) = match (pred, num_col) {
                        (
                            CriteriaPredicate::Gt(_)
                            | CriteriaPredicate::Ge(_)
                            | CriteriaPredicate::Lt(_)
                            | CriteriaPredicate::Le(_),
                            Some(nc),
                        ) => (
                            Some(
                                crate::numeric_cmp::eval_numeric_criteria_array(nc.as_ref(), pred)
                                    .unwrap(),
                            ),
                            false,
                        ),
                        (
                            CriteriaPredicate::Eq(LiteralValue::Number(_) | LiteralValue::Int(_))
                            | CriteriaPredicate::Ne(LiteralValue::Number(_) | LiteralValue::Int(_)),
                            Some(nc),
                        ) => (
                            Some(
                                crate::numeric_cmp::eval_numeric_criteria_array(nc.as_ref(), pred)
                                    .unwrap(),
                            ),
                            true,
                        ),
                        _ => (None, false),
                    };
                    let m = match numeric {
                        Some(m0) if !fill_nulls || m0.null_count() == 0 => m0,
                        decided => match_cells(
                            view,
                            c,
                            row_start,
                            row_len,
                            matchers[j].get_or_init(|| CriteriaMatcher::new(pred, date_system)),
                            decided.as_ref(),
                            &mut poll,
                        )?,
                    };

                    mask_opt = Some(match mask_opt {
                        None => m,
                        Some(prev) => boolean::and_kleene(&prev, &m).unwrap(),
                    });
                }

                if impossible {
                    continue;
                }

                // The numeric lane represents both text and errors as null.
                // Inspect only selected non-numeric cells, preserving reading
                // order across columns when more than one contains an error.
                let target_col = sum_slices
                    .as_ref()
                    .and_then(|cols| cols.get(c).and_then(|a| a.as_ref()));
                let selected = |i| {
                    mask_opt
                        .as_ref()
                        .is_none_or(|m| m.is_valid(i) && m.value(i))
                };
                if let Some(target) = &sum_view {
                    if let Some((rows, cols)) = explicit_dims {
                        // Reuse the reduction's mask, including its null handling.
                        // Coalesce contiguous selections to avoid one edge query per cell.
                        let start = if c < cols {
                            rows.saturating_sub(row_start)
                        } else {
                            0
                        };
                        let mut run = None;
                        // The sentinel at row_len closes a trailing run.
                        for i in start..=row_len {
                            if i < row_len {
                                poll.tick()?;
                            }
                            if i < row_len && selected(i) {
                                run.get_or_insert(i);
                            } else if let Some(first) = run.take() {
                                args[2].record_projection(&target.sub_view(
                                    row_start + first,
                                    c,
                                    i - first,
                                    1,
                                ));
                            }
                        }
                    }
                    if target_col.is_none_or(|lane| lane.null_count() > 0) {
                        let limit = first_error.as_ref().map_or(row_len, |(row, _)| *row);
                        for i in 0..limit {
                            if selected(i)
                                && target_col.is_none_or(|lane| i >= lane.len() || lane.is_null(i))
                                && let LiteralValue::Error(e) = target.get_cell(row_start + i, c)
                            {
                                first_error = Some((i, e));
                                break;
                            }
                        }
                    }
                } else if let Some(LiteralValue::Error(error)) = &sum_scalar
                    && (0..row_len).any(selected)
                {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                        error.clone(),
                    )));
                }

                match mask_opt {
                    Some(mask) => {
                        if agg_type == AggregationType::Count {
                            total_count += mask.true_count() as i64;
                        } else {
                            if let Some(tc) = target_col {
                                // Filtering only changes validity. Keep the target's
                                // numeric buffer, including its original row positions.
                                let matches = arrow_buffer::NullBuffer::new(mask.values().clone());
                                let valid = arrow_buffer::NullBuffer::union_many([
                                    Some(&matches),
                                    mask.nulls(),
                                    tc.nulls(),
                                ]);
                                let selected = Float64Array::new(tc.values().clone(), valid);
                                total_count += (selected.len() - selected.null_count()) as i64;
                                if let Some(slot) = contributions.get_mut(c) {
                                    *slot = std::sync::Arc::new(selected);
                                }
                            } else if let Some(ref s) = sum_scalar
                                && let Ok(n) = coerce_num(s)
                            {
                                let count = mask.true_count() as i64;
                                if let Some(slot) = contributions.get_mut(c) {
                                    *slot = std::sync::Arc::new(Float64Array::from_iter(
                                        (0..row_len).map(|i| {
                                            (mask.is_valid(i) && mask.value(i)).then_some(n)
                                        }),
                                    ));
                                }
                                total_count += count;
                            }
                        }
                    }
                    None => {
                        // No masks: everything matches
                        if agg_type == AggregationType::Count {
                            total_count += row_len as i64;
                        } else {
                            if let Some(tc) = target_col {
                                if let Some(slot) = contributions.get_mut(c) {
                                    *slot = tc.clone();
                                }
                                total_count += tc.len() as i64 - tc.null_count() as i64;
                            } else if let Some(ref s) = sum_scalar
                                && let Ok(n) = coerce_num(s)
                            {
                                if let Some(slot) = contributions.get_mut(c) {
                                    *slot =
                                        std::sync::Arc::new(Float64Array::from(vec![n; row_len]));
                                }
                                total_count += row_len as i64;
                            }
                        }
                    }
                }
            }
            if let Some((_, error)) = first_error {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
            }
            super::aggregate::add_number_columns(&mut total_sum, &contributions);
        }
        // COUNTIF's logical range can extend beyond physically stored rows.
        // Every cell in that tail is Empty: account for it arithmetically,
        // without allocating masks or iterating a million empty cells.
        if !multi
            && agg_type == AggregationType::Count
            && criteria_match_for(&crit_specs[0].1, &LiteralValue::Empty, date_system)
        {
            let logical_cells = logical_count_cells.unwrap_or(dims.0 as u64 * dims.1 as u64);
            total_count += logical_cells.saturating_sub(visited_rows as u64 * dims.1 as u64) as i64;
        }
    } else {
        // Scalar driver fallback
        let mut all_match = true;
        for (_, pred, scalar_val) in &crit_specs {
            let val = scalar_val.as_ref().unwrap_or(&LiteralValue::Empty);
            if !criteria_match_for(pred, val, date_system) {
                all_match = false;
                break;
            }
        }
        if all_match {
            if agg_type == AggregationType::Count {
                total_count = (dims.0 * dims.1) as i64;
            } else if let Some(LiteralValue::Error(error)) = sum_scalar {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
            } else if let Some(ref s) = sum_scalar
                && let Ok(n) = coerce_num(s)
            {
                for _ in 0..dims.0 * dims.1 {
                    total_sum += n;
                }
                total_count = (dims.0 * dims.1) as i64;
            }
        }
    }

    match agg_type {
        AggregationType::Sum => Ok(crate::traits::CalcValue::Scalar(
            super::super::utils::aggregate_result(total_sum),
        )),
        // Counts cannot overflow to non-finite; keep them branch-free.
        AggregationType::Count => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(
            total_count as f64,
        ))),
        AggregationType::Average => {
            if total_count == 0 {
                Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_div(),
                )))
            } else {
                Ok(crate::traits::CalcValue::Scalar(
                    super::super::utils::aggregate_result(total_sum / total_count as f64),
                ))
            }
        }
    }
}

/* ─────────────────────────── AVERAGEIF() ──────────────────────────── */
#[derive(Debug)]
pub struct AverageIfFn;
/// Returns the average of cells that satisfy a single criterion.
///
/// `AVERAGEIF` tests each cell in `range`, then averages matching values from `average_range`
/// (or from `range` when `average_range` is omitted).
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date or number (`=3` counts the text "3"); `<>` counts every text cell and ordering criteria skip it.
/// - Criteria support comparison operators and wildcard text patterns.
/// - Non-numeric values in the averaged cells are ignored.
/// - If no cells match, `AVERAGEIF` returns `#DIV/0!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Average values greater than a threshold"
/// grid:
///   A1: 10
///   A2: 25
///   A3: 40
/// formula: "=AVERAGEIF(A1:A3, \">20\")"
/// expected: 32.5
/// ```
///
/// ```yaml,sandbox
/// title: "Average one range using criteria from another"
/// grid:
///   A1: "East"
///   A2: "West"
///   A3: "East"
///   B1: 10
///   B2: 40
///   B3: 20
/// formula: "=AVERAGEIF(A1:A3, \"East\", B1:B3)"
/// expected: 15
/// ```
///
/// ```yaml,sandbox
/// title: "No matches returns divide-by-zero"
/// formula: "=AVERAGEIF({1,2,3}, \">5\")"
/// expected: "#DIV/0!"
/// ```
///
/// ```yaml,docs
/// related:
///   - AVERAGE
///   - AVERAGEIFS
///   - SUMIF
///   - COUNTIF
/// faq:
///   - q: "When does AVERAGEIF return #DIV/0!?"
///     a: "It returns #DIV/0! when no matching cells contribute numeric values."
///   - q: "If average_range is omitted, what gets averaged?"
///     a: "The function averages matching numeric cells from the criteria range itself."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: AVERAGEIF
/// Type: AverageIfFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: AVERAGEIF(arg1: any@range, arg2: any@scalar, arg3?...: any@range)
/// Arg schema: arg1{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, WINDOWED, STREAM_OK, PARALLEL_ARGS, PARALLEL_CHUNKS
/// [formualizer-docgen:schema:end]
impl Function for AverageIfFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::CriteriaAggregate)
    }
    func_caps!(
        PURE,
        REDUCTION,
        WINDOWED,
        STREAM_OK,
        PARALLEL_ARGS,
        PARALLEL_CHUNKS
    );
    fn name(&self) -> &'static str {
        "AVERAGEIF"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn variadic(&self) -> bool {
        true
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::criteria_aggregation(
            arity,
            FunctionArityRule::OneOf(&[2, 3]),
            CriteriaValueRange::Optional {
                provided_index: 2,
                fallback_criteria_range_index: 0,
            },
            0,
        )
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &PROJECTED_ARGS[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_if_family(args, ctx, AggregationType::Average, false)
    }
}

/* ─────────────────────────── SUMIF() ──────────────────────────── */
#[derive(Debug)]
pub struct SumIfFn;
/// Adds values that satisfy a single criterion.
///
/// `SUMIF` evaluates each cell in `range` against `criteria`, then sums corresponding values.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date or number (`=3` counts the text "3"); `<>` counts every text cell and ordering criteria skip it.
/// - If `sum_range` is omitted, matching cells from `range` are summed.
/// - Criteria support operators like `">10"` and wildcard text patterns.
/// - Cells that do not coerce to numbers in the sum target contribute `0`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Sum values above a threshold"
/// grid:
///   A1: 5
///   A2: 15
///   A3: 25
/// formula: "=SUMIF(A1:A3, \">10\")"
/// expected: 40
/// ```
///
/// ```yaml,sandbox
/// title: "Use separate sum range"
/// grid:
///   A1: "East"
///   A2: "West"
///   A3: "East"
///   B1: 10
///   B2: 40
///   B3: 20
/// formula: "=SUMIF(A1:A3, \"East\", B1:B3)"
/// expected: 30
/// ```
///
/// ```yaml,sandbox
/// title: "Wildcard criteria"
/// formula: "=SUMIF({\"apple\",\"pear\",\"apricot\"}, \"ap*\", {2,3,5})"
/// expected: 7
/// ```
///
/// ```yaml,docs
/// related:
///   - SUM
///   - SUMIFS
///   - COUNTIF
///   - AVERAGEIF
/// faq:
///   - q: "What happens when matching cells are non-numeric in SUMIF?"
///     a: "They contribute 0 to the sum target after coercion logic."
///   - q: "Can SUMIF use wildcard criteria like * and ??"
///     a: "Yes. Text criteria support wildcard matching semantics."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: SUMIF
/// Type: SumIfFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: SUMIF(arg1: any@range, arg2: any@scalar, arg3?...: any@range)
/// Arg schema: arg1{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, WINDOWED, STREAM_OK, PARALLEL_ARGS, PARALLEL_CHUNKS
/// [formualizer-docgen:schema:end]
impl Function for SumIfFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::CriteriaAggregate)
    }
    func_caps!(
        PURE,
        REDUCTION,
        WINDOWED,
        STREAM_OK,
        PARALLEL_ARGS,
        PARALLEL_CHUNKS
    );
    fn name(&self) -> &'static str {
        "SUMIF"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn variadic(&self) -> bool {
        true
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::criteria_aggregation(
            arity,
            FunctionArityRule::OneOf(&[2, 3]),
            CriteriaValueRange::Optional {
                provided_index: 2,
                fallback_criteria_range_index: 0,
            },
            0,
        )
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &PROJECTED_ARGS[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_if_family(args, ctx, AggregationType::Sum, false)
    }
}

/* ─────────────────────────── COUNTIF() ──────────────────────────── */
#[derive(Debug)]
pub struct CountIfFn;
/// Counts cells in a range that satisfy a single criterion.
///
/// `COUNTIF` evaluates each candidate cell against one criteria expression.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date or number (`=3` counts the text "3"); `<>` counts every text cell and ordering criteria skip it.
/// - Criteria support numeric comparisons and wildcard text matching.
/// - Matching is case-insensitive for text criteria.
/// - Non-matching or blank cells are not counted.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Count numbers greater than 10"
/// grid:
///   A1: 5
///   A2: 15
///   A3: 22
/// formula: "=COUNTIF(A1:A3, \">10\")"
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Count text with wildcard"
/// formula: "=COUNTIF({\"alpha\",\"beta\",\"alphabet\"}, \"al*\")"
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Exact-match criterion"
/// formula: "=COUNTIF({1,2,2,3}, \"=2\")"
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Date criterion matches date text"
/// grid:
///   A1: "10/26/1999"
///   A2: "1999-10-27"
///   A3: 36459
/// formula: "=COUNTIF(A1:A3, \"10/26/1999\")"
/// expected: 2
/// ```
///
/// ```yaml,docs
/// related:
///   - COUNTIFS
///   - COUNTA
///   - COUNTBLANK
///   - SUMIF
/// faq:
///   - q: "Is COUNTIF text matching case-sensitive?"
///     a: "No. Text criteria matching is case-insensitive."
///   - q: "Can COUNTIF evaluate wildcard criteria?"
///     a: "Yes. Criteria expressions support wildcard patterns for text."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: COUNTIF
/// Type: CountIfFn
/// Min args: 2
/// Max args: 1
/// Variadic: false
/// Signature: COUNTIF(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, WINDOWED, STREAM_OK, PARALLEL_ARGS, PARALLEL_CHUNKS
/// [formualizer-docgen:schema:end]
impl Function for CountIfFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::CriteriaAggregate)
    }
    func_caps!(
        PURE,
        REDUCTION,
        WINDOWED,
        STREAM_OK,
        PARALLEL_ARGS,
        PARALLEL_CHUNKS
    );
    fn name(&self) -> &'static str {
        "COUNTIF"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn variadic(&self) -> bool {
        false
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::criteria_aggregation(
            arity,
            FunctionArityRule::Exactly(2),
            CriteriaValueRange::None,
            0,
        )
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_if_family(args, ctx, AggregationType::Count, false)
    }
}

/* ─────────────────────────── SUMIFS() ──────────────────────────── */
#[derive(Debug)]
pub struct SumIfsFn; // SUMIFS(sum_range, criteria_range1, criteria1, ...)
/// Adds values that satisfy multiple criteria.
///
/// `SUMIFS` applies all criteria pairs with logical AND and sums the matching cells.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date or number (`=3` counts the text "3"); `<>` counts every text cell and ordering criteria skip it.
/// - The first argument is always the sum target range.
/// - Criteria are supplied in `(criteria_range, criteria)` pairs.
/// - The target and criteria ranges must have the same dimensions.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Sum with two conditions"
/// grid:
///   A1: "East"
///   A2: "East"
///   A3: "West"
///   B1: 2024
///   B2: 2025
///   B3: 2025
///   C1: 10
///   C2: 20
///   C3: 30
/// formula: "=SUMIFS(C1:C3, A1:A3, \"East\", B1:B3, \">=2025\")"
/// expected: 20
/// ```
///
/// ```yaml,sandbox
/// title: "Numeric criteria on single range"
/// formula: "=SUMIFS({5,10,20,30}, {1,2,3,4}, \">=2\", {1,2,3,4}, \"<=3\")"
/// expected: 30
/// ```
///
/// ```yaml,sandbox
/// title: "No matching rows yields zero"
/// formula: "=SUMIFS({10,20}, {\"A\",\"B\"}, \"C\")"
/// expected: 0
/// ```
///
/// ```yaml,docs
/// related:
///   - SUMIF
///   - COUNTIFS
///   - AVERAGEIFS
///   - SUMPRODUCT
/// faq:
///   - q: "How are multiple SUMIFS criteria combined?"
///     a: "All criteria pairs are applied with logical AND; every condition must match."
///   - q: "What if criteria range sizes differ?"
///     a: "SUMIFS returns `#VALUE!` when range dimensions differ."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: SUMIFS
/// Type: SumIfsFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: SUMIFS(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, WINDOWED, STREAM_OK, PARALLEL_ARGS, PARALLEL_CHUNKS
/// [formualizer-docgen:schema:end]
impl Function for SumIfsFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::CriteriaAggregate)
    }
    func_caps!(
        PURE,
        REDUCTION,
        WINDOWED,
        STREAM_OK,
        PARALLEL_ARGS,
        PARALLEL_CHUNKS
    );
    fn name(&self) -> &'static str {
        "SUMIFS"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::criteria_aggregation(
            arity,
            FunctionArityRule::OddAtLeast(3),
            CriteriaValueRange::Fixed(0),
            1,
        )
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_if_family(args, ctx, AggregationType::Sum, true)
    }
}

/* ─────────────────────────── COUNTIFS() ──────────────────────────── */
#[derive(Debug)]
pub struct CountIfsFn; // COUNTIFS(criteria_range1, criteria1, ...)
/// Counts cells that satisfy all supplied criteria pairs.
///
/// `COUNTIFS` applies each `(criteria_range, criteria)` pair and counts rows where all tests pass.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date or number (`=3` counts the text "3"); `<>` counts every text cell and ordering criteria skip it.
/// - Requires one or more criteria pairs.
/// - Criteria support operators and wildcard matching.
/// - A row contributes to the result only when every criterion evaluates true.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Count rows matching two filters"
/// grid:
///   A1: "East"
///   A2: "East"
///   A3: "West"
///   B1: 12
///   B2: 8
///   B3: 15
/// formula: "=COUNTIFS(A1:A3, \"East\", B1:B3, \">=10\")"
/// expected: 1
/// ```
///
/// ```yaml,sandbox
/// title: "Wildcard text matching"
/// formula: "=COUNTIFS({\"apple\",\"pear\",\"apricot\"}, \"ap*\")"
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "No rows meeting all criteria"
/// formula: "=COUNTIFS({1,2,3}, \">5\", {\"a\",\"b\",\"c\"}, \"a\")"
/// expected: 0
/// ```
///
/// ```yaml,docs
/// related:
///   - COUNTIF
///   - SUMIFS
///   - AVERAGEIFS
///   - FILTER
/// faq:
///   - q: "Why can COUNTIFS return 0 even when one criterion matches rows?"
///     a: "Each row must satisfy every criterion pair; partial matches are excluded."
///   - q: "Does COUNTIFS require at least one criteria pair?"
///     a: "Yes. It expects arguments in (range, criteria) pairs."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: COUNTIFS
/// Type: CountIfsFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: COUNTIFS(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, WINDOWED, STREAM_OK, PARALLEL_ARGS, PARALLEL_CHUNKS
/// [formualizer-docgen:schema:end]
impl Function for CountIfsFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::CriteriaAggregate)
    }
    func_caps!(
        PURE,
        REDUCTION,
        WINDOWED,
        STREAM_OK,
        PARALLEL_ARGS,
        PARALLEL_CHUNKS
    );
    fn name(&self) -> &'static str {
        "COUNTIFS"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn variadic(&self) -> bool {
        true
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::criteria_aggregation(
            arity,
            FunctionArityRule::EvenAtLeast(2),
            CriteriaValueRange::None,
            0,
        )
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_if_family(args, ctx, AggregationType::Count, true)
    }
}

/* ─────────────────────────── AVERAGEIFS() (moved) ──────────────────────────── */
#[derive(Debug)]
pub struct AverageIfsFn;
/// Returns the average of cells that satisfy multiple criteria.
///
/// `AVERAGEIFS` filters by all criteria pairs, then averages matching numeric values.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date or number (`=3` counts the text "3"); `<>` counts every text cell and ordering criteria skip it.
/// - The first argument is the average target range.
/// - Criteria are supplied in `(criteria_range, criteria)` pairs.
/// - If no numeric cells match, the function returns `#DIV/0!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Average with two criteria"
/// grid:
///   A1: "East"
///   A2: "East"
///   A3: "West"
///   B1: 2025
///   B2: 2024
///   B3: 2025
///   C1: 10
///   C2: 40
///   C3: 30
/// formula: "=AVERAGEIFS(C1:C3, A1:A3, \"East\", B1:B3, \">=2025\")"
/// expected: 10
/// ```
///
/// ```yaml,sandbox
/// title: "Average over inline arrays"
/// formula: "=AVERAGEIFS({10,20,30}, {1,2,3}, \">=2\")"
/// expected: 25
/// ```
///
/// ```yaml,sandbox
/// title: "No matches returns divide-by-zero"
/// formula: "=AVERAGEIFS({10,20}, {\"A\",\"B\"}, \"C\")"
/// expected: "#DIV/0!"
/// ```
///
/// ```yaml,docs
/// related:
///   - AVERAGEIF
///   - AVERAGE
///   - SUMIFS
///   - COUNTIFS
/// faq:
///   - q: "When does AVERAGEIFS return #DIV/0!?"
///     a: "It returns #DIV/0! when no matching numeric cells are available to average."
///   - q: "Do non-numeric matched cells count in the average?"
///     a: "No. Only numeric target cells contribute to sum and count."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: AVERAGEIFS
/// Type: AverageIfsFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: AVERAGEIFS(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, WINDOWED, STREAM_OK, PARALLEL_ARGS, PARALLEL_CHUNKS
/// [formualizer-docgen:schema:end]
impl Function for AverageIfsFn {
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::CriteriaAggregate)
    }
    func_caps!(
        PURE,
        REDUCTION,
        WINDOWED,
        STREAM_OK,
        PARALLEL_ARGS,
        PARALLEL_CHUNKS
    );
    fn name(&self) -> &'static str {
        "AVERAGEIFS"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::criteria_aggregation(
            arity,
            FunctionArityRule::OddAtLeast(3),
            CriteriaValueRange::Fixed(0),
            1,
        )
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_if_family(args, ctx, AggregationType::Average, true)
    }
}

/* ─────────────────────────── COUNTA() ──────────────────────────── */
#[derive(Debug)]
pub struct CountAFn; // counts non-empty (including empty text "")
/// Counts non-empty cells and scalar arguments.
///
/// `COUNTA` counts any value except true empty cells.
///
/// # Remarks
/// - Numbers, text, booleans, and errors all count.
/// - Empty string values (`""`) are counted as non-empty.
/// - Truly empty cells are the only values excluded.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Count mixed populated values"
/// formula: "=COUNTA(1, \"x\", TRUE, \"\")"
/// expected: 4
/// ```
///
/// ```yaml,sandbox
/// title: "Range count excludes only true blanks"
/// grid:
///   A1: 10
///   A2: ""
/// formula: "=COUNTA(A1:A3)"
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Errors are counted"
/// formula: "=COUNTA(1/0, 5)"
/// expected: 2
/// ```
///
/// ```yaml,docs
/// related:
///   - COUNT
///   - COUNTBLANK
///   - COUNTIF
/// faq:
///   - q: "Does COUNTA count empty-string results like \"\"?"
///     a: "Yes. Empty text is counted as non-empty by COUNTA."
///   - q: "Are error values counted?"
///     a: "Yes. Errors are considered populated values and increase the count."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: COUNTA
/// Type: CountAFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: COUNTA(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION
/// [formualizer-docgen:schema:end]
impl Function for CountAFn {
    func_caps!(PURE, REDUCTION);
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::CountA)
    }
    fn name(&self) -> &'static str {
        "COUNTA"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::static_reduction(arity, self.min_args())
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let mut cnt = 0i64;
        for a in args {
            match resolve_aggregate_argument(a, ctx)? {
                AggregateArgument::Range(view) => {
                    let core = view.core_sub_view();
                    for res in core.type_tags_slices() {
                        let (_, _, tag_cols) = res?;
                        for col in tag_cols {
                            for i in 0..col.len() {
                                if col.value(i) != crate::arrow_store::TypeTag::Empty as u8 {
                                    cnt += 1;
                                }
                            }
                        }
                    }
                    view.for_each_tail_entry(|val, cell_count| {
                        if !matches!(val, LiteralValue::Empty) {
                            cnt += cell_count as i64;
                        }
                        Ok(())
                    })?;
                }
                AggregateArgument::ReferenceError(error) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
                AggregateArgument::Scalar(v) => {
                    if !matches!(v, LiteralValue::Empty) {
                        cnt += 1;
                    }
                }
            }
        }
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(
            cnt as f64,
        )))
    }
}

/* ─────────────────────────── COUNTBLANK() ──────────────────────────── */
#[derive(Debug)]
pub struct CountBlankFn; // counts truly empty cells and empty text
/// Counts blank cells, including empty-string text results.
///
/// `COUNTBLANK` treats both true empty cells and `""` text values as blank.
///
/// # Remarks
/// - Empty-string text values are counted.
/// - Numbers, booleans, and non-empty text are not counted.
/// - Supports scalar arguments and ranges.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Count blanks in a range"
/// grid:
///   A1: 10
///   A2: ""
/// formula: "=COUNTBLANK(A1:A3)"
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Scalar empty-string counts as blank"
/// formula: "=COUNTBLANK(\"\", 5)"
/// expected: 1
/// ```
///
/// ```yaml,sandbox
/// title: "Non-empty values are excluded"
/// formula: "=COUNTBLANK(1, \"x\", TRUE)"
/// expected: 0
/// ```
///
/// ```yaml,docs
/// related:
///   - COUNTA
///   - COUNT
///   - COUNTIF
/// faq:
///   - q: "Does COUNTBLANK include cells that contain \"\"?"
///     a: "Yes. Empty-string text values are treated as blank for COUNTBLANK."
///   - q: "Are numeric zeros considered blank?"
///     a: "No. Zero is a numeric value, so it is not counted as blank."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: COUNTBLANK
/// Type: CountBlankFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: COUNTBLANK(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION
/// [formualizer-docgen:schema:end]
impl Function for CountBlankFn {
    func_caps!(PURE, REDUCTION);
    fn name(&self) -> &'static str {
        "COUNTBLANK"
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
        let mut cnt = 0i64;
        for a in args {
            let (argument, logical_cells) = resolve_count_argument(a, ctx)?;
            match argument {
                AggregateArgument::Range(view) => {
                    if view.tail().is_some() {
                        let core = view.core_sub_view();
                        let mut tag_it = core.type_tags_slices();
                        let mut text_it = core.text_slices();
                        while let (Some(tag_res), Some(text_res)) = (tag_it.next(), text_it.next())
                        {
                            let (_, _, tag_cols) = tag_res?;
                            let (_, _, text_cols) = text_res?;
                            for (tc, xc) in tag_cols.into_iter().zip(text_cols) {
                                let text_arr = xc
                                    .as_any()
                                    .downcast_ref::<arrow_array::StringArray>()
                                    .unwrap();
                                for i in 0..tc.len() {
                                    let is_blank = tc.value(i)
                                        == crate::arrow_store::TypeTag::Empty as u8
                                        || (tc.value(i) == crate::arrow_store::TypeTag::Text as u8
                                            && !text_arr.is_null(i)
                                            && text_arr.value(i).is_empty());
                                    if is_blank {
                                        cnt += 1;
                                    }
                                }
                            }
                        }
                        view.for_each_tail_entry(|val, cell_count| {
                            let is_blank = matches!(val, LiteralValue::Empty)
                                || matches!(val, LiteralValue::Text(s) if s.is_empty());
                            if is_blank {
                                cnt += cell_count as i64;
                            }
                            Ok(())
                        })?;
                    } else {
                        let mut tag_it = view.type_tags_slices();
                        let mut text_it = view.text_slices();
                        let mut visited_cells = 0u64;

                        while let (Some(tag_res), Some(text_res)) = (tag_it.next(), text_it.next())
                        {
                            let (_, _, tag_cols) = tag_res?;
                            let (_, _, text_cols) = text_res?;

                            for (tc, xc) in tag_cols.into_iter().zip(text_cols) {
                                visited_cells += tc.len() as u64;
                                let text_arr = xc
                                    .as_any()
                                    .downcast_ref::<arrow_array::StringArray>()
                                    .unwrap();
                                for i in 0..tc.len() {
                                    let is_blank = tc.value(i)
                                        == crate::arrow_store::TypeTag::Empty as u8
                                        || (tc.value(i) == crate::arrow_store::TypeTag::Text as u8
                                            && !text_arr.is_null(i)
                                            && text_arr.value(i).is_empty());
                                    if is_blank {
                                        cnt += 1;
                                    }
                                }
                            }
                        }
                        let (rows, cols) = view.dims();
                        cnt += logical_cells
                            .unwrap_or(rows as u64 * cols as u64)
                            .saturating_sub(visited_cells) as i64;
                    }
                }
                AggregateArgument::ReferenceError(error) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
                AggregateArgument::Scalar(v) => match v {
                    LiteralValue::Empty => cnt += 1,
                    LiteralValue::Text(s) if s.is_empty() => cnt += 1,
                    _ => {}
                },
            }
        }
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(
            cnt as f64,
        )))
    }
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(SumIfFn));
    crate::function_registry::register_builtin(Arc::new(CountIfFn));
    crate::function_registry::register_builtin(Arc::new(AverageIfFn));
    crate::function_registry::register_builtin(Arc::new(SumIfsFn));
    crate::function_registry::register_builtin(Arc::new(CountIfsFn));
    crate::function_registry::register_builtin(Arc::new(AverageIfsFn));
    crate::function_registry::register_builtin(Arc::new(CountAFn));
    crate::function_registry::register_builtin(Arc::new(CountBlankFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_common::LiteralValue;
    use formualizer_parse::parser::{ASTNode, ASTNodeType};
    #[test]
    fn expanded_count_view_keeps_argument_cancellation() {
        use crate::engine::{CancelToken, Engine, EvalConfig};
        use crate::traits::CalcValue;
        use formualizer_common::ExcelErrorKind;
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        #[derive(Debug)]
        struct Probe(Arc<AtomicBool>);
        impl Function for Probe {
            func_caps!(PURE, REDUCTION, WINDOWED, STREAM_OK);
            fn arg_schema(&self) -> &'static [ArgSchema] {
                &ARG_ANY_ONE[..]
            }
            fn name(&self) -> &'static str {
                "COUNT_EXPANSION_CANCEL_PROBE"
            }
            fn eval<'a, 'b, 'c>(
                &self,
                args: &'c [ArgumentHandle<'a, 'b>],
                ctx: &dyn FunctionContext<'b>,
            ) -> Result<CalcValue<'b>, ExcelError> {
                let AggregateArgument::Range(original) = resolve_aggregate_argument(&args[0], ctx)?
                else {
                    panic!("expected original range");
                };
                // Legacy resolves Data!C:C to the anchor row only (10): its
                // plan-time range probe caches the used extent before the
                // spill commits. The authority probes nothing at plan time,
                // so the committed spill child (row 11) is visible
                // (reclassified; see dynamic_freshness.rs
                // `open_column_reader_sees_spill_committed_earlier_in_pass`).
                let rows = if true { 11 } else { 10 };
                assert_eq!(
                    original.dims(),
                    (rows, 1),
                    "probe must take the expansion branch"
                );
                let (AggregateArgument::Range(view), logical) =
                    resolve_count_argument(&args[0], ctx)?
                else {
                    panic!("expected an expanded count view");
                };
                assert_eq!(view.dims(), (11, 1));
                assert_eq!(logical, Some(1_048_576));
                ctx.cancellation_token()
                    .expect("active request token")
                    .cancel();
                let cancelled = matches!(view.iter_row_chunks().next(), Some(Err(error)) if error.kind == ExcelErrorKind::Cancelled);
                self.0.store(cancelled, Ordering::SeqCst);
                Ok(CalcValue::Scalar(LiteralValue::Boolean(cancelled)))
            }
        }
        let observed = Arc::new(AtomicBool::new(false));
        let workbook = TestWorkbook::new().with_function(Arc::new(Probe(Arc::clone(&observed))));
        let mut engine = Engine::new(workbook, EvalConfig::default());
        engine
            .set_cell_formula(
                "Data",
                10,
                3,
                formualizer_parse::parser::parse("=SEQUENCE(2,3)").unwrap(),
            )
            .unwrap();
        engine
            .set_cell_formula(
                "Results",
                1,
                1,
                formualizer_parse::parser::parse("=COUNT_EXPANSION_CANCEL_PROBE(Data!C:C)")
                    .unwrap(),
            )
            .unwrap();
        let result = engine.evaluate_all_cancellable(CancelToken::new());
        assert!(result.is_ok() || result.unwrap_err().kind == ExcelErrorKind::Cancelled);
        assert!(
            observed.load(Ordering::SeqCst),
            "expanded iteration must retain the argument's cancellation token, not just rely on a later engine checkpoint"
        );
    }

    /// `criteria_range_dims` takes the declared Excel shape from the reference
    /// a computed argument (`IF`, `CHOOSE`, `OFFSET`, `INDIRECT`) resolved to,
    /// not from its populated extent, so whole-column computed ranges match
    /// whole-column criteria ranges in every criteria aggregate.
    #[test]
    fn computed_whole_column_ranges_keep_their_declared_shape() {
        use crate::engine::{Engine, EvalConfig};
        use formualizer_common::ExcelErrorKind;

        for family_execution in [true, false] {
            let mut engine = Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    family_execution,
                    ..EvalConfig::default()
                },
            );
            let keys = ["a", "b", "a", "c", "a"];
            for (i, key) in keys.iter().enumerate() {
                let row = i as u32 + 1;
                engine
                    .set_cell_value("Sheet1", row, 1, LiteralValue::Text((*key).into()))
                    .unwrap();
                // T = 1..5; U = 10..50.
                engine
                    .set_cell_value("Sheet1", row, 20, LiteralValue::Number(row as f64))
                    .unwrap();
                engine
                    .set_cell_value("Sheet1", row, 21, LiteralValue::Number(10.0 * row as f64))
                    .unwrap();
            }
            let number = |n: f64| Ok(LiteralValue::Number(n));
            let value_error = || Err(ExcelErrorKind::Value);
            let cases: Vec<(&str, Result<LiteralValue, ExcelErrorKind>)> = vec![
                (r#"=SUMIFS(IF(TRUE,$T:$T,$U:$U),$A:$A,"a")"#, number(9.0)),
                (r#"=SUMIFS(IF(FALSE,$T:$T,$U:$U),$A:$A,"a")"#, number(90.0)),
                (r#"=SUMIFS(CHOOSE(2,$T:$T,$U:$U),$A:$A,"a")"#, number(90.0)),
                // OFFSET clamps a whole-axis base to the used region before
                // offsetting, so it always yields a bounded reference; its
                // declared shape is still the resolved reference's shape.
                (
                    r#"=SUMIFS(OFFSET($T$1:$T$5,0,1),$A$1:$A$5,"a")"#,
                    number(90.0),
                ),
                (r#"=SUMIFS(INDIRECT("T:T"),$A:$A,"a")"#, number(9.0)),
                (r#"=SUMIFS($T:$T,IF(TRUE,$A:$A,$B:$B),"a")"#, number(9.0)),
                (
                    r#"=AVERAGEIFS(IF(TRUE,$T:$T,$U:$U),$A:$A,"a")"#,
                    number(3.0),
                ),
                (
                    r#"=AVERAGEIFS(CHOOSE(2,$T:$T,$U:$U),$A:$A,"a")"#,
                    number(30.0),
                ),
                (r#"=MAXIFS(CHOOSE(1,$T:$T,$U:$U),$A:$A,"a")"#, number(5.0)),
                (
                    r#"=MAXIFS(OFFSET($T$1:$T$5,0,1),$A$1:$A$5,"a")"#,
                    number(50.0),
                ),
                (r#"=MINIFS(INDIRECT("U:U"),$A:$A,"a")"#, number(10.0)),
                (
                    r#"=COUNTIFS(INDIRECT("A:A"),"a",INDIRECT("T:T"),">2")"#,
                    number(2.0),
                ),
                (r#"=MINIFS(IF(TRUE,$T:$T,$U:$U),$A:$A,"a")"#, number(1.0)),
                (
                    r#"=COUNTIFS($A:$A,"a",IF(TRUE,$T:$T,$U:$U),">2")"#,
                    number(2.0),
                ),
                (
                    r#"=COUNTIFS(OFFSET($A$1:$A$5,0,0),"a",$T$1:$T$5,">2")"#,
                    number(2.0),
                ),
                (
                    r#"=COUNTIFS($A:$A,"a",CHOOSE(2,$T:$T,$U:$U),">20")"#,
                    number(2.0),
                ),
                // Controls: bounded computed ranges still use their own shape.
                (
                    r#"=SUMIFS(IF(TRUE,$T$1:$T$5,$U$1:$U$4),$A$1:$A$5,"a")"#,
                    number(9.0),
                ),
                (
                    r#"=SUMIFS(IF(FALSE,$T$1:$T$5,$U$1:$U$4),$A$1:$A$5,"a")"#,
                    value_error(),
                ),
                (
                    r#"=SUMIFS(IF(TRUE,$T:$T,$U:$U),$A$1:$A$5,"a")"#,
                    value_error(),
                ),
                (
                    r#"=MAXIFS(IF(FALSE,$T$1:$T$5,$U$1:$U$4),$A$1:$A$5,"a")"#,
                    value_error(),
                ),
            ];
            for (i, (formula, _)) in cases.iter().enumerate() {
                engine
                    .set_cell_formula(
                        "Sheet1",
                        i as u32 + 1,
                        8,
                        formualizer_parse::parser::parse(formula).unwrap(),
                    )
                    .unwrap();
            }
            engine.evaluate_all().unwrap();
            for (i, (formula, expected)) in cases.iter().enumerate() {
                let actual = engine.get_cell_value("Sheet1", i as u32 + 1, 8);
                match (expected, &actual) {
                    (Ok(expected), Some(actual)) => assert_eq!(
                        actual, expected,
                        "{formula} (family_execution={family_execution})"
                    ),
                    (Err(kind), Some(LiteralValue::Error(error))) => assert_eq!(
                        error.kind, *kind,
                        "{formula} (family_execution={family_execution})"
                    ),
                    _ => panic!(
                        "{formula} (family_execution={family_execution}): expected {expected:?}, got {actual:?}"
                    ),
                }
            }
        }
    }

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }
    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    #[test]
    fn criteria_mask_memo_is_lazy_and_bounded() {
        let mut memo = CriteriaMaskMemo::default();
        let small = std::sync::Arc::new(BooleanArray::from(vec![true; 1024]));
        assert!(memo.get_or_build((0, 0), || Some(small.clone())).is_some());
        assert!(
            memo.get_or_build((0, 0), || panic!("rebuilt mask"))
                .is_some()
        );
        assert!(memo.get_or_build((1, 0), || None).is_none());
        assert!(
            memo.get_or_build((1, 0), || panic!("retried unsupported mask"))
                .is_none()
        );
        let oversized =
            std::sync::Arc::new(BooleanArray::from(vec![true; CRITERIA_MASK_MEMO_BYTES * 8]));
        assert!(memo.get_or_build((2, 0), || Some(oversized)).is_some());
        assert!(!memo.masks.contains_key(&(2, 0)));
        // COUNTIF on a one-row wide range builds distinct tiny masks, not shared
        // buffers. Include both mask allocations and the backing table in the gate.
        for col in 1..16_384 {
            memo.get_or_build((0, col), || {
                Some(std::sync::Arc::new(BooleanArray::from(vec![true])))
            });
        }
        let arrays_and_owners: usize = memo
            .masks
            .values()
            .flatten()
            .map(|m| m.get_array_memory_size() + 16 + 2 * 128)
            .sum();
        let buckets = (memo.masks.capacity() + 1).next_power_of_two();
        let table_bytes = buckets
            * (std::mem::size_of::<((usize, usize), Option<std::sync::Arc<BooleanArray>>)>() + 1);
        assert!(arrays_and_owners + table_bytes <= CRITERIA_MASK_MEMO_BYTES);
        assert!(memo.bytes <= CRITERIA_MASK_MEMO_BYTES);
        assert!(memo.masks.len() < 16_384);
    }

    #[test]
    fn sumif_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfFn));
        let ctx = interp(&wb);
        let range = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
            LiteralValue::Int(3),
        ]]));
        let crit = lit(LiteralValue::Text(">1".into()));
        let args = vec![
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&crit, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIF").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(5.0)
        );
    }

    #[test]
    fn sumif_with_sum_range() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfFn));
        let ctx = interp(&wb);
        let range = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(0),
            LiteralValue::Int(1),
        ]]));
        let sum_range = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(10),
            LiteralValue::Int(20),
            LiteralValue::Int(30),
        ]]));
        let crit = lit(LiteralValue::Text("=1".into()));
        let args = vec![
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&crit, &ctx),
            ArgumentHandle::new(&sum_range, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIF").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(40.0)
        );
    }

    #[test]
    fn sumif_numeric_zero_skips_blank_in_text_column() {
        // If the criteria range is text-typed (no numeric fast-path column), the
        // per-cell fallback applies Excel's rule: a number criterion never matches
        // a blank cell (COUNTIF(range,0) does not count blanks).
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfFn));
        let ctx = interp(&wb);

        // Criteria range is a 1x2 row with (blank, "x") so the column is non-numeric.
        let range = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Empty,
            LiteralValue::Text("x".into()),
        ]]));
        let sum_range = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(5),
            LiteralValue::Int(7),
        ]]));
        let crit = lit(LiteralValue::Int(0));

        let args = vec![
            ArgumentHandle::new(&range, &ctx),
            ArgumentHandle::new(&crit, &ctx),
            ArgumentHandle::new(&sum_range, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIF").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(0.0)
        );
    }

    #[test]
    fn sumif_row_numeric_criteria_distinguish_numeric_date_and_other_text() {
        let wb = TestWorkbook::new();
        let ctx = interp(&wb);
        let range = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Text("label".into()),
            LiteralValue::Text(String::new()),
            LiteralValue::Text(" 3645900% ".into()),
            LiteralValue::Text("10/26/1999".into()),
            LiteralValue::Text("36459.00000000001".into()),
            LiteralValue::Text("1e400".into()),
        ]]));
        let target = lit(LiteralValue::Array(vec![
            (0..6).map(|i| LiteralValue::Int(1 << i)).collect(),
        ]));
        // Only equality reads the text as a serial, comparing numeric text at Excel's 15
        // significant digits. `<>` counts every text cell (measured in Excel 16.0).
        for (criterion, expected) in [("=36459", 4 + 8 + 16), ("<>36459", 1 + 2 + 4 + 8 + 16 + 32)]
        {
            let crit = lit(LiteralValue::Text(criterion.into()));
            let args = [
                ArgumentHandle::new(&range, &ctx),
                ArgumentHandle::new(&crit, &ctx),
                ArgumentHandle::new(&target, &ctx),
            ];
            assert_eq!(
                eval_if_family(
                    &args,
                    &ctx.function_context(None),
                    AggregationType::Sum,
                    false
                )
                .unwrap()
                .into_literal(),
                LiteralValue::Number(expected as f64),
                "{criterion}"
            );
        }
    }

    #[test]
    fn sumif_mismatched_ranges_now_pad_with_empty() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfFn));
        let ctx = interp(&wb);
        // sum_range: 2x2
        let sum = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(1), LiteralValue::Int(2)],
            vec![LiteralValue::Int(3), LiteralValue::Int(4)],
        ]));
        // criteria range: 3x2 (extra row should be ignored due to iterating sum_range dims)
        let crit_range = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(1), LiteralValue::Int(1)],
            vec![LiteralValue::Int(1), LiteralValue::Int(1)],
            vec![LiteralValue::Int(1), LiteralValue::Int(1)],
        ]));
        let crit = lit(LiteralValue::Text("=1".into()));
        let args = vec![
            ArgumentHandle::new(&crit_range, &ctx),
            ArgumentHandle::new(&crit, &ctx),
            ArgumentHandle::new(&sum, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIF").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(10.0)
        );
    }

    #[test]
    fn countif_text_wildcard() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CountIfFn));
        let ctx = interp(&wb);
        let rng = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Text("alpha".into()),
            LiteralValue::Text("beta".into()),
            LiteralValue::Text("alphabet".into()),
        ]]));
        let crit = lit(LiteralValue::Text("al*".into()));
        let args = vec![
            ArgumentHandle::new(&rng, &ctx),
            ArgumentHandle::new(&crit, &ctx),
        ];
        let f = ctx.context.get_function("", "COUNTIF").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(2.0)
        );
    }

    #[test]
    fn sumifs_multiple_criteria() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfsFn));
        let ctx = interp(&wb);
        let sum = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(10),
            LiteralValue::Int(20),
            LiteralValue::Int(30),
            LiteralValue::Int(40),
        ]]));
        let city = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Text("Bellevue".into()),
            LiteralValue::Text("Issaquah".into()),
            LiteralValue::Text("Bellevue".into()),
            LiteralValue::Text("Issaquah".into()),
        ]]));
        let beds = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(2),
            LiteralValue::Int(3),
            LiteralValue::Int(4),
            LiteralValue::Int(5),
        ]]));
        let c_city = lit(LiteralValue::Text("Bellevue".into()));
        let c_beds = lit(LiteralValue::Text(">=4".into()));
        let args = vec![
            ArgumentHandle::new(&sum, &ctx),
            ArgumentHandle::new(&city, &ctx),
            ArgumentHandle::new(&c_city, &ctx),
            ArgumentHandle::new(&beds, &ctx),
            ArgumentHandle::new(&c_beds, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIFS").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(30.0)
        );
    }

    #[test]
    fn countifs_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CountIfsFn));
        let ctx = interp(&wb);
        let city = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Text("a".into()),
            LiteralValue::Text("b".into()),
            LiteralValue::Text("a".into()),
        ]]));
        let beds = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
            LiteralValue::Int(3),
        ]]));
        let c_city = lit(LiteralValue::Text("a".into()));
        let c_beds = lit(LiteralValue::Text(">1".into()));
        let args = vec![
            ArgumentHandle::new(&city, &ctx),
            ArgumentHandle::new(&c_city, &ctx),
            ArgumentHandle::new(&beds, &ctx),
            ArgumentHandle::new(&c_beds, &ctx),
        ];
        let f = ctx.context.get_function("", "COUNTIFS").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(1.0)
        );
    }

    #[test]
    fn averageifs_div0() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AverageIfsFn));
        let ctx = interp(&wb);
        let avg = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
        ]]));
        let crit_rng = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(0),
            LiteralValue::Int(0),
        ]]));
        let crit = lit(LiteralValue::Text(">0".into()));
        let args = vec![
            ArgumentHandle::new(&avg, &ctx),
            ArgumentHandle::new(&crit_rng, &ctx),
            ArgumentHandle::new(&crit, &ctx),
        ];
        let f = ctx.context.get_function("", "AVERAGEIFS").unwrap();
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Error(e) => assert_eq!(e, "#DIV/0!"),
            _ => panic!("expected div0"),
        }
    }

    #[test]
    fn counta_and_countblank() {
        let wb = TestWorkbook::new()
            .with_function(std::sync::Arc::new(CountAFn))
            .with_function(std::sync::Arc::new(CountBlankFn));
        let ctx = interp(&wb);
        let arr = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Empty,
            LiteralValue::Text("".into()),
            LiteralValue::Int(5),
        ]]));
        let args = vec![ArgumentHandle::new(&arr, &ctx)];
        let counta = ctx.context.get_function("", "COUNTA").unwrap();
        let countblank = ctx.context.get_function("", "COUNTBLANK").unwrap();
        assert_eq!(
            counta
                .dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            countblank
                .dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(2.0)
        );
    }

    // ───────── Parity tests (window vs scalar) ─────────
    #[test]
    fn sumifs_broadcasts_1x1_criteria_over_range() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfsFn));
        let ctx = interp(&wb);
        // sum_range: column vector [10, 20]
        let sum = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(10)],
            vec![LiteralValue::Int(20)],
        ]));
        // criteria_range: column vector ["A", "B"]
        let tags = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Text("A".into())],
            vec![LiteralValue::Text("B".into())],
        ]));
        // criteria: 1x1 array acting as scalar "A"
        let c_tag = lit(LiteralValue::Array(vec![vec![LiteralValue::Text(
            "A".into(),
        )]]));
        let args = vec![
            ArgumentHandle::new(&sum, &ctx),
            ArgumentHandle::new(&tags, &ctx),
            ArgumentHandle::new(&c_tag, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIFS").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(10.0)
        );
    }

    #[test]
    fn sumifs_and_countif_numeric_rows_skip_single_cell_masks() {
        use crate::engine::eval::criteria_mask_test_hooks::take_mask_work;
        use crate::engine::{Engine, EvalConfig};
        use formualizer_parse::parser::parse;

        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel: false,
                family_execution: false,
                ..EvalConfig::default()
            },
        );
        let mut ingest = engine.begin_bulk_ingest_arrow();
        ingest.add_sheet("S", 8, 64);
        ingest
            .append_row(
                "S",
                &[
                    LiteralValue::Number(5.0),
                    LiteralValue::Text("005".into()),
                    LiteralValue::Text("500%".into()),
                    LiteralValue::Text("label".into()),
                    LiteralValue::Empty,
                    LiteralValue::Boolean(true),
                    LiteralValue::Error(ExcelError::new_na()),
                    LiteralValue::Number(7.0),
                ],
            )
            .unwrap();
        ingest
            .append_row("S", &[1, 0, 3, 4, 5, 6, 7, 8].map(LiteralValue::Int))
            .unwrap();
        ingest.finish().unwrap();
        let cases = [
            ("=COUNTIF(A1:H1,5)", 3.0),
            (r#"=COUNTIF(A1:H1,"<>5")"#, 7.0),
            (r#"=COUNTIFS(A1:H1,5,A2:H2,">0")"#, 2.0),
            (r#"=COUNTIFS(A1:H1,">4",A1:H1,"<7")"#, 1.0),
            (r#"=SUMIFS(A2:H2,A1:H1,5,A2:H2,">0")"#, 4.0),
            (r#"=SUMIFS(A1:H1,A2:H2,"<>7",A1:H1,"<>5")"#, 7.0),
        ];
        for (i, (formula, _)) in cases.iter().enumerate() {
            engine
                .set_cell_formula("S", i as u32 + 3, 1, parse(formula).unwrap())
                .unwrap();
        }
        take_mask_work();
        engine.evaluate_all().unwrap();
        for (i, (formula, expected)) in cases.iter().enumerate() {
            assert_eq!(
                engine.get_cell_value("S", i as u32 + 3, 1),
                Some(LiteralValue::Number(*expected)),
                "{formula}"
            );
        }
        assert_eq!(take_mask_work(), (0, 0));

        // A selected target error propagates after an edit to the other row.
        engine
            .set_cell_value("S", 2, 7, LiteralValue::Int(6))
            .unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("S", 8, 1),
            Some(LiteralValue::Error(ExcelError::new_na()))
        );

        // The clipped row still includes the unstored blanks for <>5, and the text cells (only the number 5 is out).
        engine
            .set_cell_formula("S", 9, 1, parse(r#"=COUNTIF(1:1,"<>5")"#).unwrap())
            .unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("S", 9, 1),
            Some(LiteralValue::Number(16_384.0 - 1.0))
        );
    }

    #[test]
    fn countifs_broadcasts_1x1_criteria_over_row() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CountIfsFn));
        let ctx = interp(&wb);
        // criteria_range: row [1,2,3,4]
        let nums = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
            LiteralValue::Int(3),
            LiteralValue::Int(4),
        ]]));
        // criteria: 1x1 array ">=3"
        let crit = lit(LiteralValue::Array(vec![vec![LiteralValue::Text(
            ">=3".into(),
        )]]));
        let args = vec![
            ArgumentHandle::new(&nums, &ctx),
            ArgumentHandle::new(&crit, &ctx),
        ];
        let f = ctx.context.get_function("", "COUNTIFS").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(2.0)
        );
    }

    #[test]
    fn sumifs_empty_ranges_with_1x1_criteria_produce_zero() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfsFn));
        let ctx = interp(&wb);
        // Empty ranges (0x0) simulate unused whole-column resolved empty
        let empty = lit(LiteralValue::Array(Vec::new()));
        // 1x1 criteria (array)
        let crit = lit(LiteralValue::Array(vec![vec![LiteralValue::Text(
            "X".into(),
        )]]));
        let args = vec![
            ArgumentHandle::new(&empty, &ctx),
            ArgumentHandle::new(&empty, &ctx),
            ArgumentHandle::new(&crit, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIFS").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None)).unwrap(),
            LiteralValue::Number(0.0)
        );
    }

    #[test]
    fn sumifs_rejects_mismatched_ranges() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfsFn));
        let ctx = interp(&wb);
        // sum_range: 2x2
        let sum = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(1), LiteralValue::Int(2)],
            vec![LiteralValue::Int(3), LiteralValue::Int(4)],
        ]));
        // criteria_range: 3x2 (different rows - extra row will match against padded empty values)
        let crit_range = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(1), LiteralValue::Int(1)],
            vec![LiteralValue::Int(1), LiteralValue::Int(1)],
            vec![LiteralValue::Int(1), LiteralValue::Int(1)],
        ]));
        // scalar criterion
        let crit = lit(LiteralValue::Text("=1".into()));
        let args = vec![
            ArgumentHandle::new(&sum, &ctx),
            ArgumentHandle::new(&crit_range, &ctx),
            ArgumentHandle::new(&crit, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIFS").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None)).unwrap(),
            LiteralValue::Error(ExcelError::new_value())
        );
    }

    #[test]
    fn countifs_rejects_mismatched_ranges() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CountIfsFn));
        let ctx = interp(&wb);
        // criteria_range1: 2x1 -> [1,1]
        let r1 = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(1)],
            vec![LiteralValue::Int(1)],
        ]));
        // criteria1: "=1"
        let c1 = lit(LiteralValue::Text("=1".into()));
        // criteria_range2: 3x1 -> [1,1,1]
        let r2 = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(1)],
            vec![LiteralValue::Int(1)],
            vec![LiteralValue::Int(1)],
        ]));
        // criteria2: "=1"
        let c2 = lit(LiteralValue::Text("=1".into()));
        let args = vec![
            ArgumentHandle::new(&r1, &ctx),
            ArgumentHandle::new(&c1, &ctx),
            ArgumentHandle::new(&r2, &ctx),
            ArgumentHandle::new(&c2, &ctx),
        ];
        let f = ctx.context.get_function("", "COUNTIFS").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None)).unwrap(),
            LiteralValue::Error(ExcelError::new_value())
        );
    }

    #[test]
    fn averageifs_rejects_mismatched_ranges() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AverageIfsFn));
        let ctx = interp(&wb);
        // avg_range: 2x1 -> [10,20]
        let avg = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(10)],
            vec![LiteralValue::Int(20)],
        ]));
        // criteria_range: 3x1 -> [1,1,2]
        let r1 = lit(LiteralValue::Array(vec![
            vec![LiteralValue::Int(1)],
            vec![LiteralValue::Int(1)],
            vec![LiteralValue::Int(2)],
        ]));
        let c1 = lit(LiteralValue::Text("=1".into()));
        let args = vec![
            ArgumentHandle::new(&avg, &ctx),
            ArgumentHandle::new(&r1, &ctx),
            ArgumentHandle::new(&c1, &ctx),
        ];
        let f = ctx.context.get_function("", "AVERAGEIFS").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None)).unwrap(),
            LiteralValue::Error(ExcelError::new_value())
        );
    }

    #[test]
    fn criteria_scientific_notation() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumIfFn));
        let ctx = interp(&wb);
        let nums = lit(LiteralValue::Array(vec![vec![
            LiteralValue::Number(1000.0),
            LiteralValue::Number(1500.0),
            LiteralValue::Number(999.0),
        ]]));
        let crit = lit(LiteralValue::Text(">1e3".into())); // should parse as >1000
        let args = vec![
            ArgumentHandle::new(&nums, &ctx),
            ArgumentHandle::new(&crit, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMIF").unwrap();
        // >1000 matches 1500 only (strict greater)
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None)).unwrap(),
            LiteralValue::Number(1500.0)
        );
    }

    /// `COUNTIF` over `cells` (one row) with `criterion`, through `ctx`.
    fn countif_row<'w>(
        ctx: &crate::interpreter::Interpreter<'w>,
        fctx: &dyn FunctionContext<'w>,
        cells: Vec<LiteralValue>,
        criterion: &str,
    ) -> Result<LiteralValue, ExcelError> {
        let rng = lit(LiteralValue::Array(vec![cells]));
        let crit = lit(LiteralValue::Text(criterion.into()));
        let args = vec![
            ArgumentHandle::new(&rng, ctx),
            ArgumentHandle::new(&crit, ctx),
        ];
        eval_if_family(&args, fctx, AggregationType::Count, false).map(|v| v.into_literal())
    }

    #[test]
    fn criteria_cell_walk_folds_a_non_ascii_criterion_once() {
        // The test resolver builds no criteria mask, so every cell is matched
        // by the walk. The criterion's 50 characters are folded once, not once
        // per cell (2,000 cells, all ASCII, so they need no folding).
        let wb = TestWorkbook::new();
        let ctx = interp(&wb);
        let fctx = ctx.function_context(None);
        let cells = vec![LiteralValue::Text("x".into()); 2_000];
        let criterion = format!("{}*", "é".repeat(50));
        crate::text_collation::fold_test_hooks::reset();
        assert_eq!(
            countif_row(&ctx, &fctx, cells.clone(), &criterion).unwrap(),
            LiteralValue::Number(0.0)
        );
        let folds = crate::text_collation::fold_test_hooks::folds();
        assert!(
            (50..=100).contains(&folds),
            "folded {folds} characters for 2,000 cells"
        );
        // Equality criteria fold their operand once too.
        for criterion in ["é".repeat(50), format!("<>{}", "é".repeat(50))] {
            crate::text_collation::fold_test_hooks::reset();
            countif_row(&ctx, &fctx, cells.clone(), &criterion).unwrap();
            let folds = crate::text_collation::fold_test_hooks::folds();
            assert!(
                (50..=100).contains(&folds),
                "{criterion}: folded {folds} characters"
            );
        }
    }

    #[test]
    fn criteria_cell_walk_stops_when_the_mask_build_was_stopped() {
        use crate::engine::CancelToken;
        use crate::traits::{FunctionContext, VolatileLevel};
        use formualizer_common::ExcelErrorKind;

        /// A context whose criteria mask builder runs into the request's
        /// stop, as the engine's does at the deadline: it reports no mask.
        struct StopsInMaskBuild<'c, 'w> {
            inner: &'c dyn FunctionContext<'w>,
            token: CancelToken,
        }
        impl<'w> FunctionContext<'w> for StopsInMaskBuild<'_, 'w> {
            fn locale(&self) -> crate::locale::Locale {
                self.inner.locale()
            }
            fn timezone(&self) -> &crate::timezone::TimeZoneSpec {
                self.inner.timezone()
            }
            fn clock(&self) -> &dyn crate::timezone::ClockProvider {
                self.inner.clock()
            }
            fn thread_pool(&self) -> Option<&std::sync::Arc<rayon::ThreadPool>> {
                self.inner.thread_pool()
            }
            fn cancellation_token(&self) -> Option<CancelToken> {
                Some(self.token.clone())
            }
            fn chunk_hint(&self) -> Option<usize> {
                self.inner.chunk_hint()
            }
            fn current_sheet(&self) -> &str {
                self.inner.current_sheet()
            }
            fn volatile_level(&self) -> VolatileLevel {
                self.inner.volatile_level()
            }
            fn workbook_seed(&self) -> u64 {
                self.inner.workbook_seed()
            }
            fn recalc_epoch(&self) -> u64 {
                self.inner.recalc_epoch()
            }
            fn current_cell(&self) -> Option<crate::CellRef> {
                self.inner.current_cell()
            }
            fn resolve_range_view(
                &self,
                reference: &formualizer_parse::parser::ReferenceType,
                current_sheet: &str,
            ) -> Result<crate::engine::range_view::RangeView<'w>, ExcelError> {
                self.inner.resolve_range_view(reference, current_sheet)
            }
            fn get_criteria_mask(
                &self,
                _view: &crate::engine::range_view::RangeView<'_>,
                _col_in_view: usize,
                _pred: &crate::args::CriteriaPredicate,
            ) -> Option<std::sync::Arc<BooleanArray>> {
                self.token.cancel();
                None
            }
        }

        let wb = TestWorkbook::new();
        let ctx = interp(&wb);
        let base = ctx.function_context(None);
        let cells = vec![LiteralValue::Text("4".into()); 64];
        for criterion in ["é*4", "x", "<>x", ">x", "4"] {
            let fctx = StopsInMaskBuild {
                inner: &base,
                token: CancelToken::new(),
            };
            let result = countif_row(&ctx, &fctx, cells.clone(), criterion);
            assert!(
                matches!(&result, Err(e) if e.kind == ExcelErrorKind::Cancelled),
                "{criterion}: the cell walk must stop, got {result:?}"
            );
        }
        // Without a stop, the same walk answers.
        assert_eq!(
            countif_row(&ctx, &base, cells, "*4").unwrap(),
            LiteralValue::Number(64.0)
        );
    }

    /// `text_like_match` as it was before `CriteriaMatcher`, as the oracle
    /// for the prepared wildcard matcher.
    fn legacy_text_like_match(pattern: &str, case_insensitive: bool, v: &LiteralValue) -> bool {
        use crate::builtins::utils::wildcard_match_units;
        let s = match v {
            LiteralValue::Text(t) => t.as_str(),
            _ => return false,
        };
        // Excel's narrow fold, and `?` is one UTF-16 code unit.
        let key = crate::text_collation::narrow_key;
        let (pat, text) = if !case_insensitive {
            (pattern.to_string(), s.to_string())
        } else if pattern.is_ascii() && s.is_ascii() {
            (pattern.to_ascii_lowercase(), s.to_ascii_lowercase())
        } else {
            (key(pattern), key(s))
        };
        if !pat.contains('?') && !pat.contains('~') {
            if pat.ends_with('*') && !pat[..pat.len() - 1].contains('*') {
                return text.starts_with(&pat[..pat.len() - 1]);
            }
            if pat.starts_with('*') && !pat[1..].contains('*') {
                return text.ends_with(&pat[1..]);
            }
            if pat.starts_with('*') && pat.ends_with('*') && !pat[1..pat.len() - 1].contains('*') {
                return text.contains(&pat[1..pat.len() - 1]);
            }
            if !pat.contains('*') {
                return text == pat;
            }
        }
        if pat.is_ascii() && text.is_ascii() {
            wildcard_match_units(pat.as_bytes(), text.as_bytes(), false)
        } else {
            let pat: Vec<u16> = pat.encode_utf16().collect();
            let text: Vec<u16> = text.encode_utf16().collect();
            wildcard_match_units(&pat, &text, false)
        }
    }

    #[test]
    fn prepared_criteria_match_like_the_per_cell_matcher() {
        use crate::args::CriteriaPredicate as P;
        use crate::builtins::utils::{CriteriaMatcher, criteria_match_for};
        use crate::engine::DateSystem;
        // Comma-separated; the first operand is empty.
        let operands = concat!(
            ",*,**,?,~,~*,é,É,é*,*É,*é*,?é,é?,é~*,~?é,é**4,ééé*4,e*,E,ß,ß*,*ẞ,SS,",
            "ss,straße,STRASSE,İ,İ*,i*,I?,ı,ı*,*ı,Iı,Σ*,*ς,σς,\u{212A},k*,ﬃ,FFI,",
            "a-b,a'b,ab,é-a,4,36459,x,ǅ,ǆ*,\u{0301},e\u{0301}*,*\u{FFFD}*,Ä?,ä*,Ω,",
            "ω*",
        )
        .split(',');
        let cells: Vec<LiteralValue> = concat!(
            ",é,É,éé4,ééé4,ÉÉÉ4,e,E,ß,ẞ,ss,SS,straße,STRASSE,Strasse,İ,i,I,ı,",
            "İstanbul,istanbul,ISTANBUL,ıi,Iİ,i\u{0307},σς,ΣΣ,ΣΑΣ,\u{212A},k,K,ﬃ,",
            "ffi,FFI,a-b,ab,a'b,é-a,ea,4,36459,10/26/1999,é*,é~*,?é,*,~,x,ǅ,ǆ,Ǆ,",
            "e\u{0301},\u{FFFD}\u{FFFD},Äb,äb,Ω,\u{2126}",
        )
        .split(',')
        .map(|t| LiteralValue::Text(t.into()))
        .chain([
            LiteralValue::Empty,
            LiteralValue::Number(4.0),
            LiteralValue::Number(36459.0),
            LiteralValue::Int(4),
            LiteralValue::Boolean(true),
            LiteralValue::Error(ExcelError::new_na()),
        ])
        .collect();
        let mut preds = Vec::new();
        for operand in operands {
            for case_insensitive in [true, false] {
                preds.push(P::TextLike {
                    pattern: operand.to_string(),
                    case_insensitive,
                });
                preds.push(P::NotTextLike {
                    pattern: operand.to_string(),
                    case_insensitive,
                });
            }
            for op in ["", "=", "<>", ">", ">=", "<", "<="] {
                let criterion = LiteralValue::Text(format!("{op}{operand}"));
                for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
                    if let Ok(pred) = crate::args::parse_criteria_for(&criterion, system) {
                        preds.push(pred);
                    }
                }
            }
            preds.push(P::Eq(LiteralValue::Text(operand.to_string())));
            preds.push(P::Ne(LiteralValue::Text(operand.to_string())));
            preds.push(P::TextGt(operand.to_string()));
            preds.push(P::TextGe(operand.to_string()));
            preds.push(P::TextLt(operand.to_string()));
            preds.push(P::TextLe(operand.to_string()));
        }
        let mut checked = 0;
        for pred in &preds {
            for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
                let matcher = CriteriaMatcher::new(pred, system);
                // Match every cell with one matcher, as the walk does.
                for cell in &cells {
                    let expected = criteria_match_for(pred, cell, system);
                    assert_eq!(
                        matcher.matches(cell),
                        expected,
                        "{pred:?} against {cell:?} ({system:?})"
                    );
                    match pred {
                        P::TextLike {
                            pattern,
                            case_insensitive,
                        } => assert_eq!(
                            expected,
                            legacy_text_like_match(pattern, *case_insensitive, cell),
                            "{pred:?} against {cell:?}"
                        ),
                        P::NotTextLike {
                            pattern,
                            case_insensitive,
                        } => assert_eq!(
                            expected,
                            !legacy_text_like_match(pattern, *case_insensitive, cell),
                            "{pred:?} against {cell:?}"
                        ),
                        _ => {}
                    }
                    checked += 1;
                }
            }
        }
        assert!(checked > 50_000, "checked {checked}");
    }
}
