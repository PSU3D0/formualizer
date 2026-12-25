//! Elementwise lifting of scalar-parameter functions over array arguments.
//!
//! A function whose parameters take single values (`ABS`, `LEN`, `TEXT`, ...)
//! and is handed a multi-cell range or array as one of them is evaluated once
//! per element, and the results form an array of the broadcast shape. This is
//! how Excel evaluates `SUMPRODUCT(ABS(A1:A3))` or `SUM(--(LEN(A1:A3)>0))`.
//!
//! Shapes combine as in Excel: an argument with one row (or one column) is
//! repeated along that axis; where an argument is shorter than the result on
//! an axis it has more than one cell on, the element is `#N/A`.
//!
//! Only functions declaring [`FnCaps::ELEMENTWISE`] are lifted, and only their
//! scalar-shaped, by-value parameters. Legacy implicit intersection is not
//! affected: the workbook loader writes it as an explicit `@`, which yields a
//! single value before the function sees it.

use crate::args::{ArgSchema, ShapeKind};
use crate::engine::range_view::{TailPos, build_tailed_range_view};
use crate::function::{FnCaps, Function};
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{CoercionPolicy, ExcelError, ExcelErrorKind, LiteralValue};

/// The schema entry validation applies to argument `idx`.
pub(crate) fn spec_for(schema: &[ArgSchema], idx: usize) -> Option<&ArgSchema> {
    if schema.len() == 1 {
        return schema.first();
    }
    schema
        .get(idx)
        .or_else(|| schema.iter().find(|s| s.repeating.is_some()))
}

/// One lifted operand: its values by row and column.
enum Operand<'b> {
    View(crate::engine::range_view::RangeView<'b>),
    Rows(Vec<Vec<LiteralValue>>),
}

impl Operand<'_> {
    fn dims(&self) -> (usize, usize) {
        match self {
            Operand::View(view) => view.dims(),
            Operand::Rows(rows) => (rows.len(), rows.first().map_or(0, Vec::len)),
        }
    }

    fn active_dims(&self) -> (usize, usize) {
        match self {
            Operand::View(view) => view.active_dims(),
            Operand::Rows(_) => self.dims(),
        }
    }

    fn has_uniform_tail(&self) -> bool {
        match self {
            Operand::View(view) => view.has_uniform_tail(),
            Operand::Rows(_) => false,
        }
    }

    /// The element at a result position, `None` past this operand's extent.
    fn at(&self, row: usize, col: usize) -> Option<LiteralValue> {
        let (rows, cols) = self.dims();
        let r = if rows == 1 { 0 } else { row };
        let c = if cols == 1 { 0 } else { col };
        if r >= rows || c >= cols {
            return None;
        }
        Some(match self {
            Operand::View(view) => view.get_cell(r, c),
            Operand::Rows(values) => values[r].get(c).cloned().unwrap_or(LiteralValue::Empty),
        })
    }

    fn right_tail_at(&self, row: usize) -> LiteralValue {
        match self {
            Operand::View(view) => {
                let (ar, _) = view.active_dims();
                if row < ar {
                    view.right_tail_cell(row)
                } else {
                    view.corner_tail_cell()
                }
            }
            Operand::Rows(_) => LiteralValue::Empty,
        }
    }

    fn bottom_tail_at(&self, col: usize) -> LiteralValue {
        match self {
            Operand::View(view) => {
                let (_, ac) = view.active_dims();
                if col < ac {
                    view.bottom_tail_cell(col)
                } else {
                    view.corner_tail_cell()
                }
            }
            Operand::Rows(_) => LiteralValue::Empty,
        }
    }

    fn corner_tail(&self) -> LiteralValue {
        match self {
            Operand::View(view) => view.corner_tail_cell(),
            Operand::Rows(_) => LiteralValue::Empty,
        }
    }

    /// The element at a tailed result position under the uniformity
    /// precondition that every axis with `dim > 1` either equals `target` or
    /// ends at or before `active`. Returns `None` past this operand's extent
    /// (which produces `#N/A`, matching [`Self::at`]).
    fn at_tail_pos(&self, pos: TailPos, target: (usize, usize)) -> Option<LiteralValue> {
        let (or, oc) = self.dims();
        match pos {
            TailPos::Core(r, c) => self.at(r, c),
            TailPos::Right(r) => {
                if oc == 1 {
                    self.at(r, 0)
                } else if oc < target.1 {
                    None
                } else if or == 1 {
                    Some(self.right_tail_at(0))
                } else if r >= or {
                    None
                } else {
                    Some(self.right_tail_at(r))
                }
            }
            TailPos::Bottom(c) => {
                if or == 1 {
                    self.at(0, c)
                } else if or < target.0 {
                    None
                } else if oc == 1 {
                    Some(self.bottom_tail_at(0))
                } else if c >= oc {
                    None
                } else {
                    Some(self.bottom_tail_at(c))
                }
            }
            TailPos::Corner => match (or == 1, oc == 1) {
                (true, true) => self.at(0, 0),
                (true, false) => (oc == target.1).then(|| self.right_tail_at(0)),
                (false, true) => (or == target.0).then(|| self.bottom_tail_at(0)),
                (false, false) => (or == target.0 && oc == target.1).then(|| self.corner_tail()),
            },
        }
    }
}

fn multi_cell(value: &CalcValue<'_>) -> bool {
    match value {
        CalcValue::Range(view) => {
            let (rows, cols) = view.dims();
            rows.saturating_mul(cols) > 1
        }
        CalcValue::Scalar(LiteralValue::Array(rows))
        | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
            rows.len().saturating_mul(rows.first().map_or(0, Vec::len)) > 1
        }
        _ => false,
    }
}

/// Combined active core dimensions `(active_rows, active_cols)` when a pure,
/// non-volatile lifted call can safely preserve uniform tails without changing
/// any cell's value or `#N/A` extent boundary.
fn tailed_active_dims(
    target: (usize, usize),
    operands: &[Option<Operand<'_>>],
    caps: FnCaps,
) -> Option<(usize, usize)> {
    if !caps.contains(FnCaps::PURE) || caps.contains(FnCaps::VOLATILE) {
        return None;
    }
    if !operands.iter().flatten().any(Operand::has_uniform_tail) {
        return None;
    }
    let (rows, cols) = target;
    // Every operand with `dim > 1` must be uniform past `active`:
    // - `dim == target`: uniform past `op.active_dims()`
    // - `1 < dim < target`: uniformly past-the-end (`#N/A`) past `dim`, so
    //   raising `active` to `dim` preserves the tail path for mixed shapes
    //   like `ATAN2(A:A, B1:B100)`.
    let active_rows = if rows <= 1 {
        rows
    } else {
        operands
            .iter()
            .flatten()
            .filter_map(|op| {
                let (or, _) = op.dims();
                if or <= 1 {
                    None
                } else if or < rows {
                    Some(or)
                } else {
                    Some(op.active_dims().0)
                }
            })
            .max()
            .unwrap_or(1)
            .min(rows)
    };
    let active_cols = if cols <= 1 {
        cols
    } else {
        operands
            .iter()
            .flatten()
            .filter_map(|op| {
                let (_, oc) = op.dims();
                if oc <= 1 {
                    None
                } else if oc < cols {
                    Some(oc)
                } else {
                    Some(op.active_dims().1)
                }
            })
            .max()
            .unwrap_or(1)
            .min(cols)
    };
    if active_rows >= rows && active_cols >= cols {
        return None;
    }
    Some((active_rows, active_cols))
}

fn liftable(schema: &[ArgSchema], idx: usize) -> bool {
    spec_for(schema, idx).is_some_and(|spec| {
        matches!(spec.shape, ShapeKind::Scalar)
            && !spec.by_ref
            && !matches!(spec.coercion, CoercionPolicy::Criteria)
    })
}

/// Whether a scalar parameter of `schema` holds more than one cell, so that
/// [`lift_scalar_arguments`] may lift the call. Lets a function prepare its
/// other arguments once before the call is lifted.
pub(crate) fn has_multi_cell_scalar_argument(
    args: &[ArgumentHandle<'_, '_>],
    schema: &[ArgSchema],
) -> bool {
    for (idx, arg) in args.iter().enumerate() {
        if liftable(schema, idx) {
            // Match lift_scalar_arguments: an earlier error leaves the call scalar.
            match arg.value() {
                Ok(CalcValue::Scalar(LiteralValue::Error(_))) | Err(_) => return false,
                Ok(value) if multi_cell(&value) => return true,
                _ => {}
            }
        }
    }
    false
}

/// Evaluate `function` once per element when a scalar parameter holds more
/// than one cell; `None` when no argument needs lifting.
pub(crate) fn lift_scalar_arguments<'a, 'b, F: Function + ?Sized>(
    function: &F,
    caps: FnCaps,
    args: &[ArgumentHandle<'a, 'b>],
    schema: &[ArgSchema],
    ctx: &dyn FunctionContext<'b>,
) -> Option<Result<CalcValue<'b>, ExcelError>> {
    let mut operands: Vec<Option<Operand<'b>>> = Vec::with_capacity(args.len());
    let mut any = false;
    for (idx, arg) in args.iter().enumerate() {
        if !liftable(schema, idx) {
            operands.push(None);
            continue;
        }
        match arg.value() {
            // Validation reports the first error without evaluating later
            // arguments; an error before any array leaves the call unlifted.
            Ok(CalcValue::Scalar(LiteralValue::Error(_))) | Err(_) if !any => return None,
            Ok(value) if multi_cell(&value) => {
                any = true;
                operands.push(Some(match value {
                    CalcValue::Range(view) => Operand::View(view),
                    other => match other.into_literal() {
                        LiteralValue::Array(rows) => Operand::Rows(rows),
                        _ => unreachable!("multi_cell accepts only ranges and arrays"),
                    },
                }));
            }
            _ => operands.push(None),
        }
    }
    if !any {
        return None;
    }

    let (rows, cols) = operands
        .iter()
        .flatten()
        .map(Operand::dims)
        .fold((1, 1), |(r, c), (or, oc)| (r.max(or), c.max(oc)));
    if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
        rows,
        cols,
        ctx.materialized_array_cells(),
    ) {
        return Some(Ok(CalcValue::Scalar(LiteralValue::Error(error))));
    }

    // Arguments that are not lifted keep their (already evaluated) value.
    let fixed: Vec<Option<Result<CalcValue<'b>, ExcelError>>> = args
        .iter()
        .zip(&operands)
        .map(|(arg, op)| op.is_none().then(|| arg.value()))
        .collect();

    // One call per element, of whatever the function costs: check the
    // request's stops before each (a function that takes 0.1 s over 100
    // elements is 10 s that nothing else would interrupt).
    let mut poll = crate::builtins::utils::WorkPoll::new(ctx.cancellation_token());
    let mut handles: Vec<ArgumentHandle<'a, 'b>> = Vec::with_capacity(args.len());

    // Pure, non-volatile lifted calls over whole-axis / tailed ranges keep the
    // uniform tail compact instead of materializing all 1,048,576 rows.
    if let Some(active) = tailed_active_dims((rows, cols), &operands, caps) {
        let result = build_tailed_range_view(
            (rows, cols),
            active,
            ctx.date_system(),
            ctx.cancellation_token(),
            ctx.materialized_array_cells(),
            ctx.materialized_array_text_bytes(),
            |pos| {
                poll.tick_and_poll()?;
                handles.clear();
                for ((arg, op), value) in args.iter().zip(&operands).zip(&fixed) {
                    let handle = match (op, value) {
                        (Some(op), _) => match op.at_tail_pos(pos, (rows, cols)) {
                            Some(element) => arg.with_fixed_value(Ok(CalcValue::Scalar(element))),
                            None => {
                                return Ok(LiteralValue::Error(ExcelError::new(
                                    ExcelErrorKind::Na,
                                )));
                            }
                        },
                        (None, Some(value)) => arg.with_cached_value(value.clone()),
                        (None, None) => unreachable!("every argument is lifted or fixed"),
                    };
                    handles.push(handle);
                }
                match function.dispatch(&handles, ctx) {
                    Ok(value) => Ok(first_value(value)),
                    Err(error) if error.kind == ExcelErrorKind::Cancelled => Err(error),
                    Err(error) => Ok(LiteralValue::Error(error)),
                }
            },
        );
        return Some(match result {
            Ok(view) => Ok(CalcValue::Range(view)),
            Err(error) if error.kind == ExcelErrorKind::Cancelled => Err(error),
            Err(error) => Ok(CalcValue::Scalar(LiteralValue::Error(error))),
        });
    }

    // The cell budget does not bound text: each element may be as long as a
    // cell allows (`REPT("x",B1:B9)`, `LEFT(A1,C1:C9)`).
    let mut text =
        crate::engine::resource_ledger::ArrayTextMeter::new(ctx.materialized_array_text_bytes());
    let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(rows);
    for r in 0..rows {
        let mut row = Vec::with_capacity(cols);
        for c in 0..cols {
            if let Err(error) = poll.tick_and_poll() {
                return Some(Err(error));
            }
            handles.clear();
            let mut missing = false;
            for ((arg, op), value) in args.iter().zip(&operands).zip(&fixed) {
                let handle = match (op, value) {
                    (Some(op), _) => match op.at(r, c) {
                        Some(element) => arg.with_fixed_value(Ok(CalcValue::Scalar(element))),
                        None => {
                            missing = true;
                            break;
                        }
                    },
                    (None, Some(value)) => arg.with_cached_value(value.clone()),
                    (None, None) => unreachable!("every argument is lifted or fixed"),
                };
                handles.push(handle);
            }
            if missing {
                row.push(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)));
                continue;
            }
            let element = match function.dispatch(&handles, ctx) {
                Ok(value) => first_value(value),
                // A stop is the request's, not this element's value.
                Err(error) if error.kind == ExcelErrorKind::Cancelled => return Some(Err(error)),
                Err(error) => LiteralValue::Error(error),
            };
            if let Err(error) = text.charge(&element) {
                return Some(Ok(CalcValue::Scalar(LiteralValue::Error(error))));
            }
            row.push(element);
        }
        out.push(row);
    }
    Some(Ok(CalcValue::Range(
        crate::engine::range_view::RangeView::from_owned_rows(out, ctx.date_system()),
    )))
}

/// An element's result is one value; an array result contributes its first.
fn first_value(value: CalcValue<'_>) -> LiteralValue {
    let value = match value {
        CalcValue::Range(view) => view.get_cell(0, 0),
        other => match other.into_literal() {
            LiteralValue::Array(rows) => rows
                .into_iter()
                .next()
                .and_then(|row| row.into_iter().next())
                .unwrap_or(LiteralValue::Empty),
            scalar => scalar,
        },
    };
    crate::numeric_cmp::canonicalize_result_literal(value)
}
