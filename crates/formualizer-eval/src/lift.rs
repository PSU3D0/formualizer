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
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{CoercionPolicy, ExcelError, ExcelErrorKind, LiteralValue};

/// The schema entry validation applies to argument `idx`.
fn spec_for(schema: &[ArgSchema], idx: usize) -> Option<&ArgSchema> {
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
}

fn multi_cell(value: &CalcValue<'_>) -> bool {
    match value {
        CalcValue::Range(view) => {
            let (rows, cols) = view.dims();
            rows * cols > 1
        }
        CalcValue::Scalar(LiteralValue::Array(rows))
        | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
            rows.len() * rows.first().map_or(0, Vec::len) > 1
        }
        _ => false,
    }
}

/// Evaluate `function` once per element when a scalar parameter holds more
/// than one cell; `None` when no argument needs lifting.
pub(crate) fn lift_scalar_arguments<'a, 'b, F: Function + ?Sized>(
    function: &F,
    args: &[ArgumentHandle<'a, 'b>],
    schema: &[ArgSchema],
    ctx: &dyn FunctionContext<'b>,
) -> Option<Result<CalcValue<'b>, ExcelError>> {
    let mut operands: Vec<Option<Operand<'b>>> = Vec::with_capacity(args.len());
    let mut any = false;
    for (idx, arg) in args.iter().enumerate() {
        let liftable = spec_for(schema, idx).is_some_and(|spec| {
            matches!(spec.shape, ShapeKind::Scalar)
                && !spec.by_ref
                && !matches!(spec.coercion, CoercionPolicy::Criteria)
        });
        if !liftable {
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

    // The cell budget does not bound text: each element may be as long as a
    // cell allows (`REPT("x",B1:B9)`, `LEFT(A1,C1:C9)`).
    let mut text =
        crate::engine::resource_ledger::ArrayTextMeter::new(ctx.materialized_array_text_bytes());
    // One call per element, of whatever the function costs: check the
    // request's stops before each (a function that takes 0.1 s over 100
    // elements is 10 s that nothing else would interrupt).
    let mut poll = crate::builtins::utils::WorkPoll::new(ctx.cancellation_token());
    let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(rows);
    for r in 0..rows {
        let mut row = Vec::with_capacity(cols);
        for c in 0..cols {
            if let Err(error) = poll.tick_and_poll() {
                return Some(Err(error));
            }
            let mut handles: Vec<ArgumentHandle<'a, 'b>> = Vec::with_capacity(args.len());
            let mut missing = false;
            for ((arg, op), value) in args.iter().zip(&operands).zip(&fixed) {
                let value = match (op, value) {
                    (Some(op), _) => match op.at(r, c) {
                        Some(element) => Ok(CalcValue::Scalar(element)),
                        None => {
                            missing = true;
                            break;
                        }
                    },
                    (None, Some(value)) => value.clone(),
                    (None, None) => unreachable!("every argument is lifted or fixed"),
                };
                handles.push(arg.with_fixed_value(value));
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
    match value {
        CalcValue::Range(view) => view.get_cell(0, 0),
        other => match other.into_literal() {
            LiteralValue::Array(rows) => rows
                .into_iter()
                .next()
                .and_then(|row| row.into_iter().next())
                .unwrap_or(LiteralValue::Empty),
            scalar => scalar,
        },
    }
}
