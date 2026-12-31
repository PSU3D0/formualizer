//! CHOOSE function - selects a value from a list based on an index
//!
//! Excel semantics:
//! - CHOOSE(index_num, value1, [value2], ...)
//! - index_num must be between 1 and the number of values
//! - Returns #VALUE! if index is out of range or not numeric
//! - Can return references, not just values

use crate::args::{ArgSchema, CoercionPolicy, ShapeKind};
use crate::broadcast::broadcast_shape;
use crate::builtins::utils::{CancelPoll, collapse_if_scalar, materialized_shape_too_large};
use crate::engine::CancelToken;
use crate::engine::range_view::{
    TailPos, TailedOperand, build_tailed_range_view, combined_active_dims,
};
use crate::function::{Function, FunctionResolution, resolution_to_reference};
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext, is_spreadsheet_error};
use formualizer_common::{ArgKind, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;

#[derive(Debug)]
pub struct ChooseFn;
#[derive(Debug)]
pub struct ChooseColsFn;
#[derive(Debug)]
pub struct ChooseRowsFn;

/// Returns one value from a list using a 1-based index.
///
/// `CHOOSE` selects from `value1, value2, ...` based on `index_num`.
///
/// # Remarks
/// - `index_num` is 1-based and is truncated to an integer.
/// - Indexes less than 1 or greater than the number of choices return `#VALUE!`.
/// - Numeric text and booleans are converted to numbers. Errors in `index_num` propagate.
/// - The selected argument is returned as-is, including non-text/non-numeric values.
/// - An array of indexes returns an array with one result per index. Single rows and columns
///   repeat to fill it, so `CHOOSE({1,2},B1:B3,A1:A3)` puts the two columns side by side.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Select a label"
/// formula: '=CHOOSE(2,"Low","Medium","High")'
/// expected: "Medium"
/// ```
///
/// ```yaml,sandbox
/// title: "Use numeric choices"
/// formula: '=CHOOSE(3,10,20,30,40)'
/// expected: 30
/// ```
///
/// ```yaml,sandbox
/// title: "Look up to the left"
/// grid:
///   A1: 10
///   B1: "a"
///   A2: 20
///   B2: "b"
/// formula: '=VLOOKUP("b",CHOOSE({1,2},B1:B2,A1:A2),2,FALSE)'
/// expected: 20
/// ```
///
/// ```yaml,docs
/// related:
///   - INDEX
///   - CHOOSECOLS
///   - CHOOSEROWS
/// faq:
///   - q: "How are decimal index_num values handled?"
///     a: "The index is truncated toward zero before selection, so CHOOSE(2.9,...) selects the second argument."
///   - q: "What error do I get for index_num 0 or too large?"
///     a: "CHOOSE returns #VALUE! when index_num is less than 1 or greater than the number of provided choices."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: CHOOSE
/// Type: ChooseFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: CHOOSE(arg1: number@scalar, arg2: any@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=Some(1),default=false}
/// Caps: PURE, LOOKUP, RETURNS_REFERENCE, SHORT_CIRCUIT
/// [formualizer-docgen:schema:end]
impl Function for ChooseFn {
    fn propagate_format(
        &self,
        result: &crate::traits::CalcValue<'_>,
    ) -> Option<crate::format::FormatId> {
        result.format_id()
    }

    fn name(&self) -> &'static str {
        "CHOOSE"
    }

    fn min_args(&self) -> usize {
        2
    }

    // SHORT_CIRCUIT: only the selected choice is evaluated; untaken choices
    // must not be materialized (see `Function::dispatch`).
    func_caps!(PURE, LOOKUP, SHORT_CIRCUIT, RETURNS_REFERENCE, MAY_SPILL);

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                // index_num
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
                // value1, value2, ... (variadic, any type)
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Any],
                    required: true,
                    by_ref: false, // Could be reference but we'll unwrap value or pass through
                    shape: ShapeKind::Scalar, // Treat each choice as scalar (top-left if range)
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: Some(1), // any number of choices after index
                    default: None,
                },
            ]
        });
        &SCHEMA
    }

    fn eval_reference<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Option<Result<formualizer_parse::parser::ReferenceType, ExcelError>> {
        resolution_to_reference(resolve_choose_reference_or_value(args, ctx))
    }

    fn resolve_reference_or_value<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
        _value_fallback: &dyn Fn() -> Result<crate::traits::CalcValue<'b>, ExcelError>,
    ) -> Result<FunctionResolution<'b>, ExcelError> {
        resolve_choose_reference_or_value(args, ctx)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        match choose_selection(args) {
            Ok(Selection::One(index)) => args[index].value(),
            Ok(Selection::Elementwise(selector)) => eval_array_choose(args, ctx, selector),
            Err(error) if !crate::traits::is_spreadsheet_error(&error) => Err(error),
            Err(error) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error))),
        }
    }
}

fn resolve_choose_reference_or_value<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Result<FunctionResolution<'b>, ExcelError> {
    match choose_selection(args) {
        Ok(Selection::One(index)) => args[index].resolve_reference_or_value(),
        Ok(Selection::Elementwise(selector)) => {
            eval_array_choose(args, ctx, selector).map(FunctionResolution::Value)
        }
        Err(error) if !crate::traits::is_spreadsheet_error(&error) => Err(error),
        Err(error) => Ok(FunctionResolution::Value(crate::traits::CalcValue::Scalar(
            LiteralValue::Error(error),
        ))),
    }
}

/// What `index_num` selects: one argument, or one argument per element.
enum Selection<'b> {
    One(usize),
    Elementwise(TailedOperand<'b>),
}

fn choose_selection<'b>(args: &[ArgumentHandle<'_, 'b>]) -> Result<Selection<'b>, ExcelError> {
    let [selector, _, ..] = args else {
        return Err(ExcelError::new_value());
    };
    let selector = TailedOperand::from_calc_value(selector.value()?);
    // An array of one element selects like a scalar, so it can still return a reference.
    if selector.dims() == (1, 1) {
        choose_index(&selector.get_core(0, 0), args.len()).map(Selection::One)
    } else {
        Ok(Selection::Elementwise(selector))
    }
}

fn choose_index(selector: &LiteralValue, arity: usize) -> Result<usize, ExcelError> {
    let index = crate::coercion::to_number_lenient(selector)? as usize;
    if !(1..arity).contains(&index) {
        return Err(ExcelError::new_value());
    }
    Ok(index)
}

/// `CHOOSE({1,2}, …)`: each element of the index picks the value at the same
/// position of its choice, and single rows and columns repeat. Choices that no
/// element picks are not evaluated.
#[inline(never)]
fn eval_array_choose<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
    selector: TailedOperand<'b>,
) -> Result<CalcValue<'b>, ExcelError> {
    let token = ctx.cancellation_token();
    let is_cancelled = || token.as_ref().is_some_and(CancelToken::is_cancelled);
    let mut poll = CancelPoll::new(&is_cancelled);
    poll.advance(0)?;
    let budget = ctx.materialized_array_cells();
    if let Some(error) = materialized_shape_too_large(selector.dims(), budget) {
        return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
    }

    let mut picked = vec![false; args.len()];
    let mut pick = |cell: &LiteralValue| -> Result<(), ExcelError> {
        poll.advance(1)?;
        match choose_index(cell, args.len()) {
            Ok(index) => picked[index] = true,
            Err(error) if !is_spreadsheet_error(&error) => return Err(error),
            Err(_) => {}
        }
        Ok(())
    };
    let (active_rows, active_cols) = selector.active_dims();
    for r in 0..active_rows {
        for c in 0..active_cols {
            pick(&selector.get_core(r, c))?;
        }
    }
    if let TailedOperand::Range(ref view) = selector {
        view.for_each_tail_entry(|cell, _| pick(cell))?;
    }

    // Slot 0 is the index itself; an unpicked choice only contributes a singleton shape.
    let mut operands = Vec::with_capacity(args.len());
    operands.push(selector);
    for (arg, picked) in args.iter().zip(&picked).skip(1) {
        operands.push(if *picked {
            TailedOperand::from_calc_value(arg.value()?)
        } else {
            TailedOperand::Scalar(LiteralValue::Empty)
        });
    }
    let shapes: Vec<_> = operands.iter().map(TailedOperand::dims).collect();
    let shape = match broadcast_shape(&shapes) {
        Ok(shape) => shape,
        Err(error) => return Ok(CalcValue::Scalar(LiteralValue::Error(error))),
    };
    if let Some(error) = materialized_shape_too_large(shape, budget) {
        return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
    }

    let at = |operand: &TailedOperand<'_>, pos: TailPos| match pos {
        TailPos::Core(r, c) => operand.get_core(r, c),
        TailPos::Right(r) => operand.get_right_tail(r),
        TailPos::Bottom(c) => operand.get_bottom_tail(c),
        TailPos::Corner => operand.get_corner_tail(),
    };
    let active = combined_active_dims(shape, &operands.iter().collect::<Vec<_>>());
    let view = build_tailed_range_view(
        shape,
        active,
        ctx.date_system(),
        ctx.cancellation_token(),
        budget,
        ctx.materialized_array_text_bytes(),
        |pos| {
            let value = match choose_index(&at(&operands[0], pos), operands.len()) {
                Ok(index) => at(&operands[index], pos),
                Err(error) => LiteralValue::Error(error),
            };
            match value {
                LiteralValue::Error(error) if !is_spreadsheet_error(&error) => Err(error),
                value => Ok(value),
            }
        },
    )?;
    Ok(CalcValue::Range(view))
}

/* ───────────────────────── CHOOSECOLS() / CHOOSEROWS() ───────────────────────── */

fn materialize_rows_2d<'b>(
    arg: &ArgumentHandle<'_, 'b>,
    ctx: &dyn FunctionContext<'b>,
) -> Result<Vec<Vec<formualizer_common::LiteralValue>>, ExcelError> {
    if let Ok(r) = arg.as_reference_or_eval() {
        let mut rows: Vec<Vec<LiteralValue>> = Vec::new();
        let sheet = ctx.current_sheet();
        let rv = ctx.resolve_range_view(&r, sheet)?;
        if let Some(error) = rv.materialization_error() {
            return Err(error);
        }
        rv.for_each_row(&mut |row| {
            rows.push(row.to_vec());
            Ok(())
        })?;
        Ok(rows)
    } else {
        let v = arg.value()?.into_literal();
        match v {
            LiteralValue::Array(a) => Ok(a),
            other => Ok(vec![vec![other]]),
        }
    }
}

/// Returns selected columns from an array or range.
///
/// `CHOOSECOLS` builds a new spilled array containing only the requested columns, in the
/// order provided.
///
/// # Remarks
/// - Column indexes are 1-based; negative indexes count from the end (`-1` is last column).
/// - Repeated indexes are allowed and duplicate columns in the output.
/// - Index `0` or out-of-bounds indexes return `#VALUE!`.
/// - The result spills as an array unless it collapses to a single cell.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Select first and third columns"
/// grid:
///   A1: "Name"
///   B1: "Dept"
///   C1: "Score"
///   A2: "Ana"
///   B2: "Ops"
///   C2: 91
/// formula: '=CHOOSECOLS(A1:C2,1,3)'
/// expected: [["Name","Score"],["Ana",91]]
/// ```
///
/// ```yaml,sandbox
/// title: "Select the last column with a negative index"
/// grid:
///   A1: 10
///   B1: 20
///   C1: 30
/// formula: '=CHOOSECOLS(A1:C1,-1)'
/// expected: 30
/// ```
///
/// ```yaml,docs
/// related:
///   - CHOOSEROWS
///   - TAKE
///   - DROP
/// faq:
///   - q: "How do negative column indexes work?"
///     a: "Negative indexes count from the right edge of the array, so -1 selects the last column, -2 the second-to-last, and so on."
///   - q: "What triggers #VALUE! in CHOOSECOLS?"
///     a: "Index 0 and any index whose absolute position falls outside the source width return #VALUE!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: CHOOSECOLS
/// Type: ChooseColsFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: CHOOSECOLS(arg1: range|any@range, arg2...: number@scalar)
/// Arg schema: arg1{kinds=range|any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=Some(1),default=false}
/// Caps: PURE, LOOKUP
/// [formualizer-docgen:schema:end]
impl Function for ChooseColsFn {
    func_caps!(PURE, LOOKUP, MAY_SPILL);
    fn name(&self) -> &'static str {
        "CHOOSECOLS"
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
                    kinds: smallvec::smallvec![ArgKind::Range, ArgKind::Any],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // col_num1 and subsequent
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: Some(1),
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
        let view = args[0].range_view_or_scalar()?;
        let (rows, cols) = view.dims();
        if rows == 0 || cols == 0 {
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        let mut indices: Vec<usize> = Vec::new();
        for a in &args[1..] {
            let v = a.value()?.into_literal();
            if let LiteralValue::Error(e) = v {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
            }
            let raw = match v {
                LiteralValue::Int(i) => i,
                LiteralValue::Number(n) => n as i64,
                _ => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                        ExcelError::new(ExcelErrorKind::Value),
                    )));
                }
            };
            if raw == 0 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }
            let adj = if raw > 0 {
                raw - 1
            } else {
                (cols as i64) + raw
            };
            if adj < 0 || adj as usize >= cols {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }
            indices.push(adj as usize);
        }
        // The cell budget does not bound text, and a repeated index copies a
        // column again (`CHOOSECOLS(x,1,1,1)`): charge every copied element.
        let mut text = crate::engine::resource_ledger::ArrayTextMeter::new(
            _ctx.materialized_array_text_bytes(),
        );
        let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(rows);
        for r in 0..rows {
            let mut new_row = Vec::with_capacity(indices.len());
            for &c in &indices {
                let value = view.get_cell(r, c);
                if let Err(error) = text.charge(&value) {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
                new_row.push(value);
            }
            out.push(new_row);
        }

        Ok(collapse_if_scalar(out, _ctx.date_system()))
    }
}

/// Returns selected rows from an array or range.
///
/// `CHOOSEROWS` builds a new spilled array containing only the requested rows, in the
/// order provided.
///
/// # Remarks
/// - Row indexes are 1-based; negative indexes count from the end (`-1` is last row).
/// - Repeated indexes are allowed and duplicate rows in the output.
/// - Index `0` or out-of-bounds indexes return `#VALUE!`.
/// - The result spills as an array unless it collapses to a single cell.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Pick first and last rows"
/// grid:
///   A1: "Jan"
///   A2: "Feb"
///   A3: "Mar"
/// formula: '=CHOOSEROWS(A1:A3,1,-1)'
/// expected: [["Jan"],["Mar"]]
/// ```
///
/// ```yaml,sandbox
/// title: "Duplicate a row in output"
/// grid:
///   A1: 5
///   A2: 9
/// formula: '=CHOOSEROWS(A1:A2,2,2)'
/// expected: [[9],[9]]
/// ```
///
/// ```yaml,docs
/// related:
///   - CHOOSECOLS
///   - TAKE
///   - DROP
/// faq:
///   - q: "Can I return rows in a custom order?"
///     a: "Yes. CHOOSEROWS returns rows in the exact order of the supplied indexes, and repeated indexes duplicate rows."
///   - q: "When does CHOOSEROWS return #VALUE!?"
///     a: "It returns #VALUE! for index 0 and for row indexes outside the source height after applying negative-index conversion."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: CHOOSEROWS
/// Type: ChooseRowsFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: CHOOSEROWS(arg1: range|any@range, arg2...: number@scalar)
/// Arg schema: arg1{kinds=range|any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=Some(1),default=false}
/// Caps: PURE, LOOKUP
/// [formualizer-docgen:schema:end]
impl Function for ChooseRowsFn {
    func_caps!(PURE, LOOKUP, MAY_SPILL);
    fn name(&self) -> &'static str {
        "CHOOSEROWS"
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
                    kinds: smallvec::smallvec![ArgKind::Range, ArgKind::Any],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Range,
                    coercion: CoercionPolicy::None,
                    max: None,
                    repeating: None,
                    default: None,
                },
                // row_num1...
                ArgSchema {
                    kinds: smallvec::smallvec![ArgKind::Number],
                    required: true,
                    by_ref: false,
                    shape: ShapeKind::Scalar,
                    coercion: CoercionPolicy::NumberLenientText,
                    max: None,
                    repeating: Some(1),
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
        let view = args[0].range_view_or_scalar()?;
        let (rows, cols) = view.dims();
        if rows == 0 || cols == 0 {
            return Ok(crate::traits::CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(vec![], _ctx.date_system()),
            ));
        }

        let mut indices: Vec<usize> = Vec::new();
        for a in &args[1..] {
            let v = a.value()?.into_literal();
            if let LiteralValue::Error(e) = v {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
            }
            let raw = match v {
                LiteralValue::Int(i) => i,
                LiteralValue::Number(n) => n as i64,
                _ => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                        ExcelError::new(ExcelErrorKind::Value),
                    )));
                }
            };
            if raw == 0 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }
            let adj = if raw > 0 {
                raw - 1
            } else {
                (rows as i64) + raw
            };
            if adj < 0 || adj as usize >= rows {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }
            indices.push(adj as usize);
        }
        // The cell budget does not bound text, and a repeated index copies a
        // row again (`CHOOSEROWS(x,1,1,1)`): charge every copied element.
        let mut text = crate::engine::resource_ledger::ArrayTextMeter::new(
            _ctx.materialized_array_text_bytes(),
        );
        let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(indices.len());
        for &r in &indices {
            let mut row_vals = Vec::with_capacity(cols);
            for c in 0..cols {
                let value = view.get_cell(r, c);
                if let Err(error) = text.charge(&value) {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
                row_vals.push(value);
            }
            out.push(row_vals);
        }

        Ok(collapse_if_scalar(out, _ctx.date_system()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::{ASTNode, ASTNodeType, ReferenceType};
    use std::sync::Arc;

    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    #[test]
    fn choose_basic() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "CHOOSE").unwrap();

        // CHOOSE(2, "A", "B", "C") -> "B"
        let two = lit(LiteralValue::Int(2));
        let a = lit(LiteralValue::Text("A".into()));
        let b = lit(LiteralValue::Text("B".into()));
        let c = lit(LiteralValue::Text("C".into()));

        let args = vec![
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
            ArgumentHandle::new(&c, &ctx),
        ];

        let result = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Text("B".into()));
    }

    #[test]
    fn choose_numeric_values() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "CHOOSE").unwrap();

        // CHOOSE(3, 10, 20, 30, 40) -> 30
        let three = lit(LiteralValue::Int(3));
        let ten = lit(LiteralValue::Int(10));
        let twenty = lit(LiteralValue::Int(20));
        let thirty = lit(LiteralValue::Int(30));
        let forty = lit(LiteralValue::Int(40));

        let args = vec![
            ArgumentHandle::new(&three, &ctx),
            ArgumentHandle::new(&ten, &ctx),
            ArgumentHandle::new(&twenty, &ctx),
            ArgumentHandle::new(&thirty, &ctx),
            ArgumentHandle::new(&forty, &ctx),
        ];

        let result = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Int(30));
    }

    #[test]
    fn choose_out_of_range() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "CHOOSE").unwrap();

        // CHOOSE(5, "A", "B", "C") -> #VALUE! (only 3 choices)
        let five = lit(LiteralValue::Int(5));
        let a = lit(LiteralValue::Text("A".into()));
        let b = lit(LiteralValue::Text("B".into()));
        let c = lit(LiteralValue::Text("C".into()));

        let args = vec![
            ArgumentHandle::new(&five, &ctx),
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
            ArgumentHandle::new(&c, &ctx),
        ];

        let result = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(matches!(result, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value));

        // CHOOSE(0, "A", "B") -> #VALUE! (index must be >= 1)
        let zero = lit(LiteralValue::Int(0));
        let args2 = vec![
            ArgumentHandle::new(&zero, &ctx),
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
        ];

        let result2 = f
            .dispatch(&args2, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(matches!(result2, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value));
    }

    #[test]
    fn choose_len_boundary_value_path() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "CHOOSE").unwrap();

        let a = lit(LiteralValue::Text("A".into()));
        let b = lit(LiteralValue::Text("B".into()));

        // CHOOSE(len, ...): the last choice is the highest valid index.
        let two = lit(LiteralValue::Int(2));
        let args = vec![
            ArgumentHandle::new(&two, &ctx),
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
        ];
        let result = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Text("B".into()));

        // CHOOSE(len + 1, ...): exactly one past the last choice must be
        // #VALUE!, not an out-of-bounds argument access. A bound widened by
        // one panics here while every wider overflow still errors.
        let three = lit(LiteralValue::Int(3));
        let args = vec![
            ArgumentHandle::new(&three, &ctx),
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
        ];
        let result = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(matches!(result, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value));
    }

    #[test]
    fn choose_decimal_index() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "CHOOSE").unwrap();

        // CHOOSE(2.7, "A", "B", "C") -> "B" (truncates to 2)
        let two_seven = lit(LiteralValue::Number(2.7));
        let a = lit(LiteralValue::Text("A".into()));
        let b = lit(LiteralValue::Text("B".into()));
        let c = lit(LiteralValue::Text("C".into()));

        let args = vec![
            ArgumentHandle::new(&two_seven, &ctx),
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
            ArgumentHandle::new(&c, &ctx),
        ];

        let result = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Text("B".into()));
    }

    #[test]
    fn choose_text_index_numeric_string() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "CHOOSE").unwrap();
        let two_txt = lit(LiteralValue::Text("2".into()));
        let a = lit(LiteralValue::Text("A".into()));
        let b = lit(LiteralValue::Text("B".into()));
        let c = lit(LiteralValue::Text("C".into()));
        let args = vec![
            ArgumentHandle::new(&two_txt, &ctx),
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
            ArgumentHandle::new(&c, &ctx),
        ];
        let result = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(result, LiteralValue::Text("B".into()));
    }

    #[test]
    fn choose_decimal_less_than_one() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseFn));
        let ctx = wb.interpreter();
        let f = ctx.context.get_function("", "CHOOSE").unwrap();
        let zero_nine = lit(LiteralValue::Number(0.9));
        let a = lit(LiteralValue::Text("A".into()));
        let b = lit(LiteralValue::Text("B".into()));
        let args = vec![
            ArgumentHandle::new(&zero_nine, &ctx),
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
        ];
        let result = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert!(matches!(result, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value));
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

    #[test]
    fn choosecols_basic_and_negative_and_duplicates() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseColsFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Int(3))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "C2", LiteralValue::Int(30));
        let ctx = wb.interpreter();
        let arr = range("A1:C2", 1, 1, 2, 3);
        let f = ctx.context.get_function("", "CHOOSECOLS").unwrap();
        let one = lit(LiteralValue::Int(1));
        let three = lit(LiteralValue::Int(3));
        let neg_one = lit(LiteralValue::Int(-1));
        // pick first & third (positive indices)
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&one, &ctx),
            ArgumentHandle::new(&three, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 2);
                assert_eq!(
                    a[0],
                    vec![LiteralValue::Number(1.0), LiteralValue::Number(3.0)]
                );
            }
            other => panic!("expected array got {other:?}"),
        }
        // negative -1 -> last col only
        let args_neg = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&neg_one, &ctx),
        ];
        let v2 = f
            .dispatch(&args_neg, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v2 {
            LiteralValue::Array(a) => {
                assert_eq!(a[0], vec![LiteralValue::Number(3.0)]);
            }
            other => panic!("expected array last col got {other:?}"),
        }
        // duplicates (1,1)
        let args_dup = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&one, &ctx),
            ArgumentHandle::new(&one, &ctx),
        ];
        let v3 = f
            .dispatch(&args_dup, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v3 {
            LiteralValue::Array(a) => {
                assert_eq!(
                    a[0],
                    vec![LiteralValue::Number(1.0), LiteralValue::Number(1.0)]
                );
            }
            other => panic!("expected dup cols got {other:?}"),
        }
    }

    #[test]
    fn choosecols_out_of_range() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseColsFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(2));
        let ctx = wb.interpreter();
        let arr = range("A1:B1", 1, 1, 1, 2);
        let f = ctx.context.get_function("", "CHOOSECOLS").unwrap();
        let three = lit(LiteralValue::Int(3));
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&three, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Value),
            other => panic!("expected #VALUE! got {other:?}"),
        }
    }

    #[test]
    fn chooserows_basic_and_negative() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseRowsFn));
        let wb = wb
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(100))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(200));
        let ctx = wb.interpreter();
        let arr = range("A1:B3", 1, 1, 3, 2);
        let f = ctx.context.get_function("", "CHOOSEROWS").unwrap();
        let one = lit(LiteralValue::Int(1));
        let neg_one = lit(LiteralValue::Int(-1));
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&one, &ctx),
            ArgumentHandle::new(&neg_one, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Array(a) => {
                assert_eq!(a.len(), 2);
                assert_eq!(a[0][0], LiteralValue::Number(1.0));
                assert_eq!(a[1][0], LiteralValue::Number(100.0));
            }
            other => panic!("expected array got {other:?}"),
        }
    }

    #[test]
    fn chooserows_out_of_range() {
        let wb = TestWorkbook::new().with_function(Arc::new(ChooseRowsFn));
        let wb = wb.with_cell_a1("Sheet1", "A1", LiteralValue::Int(1));
        let ctx = wb.interpreter();
        let arr = range("A1:A1", 1, 1, 1, 1);
        let f = ctx.context.get_function("", "CHOOSEROWS").unwrap();
        let two = lit(LiteralValue::Int(2));
        let args = vec![
            ArgumentHandle::new(&arr, &ctx),
            ArgumentHandle::new(&two, &ctx),
        ];
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        match v {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Value),
            other => panic!("expected #VALUE! got {other:?}"),
        }
    }

    fn eval_with_columns(formula: &str) -> LiteralValue {
        crate::builtins::load_builtins();
        let mut wb = TestWorkbook::new();
        for (row, (number, key)) in [(10, "a"), (20, "b"), (30, "c")].into_iter().enumerate() {
            let row = row as u32 + 1;
            wb = wb
                .with_cell_a1("Sheet1", format!("A{row}"), LiteralValue::Int(number))
                .with_cell_a1("Sheet1", format!("B{row}"), LiteralValue::Text(key.into()));
        }
        let ast = formualizer_parse::parser::Parser::new(formula)
            .unwrap()
            .parse()
            .unwrap();
        wb.interpreter().evaluate_ast(&ast).unwrap().into_literal()
    }

    fn number(value: &LiteralValue) -> f64 {
        crate::coercion::to_number_lenient(value).unwrap_or_else(|_| panic!("{value:?}"))
    }

    #[test]
    fn choose_array_index_picks_per_element() {
        for (formula, expected) in [
            (r#"=VLOOKUP("b",CHOOSE({1,2},B1:B3,A1:A3),2,FALSE)"#, 20.0),
            // Whole columns stay cheap: only their used part is built.
            (r#"=VLOOKUP("c",CHOOSE({1,2},B:B,A:A),2,FALSE)"#, 30.0),
            ("=ROWS(CHOOSE({1,2},B1:B3,A1:A3))", 3.0),
            ("=COLUMNS(CHOOSE({1,2},B1:B3,A1:A3))", 2.0),
            ("=SUM(CHOOSE({1,2},10,20))", 30.0),
            ("=SUM(CHOOSE({1;2;1},10,20))", 40.0),
            ("=SUM(CHOOSE({1,2},A1:A3,1))", 63.0),
            // The index can be a range as well.
            ("=SUM(CHOOSE(A1:A3/10,1,2,4))", 7.0),
        ] {
            assert_eq!(number(&eval_with_columns(formula)), expected, "{formula}");
        }
    }

    #[test]
    fn choose_array_index_keeps_errors_in_their_cells() {
        let LiteralValue::Array(rows) = eval_with_columns("=CHOOSE({1,3,0},10,20)") else {
            panic!("expected an array");
        };
        assert_eq!(rows[0][0], LiteralValue::Number(10.0));
        for cell in &rows[0][1..] {
            assert!(
                matches!(cell, LiteralValue::Error(error) if error.kind == ExcelErrorKind::Value),
                "{cell:?}"
            );
        }
    }

    #[test]
    fn choose_array_index_does_not_evaluate_unpicked_choices() {
        // 1/0 is never picked, so nothing in the result is an error.
        assert_eq!(
            number(&eval_with_columns("=SUM(CHOOSE({1,3},10,1/0,20))")),
            30.0
        );
        // An array of one element still returns a reference.
        assert_eq!(number(&eval_with_columns("=ROW(CHOOSE({2},A1,A3))")), 3.0);
    }
}
