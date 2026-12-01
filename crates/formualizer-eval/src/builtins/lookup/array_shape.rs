//! Dynamic array shape helpers.

use super::super::utils::{
    collapse_if_scalar, generate_array, positive_array_dimension, single_value,
};
use crate::args::{ArgSchema, CoercionPolicy, ShapeKind};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ArgKind, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;

/// Converts an array or range into a single column.
///
/// Flattens input values into one column, with options to ignore blanks/errors
/// and to scan by row or by column.
///
/// # Remarks
/// - `ignore` values are `0` keep all, `1` ignore blanks, `2` ignore errors, `3` ignore both.
/// - `scan_by_column` defaults to FALSE, so values are read row by row.
///
/// ```yaml,sandbox
/// title: "Flatten row by row"
/// formula: "=TOCOL({1,2;3,4})"
/// expected: [[1],[2],[3],[4]]
/// ```
///
/// ```yaml,sandbox
/// title: "Scan by column"
/// formula: "=TOCOL({1,2;3,4},0,TRUE)"
/// expected: [[1],[3],[2],[4]]
/// ```
///
/// ```yaml,docs
/// related:
///   - TOROW
///   - HSTACK
///   - VSTACK
/// faq:
///   - q: "Can TOCOL filter blanks and errors?"
///     a: "Yes. Use the ignore argument to drop blanks, errors, or both."
/// ```
#[derive(Debug)]
pub struct ToColFn;

/// Converts an array or range into a single row.
///
/// Flattens input values into one row, with options to ignore blanks/errors and
/// to scan by row or by column.
///
/// # Remarks
/// - `ignore` values are `0` keep all, `1` ignore blanks, `2` ignore errors, `3` ignore both.
/// - `scan_by_column` defaults to FALSE, so values are read row by row.
///
/// ```yaml,sandbox
/// title: "Flatten to row"
/// formula: "=TOROW({1,2;3,4})"
/// expected: [[1,2,3,4]]
/// ```
///
/// ```yaml,sandbox
/// title: "Scan by column"
/// formula: "=TOROW({1,2;3,4},0,TRUE)"
/// expected: [[1,3,2,4]]
/// ```
///
/// ```yaml,docs
/// related:
///   - TOCOL
///   - HSTACK
///   - VSTACK
/// faq:
///   - q: "Does TOROW preserve row order by default?"
///     a: "Yes. The default scan order is row-major."
/// ```
#[derive(Debug)]
pub struct ToRowFn;

fn schema() -> &'static [ArgSchema] {
    use std::sync::LazyLock;
    static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
        vec![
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
            ArgSchema {
                kinds: smallvec::smallvec![ArgKind::Logical, ArgKind::Number],
                required: false,
                by_ref: false,
                shape: ShapeKind::Scalar,
                coercion: CoercionPolicy::None,
                max: None,
                repeating: None,
                default: Some(LiteralValue::Boolean(false)),
            },
        ]
    });
    &SCHEMA
}

fn materialize_arg<'b>(arg: &ArgumentHandle<'_, 'b>) -> Result<Vec<Vec<LiteralValue>>, ExcelError> {
    if let Ok(view) = arg.range_view() {
        if let Some(error) = view.materialization_error() {
            return Err(error);
        }
        let mut rows = Vec::new();
        view.for_each_row(&mut |row| {
            rows.push(row.to_vec());
            Ok(())
        })?;
        return Ok(rows);
    }

    Ok(match arg.value()?.into_literal() {
        LiteralValue::Array(rows) => rows,
        v => vec![vec![v]],
    })
}

fn ignore_mode<'b>(args: &[ArgumentHandle<'_, 'b>]) -> Result<i64, ExcelError> {
    if args.len() < 2 {
        return Ok(0);
    }
    let raw = args[1].value()?.into_literal();
    let n = match raw {
        LiteralValue::Int(i) => i,
        LiteralValue::Number(n) => n as i64,
        LiteralValue::Error(e) => return Err(e),
        other => crate::coercion::to_number_lenient(&other)? as i64,
    };
    if !(0..=3).contains(&n) {
        return Err(
            ExcelError::new(ExcelErrorKind::Value).with_message("ignore must be 0, 1, 2, or 3")
        );
    }
    Ok(n)
}

fn scan_by_column<'b>(args: &[ArgumentHandle<'_, 'b>]) -> Result<bool, ExcelError> {
    if args.len() < 3 {
        return Ok(false);
    }
    crate::coercion::to_logical(&args[2].value()?.into_literal())
}

fn include_cell(v: &LiteralValue, ignore: i64) -> bool {
    let is_blank = matches!(v, LiteralValue::Empty);
    let is_error = matches!(v, LiteralValue::Error(_));
    match ignore {
        1 => !is_blank,
        2 => !is_error,
        3 => !is_blank && !is_error,
        _ => true,
    }
}

fn flatten_array<'b>(args: &[ArgumentHandle<'_, 'b>]) -> Result<Vec<LiteralValue>, ExcelError> {
    if args.is_empty() || args.len() > 3 {
        return Err(ExcelError::new(ExcelErrorKind::Value));
    }
    let data = materialize_arg(&args[0])?;
    let ignore = ignore_mode(args)?;
    let scan_by_col = scan_by_column(args)?;

    let rows = data.len();
    let cols = data.iter().map(Vec::len).max().unwrap_or(0);
    let mut flat = Vec::with_capacity(rows.saturating_mul(cols));

    if scan_by_col {
        for c in 0..cols {
            for row in &data {
                let v = row.get(c).cloned().unwrap_or(LiteralValue::Empty);
                if include_cell(&v, ignore) {
                    flat.push(v);
                }
            }
        }
    } else {
        for row in &data {
            for c in 0..cols {
                let v = row.get(c).cloned().unwrap_or(LiteralValue::Empty);
                if include_cell(&v, ignore) {
                    flat.push(v);
                }
            }
        }
    }

    if flat.is_empty() {
        return Err(ExcelError::new(ExcelErrorKind::Calc)
            .with_message("TOCOL/TOROW returned an empty array"));
    }
    Ok(flat)
}

/// [formualizer-docgen:schema:start]
/// Name: TOCOL
/// Type: ToColFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: TOCOL(arg1: range|any@range, arg2?: number@scalar, arg3?...: logical|number@scalar)
/// Arg schema: arg1{kinds=range|any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg3{kinds=logical|number,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ToColFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "TOCOL"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        schema()
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        match flatten_array(args) {
            Ok(flat) => Ok(collapse_if_scalar(
                flat.into_iter().map(|v| vec![v]).collect(),
                ctx.date_system(),
            )),
            Err(e) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        }
    }
}

/// [formualizer-docgen:schema:start]
/// Name: TOROW
/// Type: ToRowFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: TOROW(arg1: range|any@range, arg2?: number@scalar, arg3?...: logical|number@scalar)
/// Arg schema: arg1{kinds=range|any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=true}; arg3{kinds=logical|number,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=true}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ToRowFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "TOROW"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        schema()
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        match flatten_array(args) {
            Ok(flat) => Ok(collapse_if_scalar(vec![flat], ctx.date_system())),
            Err(e) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        }
    }
}

fn reshape_schema(count: usize) -> &'static [ArgSchema] {
    static SCHEMA: std::sync::LazyLock<[ArgSchema; 4]> = std::sync::LazyLock::new(|| {
        let array = ArgSchema {
            shape: ShapeKind::Array,
            ..ArgSchema::any()
        };
        let optional = ArgSchema {
            required: false,
            ..ArgSchema::any()
        };
        [array, ArgSchema::any(), optional.clone(), optional]
    });
    &SCHEMA[..count]
}

fn padding(arg: Option<&ArgumentHandle<'_, '_>>) -> Result<LiteralValue, ExcelError> {
    let Some(arg) = arg.filter(|arg| !arg.is_omitted()) else {
        return Ok(LiteralValue::Error(ExcelError::new_na()));
    };
    single_value(arg.value()?).ok_or_else(ExcelError::new_value)
}

fn wrap<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
    by_row: bool,
) -> Result<CalcValue<'b>, ExcelError> {
    let [vector, count, rest @ ..] = args else {
        return Err(ExcelError::new_value());
    };
    if rest.len() > 1 {
        return Err(ExcelError::new_value());
    }
    let input = vector.range_view_or_scalar()?;
    let (rows, cols) = input.dims();
    if rows > 1 && cols > 1 {
        return Err(ExcelError::new_value().with_message("Expected a one-dimensional vector"));
    }
    let len = rows.max(cols);
    if rows == 0 || cols == 0 {
        return Err(ExcelError::new(ExcelErrorKind::Calc).with_message("Empty vector"));
    }
    let count = usize::try_from(positive_array_dimension(count)?)
        .unwrap_or(usize::MAX)
        .min(len);
    let wraps = len.div_ceil(count);
    let shape = if by_row {
        (wraps, count)
    } else {
        (count, wraps)
    };
    let pad = padding(rest.first())?;
    generate_array(shape, ctx, |r, c| {
        let i = if by_row { r * count + c } else { c * count + r };
        Ok(if i >= len {
            pad.clone()
        } else if rows == 1 {
            input.get_cell(0, i)
        } else {
            input.get_cell(i, 0)
        })
    })
}

fn expand<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Result<CalcValue<'b>, ExcelError> {
    let [array, rows, rest @ ..] = args else {
        return Err(ExcelError::new_value());
    };
    if rest.len() > 2 {
        return Err(ExcelError::new_value());
    }
    let input = array.range_view_or_scalar()?;
    let (input_rows, input_cols) = input.dims();
    let dimension = |arg: Option<&ArgumentHandle<'_, '_>>, default| {
        let Some(arg) = arg.filter(|arg| !arg.is_omitted()) else {
            return Ok(default);
        };
        usize::try_from(positive_array_dimension(arg)?).map_err(|_| ExcelError::new_num())
    };
    let rows = dimension(Some(rows), input_rows)?;
    let cols = dimension(rest.first(), input_cols)?;
    if rows < input_rows || cols < input_cols {
        return Err(
            ExcelError::new_value().with_message("EXPAND dimensions cannot shrink the input")
        );
    }
    let pad = padding(rest.get(1))?;
    // The pad value fills every new cell: when that text alone is over the
    // array text budget, refuse before any of it is copied.
    if let LiteralValue::Text(text) = &pad {
        let padded = (rows as u64)
            .saturating_mul(cols as u64)
            .saturating_sub((input_rows as u64).saturating_mul(input_cols as u64));
        crate::engine::resource_ledger::ArrayTextMeter::new(ctx.materialized_array_text_bytes())
            .charge_bytes(text.len() as u64, padded)?;
    }
    generate_array((rows, cols), ctx, |r, c| {
        Ok(if r < input_rows && c < input_cols {
            input.get_cell(r, c)
        } else {
            pad.clone()
        })
    })
}

#[derive(Debug)]
struct WrapRowsFn;

/// Wraps a row or column vector into rows.
///
/// ```yaml,sandbox
/// formula: "=WRAPROWS({1,2,3,4,5},2,0)"
/// expected: [[1,2],[3,4],[5,0]]
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: WRAPROWS
/// Type: WrapRowsFn
/// Min args: 2
/// Max args: 3
/// Variadic: false
/// Signature: WRAPROWS(arg1: any@array, arg2: any@scalar, arg3?: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=array,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for WrapRowsFn {
    func_caps!(PURE, MAY_SPILL);

    fn name(&self) -> &'static str {
        "WRAPROWS"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        reshape_schema(3)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        wrap(args, ctx, true)
    }
}

#[derive(Debug)]
struct WrapColsFn;

/// Wraps a row or column vector into columns.
///
/// ```yaml,sandbox
/// formula: "=WRAPCOLS({1,2,3,4,5},2,0)"
/// expected: [[1,3,5],[2,4,0]]
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: WRAPCOLS
/// Type: WrapColsFn
/// Min args: 2
/// Max args: 3
/// Variadic: false
/// Signature: WRAPCOLS(arg1: any@array, arg2: any@scalar, arg3?: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=array,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for WrapColsFn {
    func_caps!(PURE, MAY_SPILL);

    fn name(&self) -> &'static str {
        "WRAPCOLS"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        reshape_schema(3)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        wrap(args, ctx, false)
    }
}

#[derive(Debug)]
struct ExpandFn;

/// Pads an array to the given dimensions.
///
/// ```yaml,sandbox
/// formula: "=EXPAND({1;2},3,2,0)"
/// expected: [[1,0],[2,0],[0,0]]
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: EXPAND
/// Type: ExpandFn
/// Min args: 2
/// Max args: 4
/// Variadic: false
/// Signature: EXPAND(arg1: any@array, arg2: any@scalar, arg3?: any@scalar, arg4?: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=array,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg4{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ExpandFn {
    func_caps!(PURE, MAY_SPILL);

    fn name(&self) -> &'static str {
        "EXPAND"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        reshape_schema(4)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        expand(args, ctx)
    }
}

pub fn register_builtins() {
    use crate::function_registry::register_builtin;
    use std::sync::Arc;

    register_builtin(Arc::new(ToColFn));
    register_builtin(Arc::new(ToRowFn));
    register_builtin(Arc::new(WrapRowsFn));
    register_builtin(Arc::new(WrapColsFn));
    register_builtin(Arc::new(ExpandFn));
}

#[cfg(test)]
mod tests {
    use crate::builtins::logical::{FalseFn, TrueFn};
    use crate::test_workbook::TestWorkbook;
    use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
    use formualizer_parse::parser::parse;
    use std::sync::Arc;

    fn eval(formula: &str) -> LiteralValue {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(super::ToColFn))
            .with_function(Arc::new(super::ToRowFn))
            .with_function(Arc::new(TrueFn))
            .with_function(Arc::new(FalseFn));
        let interp = wb.interpreter();
        let ast = parse(formula).expect("parse");
        interp.evaluate_ast(&ast).expect("eval").into_literal()
    }

    #[test]
    fn tocol_flattens_rows_by_default() {
        assert_eq!(
            eval("=TOCOL({1,2;3,4})"),
            LiteralValue::Array(vec![
                vec![LiteralValue::Number(1.0)],
                vec![LiteralValue::Number(2.0)],
                vec![LiteralValue::Number(3.0)],
                vec![LiteralValue::Number(4.0)],
            ])
        );
    }

    #[test]
    fn torow_can_scan_by_column() {
        assert_eq!(
            eval("=TOROW({1,2;3,4},0,TRUE)"),
            LiteralValue::Array(vec![vec![
                LiteralValue::Number(1.0),
                LiteralValue::Number(3.0),
                LiteralValue::Number(2.0),
                LiteralValue::Number(4.0),
            ]])
        );
    }

    #[test]
    fn ignores_blanks_and_errors() {
        let value = eval("=TOROW({1,#N/A;\"\",2},2,FALSE)");
        assert_eq!(
            value,
            LiteralValue::Array(vec![vec![
                LiteralValue::Number(1.0),
                LiteralValue::Text(String::new()),
                LiteralValue::Number(2.0),
            ]])
        );

        let value = eval("=TOROW({#N/A},2)");
        assert!(matches!(value, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Calc));
    }

    #[test]
    fn rejects_invalid_ignore_mode() {
        let value = eval("=TOCOL({1,2},4)");
        assert!(matches!(
            value,
            LiteralValue::Error(ExcelError {
                kind: ExcelErrorKind::Value,
                ..
            })
        ));
    }
}
