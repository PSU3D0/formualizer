//! Array operations driven by a spreadsheet callable.

use super::super::utils::{
    CancelPoll, generate_array, materialized_shape_too_large, positive_array_dimension,
    single_value,
};
use crate::args::ArgSchema;
use crate::function::{FnCaps, Function};
use crate::traits::{
    ArgumentHandle, CalcValue, CustomCallable, FunctionContext, is_spreadsheet_error,
};
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use std::sync::{Arc, LazyLock};

static ARGS: LazyLock<[ArgSchema; 3]> = LazyLock::new(|| std::array::from_fn(|_| ArgSchema::any()));

fn callable(
    arg: &ArgumentHandle<'_, '_>,
    arity: usize,
) -> Result<Arc<dyn CustomCallable>, ExcelError> {
    match arg.value()? {
        CalcValue::Callable(callable) if callable.arity() == arity => Ok(callable),
        CalcValue::Scalar(LiteralValue::Error(error)) => Err(error),
        _ => Err(ExcelError::new_value()
            .with_message(format!("Expected a LAMBDA with {arity} parameter(s)"))),
    }
}

fn apply<'b>(
    arg: &ArgumentHandle<'_, 'b>,
    name: &str,
    callable: &dyn CustomCallable,
    values: &[LiteralValue],
) -> Result<CalcValue<'b>, ExcelError> {
    match arg.invoke_callable(name, callable, values) {
        Err(error) if is_spreadsheet_error(&error) => {
            Ok(CalcValue::Scalar(LiteralValue::Error(error)))
        }
        Ok(CalcValue::Scalar(LiteralValue::Error(error))) if !is_spreadsheet_error(&error) => {
            Err(error)
        }
        result => result,
    }
}

fn scalar_result(value: CalcValue<'_>) -> Result<LiteralValue, ExcelError> {
    single_value(value).ok_or_else(|| {
        ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA must return a single value")
    })
}

fn by_axis<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
    by_row: bool,
) -> Result<CalcValue<'b>, ExcelError> {
    let [array, lambda] = args else {
        return Err(ExcelError::new_value());
    };
    let input = array.range_view_or_scalar()?;
    let callable = callable(lambda, 1)?;
    let (rows, cols) = input.dims();
    let (shape, slice_shape, name) = if by_row {
        ((rows, 1), (1, cols), "BYROW")
    } else {
        ((1, cols), (rows, 1), "BYCOL")
    };
    if let Some(error) = materialized_shape_too_large(slice_shape, ctx.materialized_array_cells()) {
        return Err(error);
    }
    let token = ctx.cancellation_token();
    let is_cancelled = || token.as_ref().is_some_and(|token| token.is_cancelled());
    let mut poll = CancelPoll::new(&is_cancelled);
    generate_array(shape, ctx, |row, col| {
        // A slice always retains its orientation, even when it is 1 × 1.
        let mut slice = Vec::with_capacity(slice_shape.0);
        for r in 0..slice_shape.0 {
            let mut cells = Vec::with_capacity(slice_shape.1);
            for c in 0..slice_shape.1 {
                poll.advance(1)?;
                cells.push(input.get_cell(row + r, col + c));
            }
            slice.push(cells);
        }
        scalar_result(apply(
            lambda,
            name,
            callable.as_ref(),
            &[LiteralValue::Array(slice)],
        )?)
    })
}

fn map<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Result<CalcValue<'b>, ExcelError> {
    let (lambda, arrays) = args
        .split_last()
        .filter(|(_, arrays)| !arrays.is_empty())
        .ok_or_else(ExcelError::new_value)?;
    let callable = callable(lambda, arrays.len())?;
    let inputs = arrays
        .iter()
        .map(ArgumentHandle::range_view_or_scalar)
        .collect::<Result<Vec<_>, _>>()?;
    let (rows, cols) = inputs.iter().fold((0, 0), |(rows, cols), input| {
        let (r, c) = input.dims();
        (rows.max(r), cols.max(c))
    });
    let mut values = Vec::with_capacity(inputs.len());
    generate_array((rows, cols), ctx, |row, col| {
        values.clear();
        for input in &inputs {
            let (r, c) = input.dims();
            values.push(if row < r && col < c {
                input.get_cell(row, col)
            } else {
                LiteralValue::Error(ExcelError::new_na())
            });
        }
        scalar_result(apply(lambda, "MAP", callable.as_ref(), &values)?)
    })
}

fn fold<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
    scan: bool,
) -> Result<CalcValue<'b>, ExcelError> {
    let (initial, array, lambda) = match args {
        [array, lambda] => (None, array, lambda),
        [initial, array, lambda] => (Some(initial).filter(|arg| !arg.is_omitted()), array, lambda),
        _ => return Err(ExcelError::new_value()),
    };
    let input = array.range_view_or_scalar()?;
    let callable = callable(lambda, 2)?;
    let (rows, cols) = input.dims();
    let name = if scan { "SCAN" } else { "REDUCE" };
    let mut acc = initial.map(ArgumentHandle::value).transpose()?;
    let step = |acc: Option<CalcValue<'b>>, row, col| {
        let value = input.get_cell(row, col);
        match acc {
            Some(acc) => apply(
                lambda,
                name,
                callable.as_ref(),
                &[acc.into_literal(), value],
            ),
            None => Ok(CalcValue::Scalar(value)),
        }
    };
    if scan {
        return generate_array((rows, cols), ctx, |row, col| {
            let result = scalar_result(step(acc.take(), row, col)?)?;
            acc = Some(CalcValue::Scalar(result.clone()));
            Ok(result)
        });
    }

    let token = ctx.cancellation_token();
    let is_cancelled = || token.as_ref().is_some_and(|token| token.is_cancelled());
    let mut poll = CancelPoll::new(&is_cancelled);
    for row in 0..rows {
        for col in 0..cols {
            poll.advance(1)?;
            acc = Some(step(acc.take(), row, col)?);
        }
    }
    acc.ok_or_else(|| ExcelError::new(ExcelErrorKind::Calc).with_message("Empty array"))
}

fn make_array<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Result<CalcValue<'b>, ExcelError> {
    let [rows, cols, lambda] = args else {
        return Err(ExcelError::new_value());
    };
    let rows =
        usize::try_from(positive_array_dimension(rows)?).map_err(|_| ExcelError::new_num())?;
    let cols =
        usize::try_from(positive_array_dimension(cols)?).map_err(|_| ExcelError::new_num())?;
    let callable = callable(lambda, 2)?;
    generate_array((rows, cols), ctx, |row, col| {
        let indices = [
            LiteralValue::Int(row as i64 + 1),
            LiteralValue::Int(col as i64 + 1),
        ];
        scalar_result(apply(lambda, "MAKEARRAY", callable.as_ref(), &indices)?)
    })
}

#[derive(Debug)]
struct ByRowFn;

/// Applies a LAMBDA to each row and returns one value per row.
///
/// ```yaml,sandbox
/// formula: "=SUM(BYROW({1,2;3,4},LAMBDA(row_data,SUM(row_data))))"
/// expected: 10
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: BYROW
/// Type: ByRowFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: BYROW(arg1: any@scalar, arg2: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ByRowFn {
    fn name(&self) -> &'static str {
        "BYROW"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::MAY_SPILL
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARGS[..2]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        by_axis(args, ctx, true)
    }
}

#[derive(Debug)]
struct ByColFn;

/// Applies a LAMBDA to each column and returns one value per column.
///
/// ```yaml,sandbox
/// formula: "=SUM(BYCOL({1,2;3,4},LAMBDA(col_data,MAX(col_data))))"
/// expected: 7
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: BYCOL
/// Type: ByColFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: BYCOL(arg1: any@scalar, arg2: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ByColFn {
    fn name(&self) -> &'static str {
        "BYCOL"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::MAY_SPILL
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARGS[..2]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        by_axis(args, ctx, false)
    }
}

#[derive(Debug)]
struct MapFn;

/// Applies a LAMBDA to the corresponding cells of one or more arrays.
///
/// ```yaml,sandbox
/// formula: "=MAP({1,2,3},LAMBDA(x,x*2))"
/// expected: [[2,4,6]]
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: MAP
/// Type: MapFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: MAP(arg1...: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for MapFn {
    fn name(&self) -> &'static str {
        "MAP"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn variadic(&self) -> bool {
        true
    }

    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::MAY_SPILL
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARGS[..1]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        map(args, ctx)
    }
}

#[derive(Debug)]
struct ReduceFn;

/// Applies a LAMBDA in row-major order and returns the final accumulator.
///
/// ```yaml,sandbox
/// formula: "=REDUCE(0,{1,2;3,4},LAMBDA(total,x,total+x))"
/// expected: 10
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: REDUCE
/// Type: ReduceFn
/// Min args: 2
/// Max args: 3
/// Variadic: false
/// Signature: REDUCE(arg1: any@scalar, arg2: any@scalar, arg3: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ReduceFn {
    fn name(&self) -> &'static str {
        "REDUCE"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::MAY_SPILL
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARGS[..3]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        fold(args, ctx, false)
    }
}

#[derive(Debug)]
struct ScanFn;

/// Applies a LAMBDA in row-major order and returns each intermediate accumulator.
///
/// ```yaml,sandbox
/// formula: "=SCAN(0,{1,2;3,4},LAMBDA(total,x,total+x))"
/// expected: [[1,3],[6,10]]
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: SCAN
/// Type: ScanFn
/// Min args: 2
/// Max args: 3
/// Variadic: false
/// Signature: SCAN(arg1: any@scalar, arg2: any@scalar, arg3: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for ScanFn {
    fn name(&self) -> &'static str {
        "SCAN"
    }

    fn min_args(&self) -> usize {
        2
    }

    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::MAY_SPILL
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARGS[..3]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        fold(args, ctx, true)
    }
}

#[derive(Debug)]
struct MakeArrayFn;

/// Builds an array by calling a LAMBDA with each one-based row and column index.
///
/// ```yaml,sandbox
/// formula: "=MAKEARRAY(2,2,LAMBDA(row_num,col_num,row_num*col_num))"
/// expected: [[1,2],[2,4]]
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: MAKEARRAY
/// Type: MakeArrayFn
/// Min args: 3
/// Max args: 3
/// Variadic: false
/// Signature: MAKEARRAY(arg1: any@scalar, arg2: any@scalar, arg3: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for MakeArrayFn {
    fn name(&self) -> &'static str {
        "MAKEARRAY"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::MAY_SPILL
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARGS[..3]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        make_array(args, ctx)
    }
}

pub(super) fn register_builtins() {
    use crate::function_registry::register_builtin;

    register_builtin(Arc::new(ByRowFn));
    register_builtin(Arc::new(ByColFn));
    register_builtin(Arc::new(MapFn));
    register_builtin(Arc::new(ReduceFn));
    register_builtin(Arc::new(ScanFn));
    register_builtin(Arc::new(MakeArrayFn));
}
