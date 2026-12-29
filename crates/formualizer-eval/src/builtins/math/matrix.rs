//! Matrix functions: MMULT, MINVERSE, MDETERM and MUNIT.

use crate::args::ArgSchema;
use crate::builtins::stats::regression::{Matrix, read_matrix};
use crate::builtins::utils::{
    ARG_RANGE_NUM_LENIENT_ONE, WorkPoll, coerce_num, generate_array, materialized_shape_too_large,
};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ExcelError, LiteralValue};
use formualizer_macros::func_caps;
use std::sync::LazyLock;

/// The arguments of a function with one parameter aren't counted before the call.
fn only_argument<'a, 'b, 'c>(
    args: &'c [ArgumentHandle<'a, 'b>],
) -> Result<&'c ArgumentHandle<'a, 'b>, ExcelError> {
    match args {
        [arg] => Ok(arg),
        _ => Err(ExcelError::new_value()),
    }
}

/// An omitted argument is like a blank cell, and a matrix can't have one.
fn read_argument(arg: &ArgumentHandle<'_, '_>) -> Result<Matrix, ExcelError> {
    if arg.is_omitted() {
        return Err(ExcelError::new_value());
    }
    read_matrix(arg)
}

fn read_square_matrix(arg: &ArgumentHandle<'_, '_>) -> Result<Matrix, ExcelError> {
    let matrix = read_argument(arg)?;
    if matrix.rows == matrix.cols {
        Ok(matrix)
    } else {
        Err(ExcelError::new_value())
    }
}

/// Excel returns one `#NUM!` for the whole result if a number in it is too large.
fn finish<'b>(matrix: Matrix, ctx: &dyn FunctionContext<'b>) -> Result<CalcValue<'b>, ExcelError> {
    if matrix.data.iter().any(|value| !value.is_finite()) {
        return Err(ExcelError::new_num());
    }
    generate_array((matrix.rows, matrix.cols), ctx, |row, col| {
        Ok(LiteralValue::Number(matrix.get(row, col)))
    })
}

fn swap_rows(matrix: &mut Matrix, a: usize, b: usize) {
    for col in 0..matrix.cols {
        matrix
            .data
            .swap(a * matrix.cols + col, b * matrix.cols + col);
    }
}

/// Subtracts `factor` times the row `from` from `row`.
fn subtract_row(matrix: &mut Matrix, row: usize, from: usize, factor: f64) {
    for col in 0..matrix.cols {
        matrix.data[row * matrix.cols + col] -= factor * matrix.data[from * matrix.cols + col];
    }
}

/// Gaussian elimination. Turns a square matrix into an upper triangle, applies
/// the same row operations to `other` and returns the determinant. A matrix
/// without an inverse gives `None`.
fn eliminate(
    matrix: &mut Matrix,
    other: &mut Matrix,
    poll: &mut WorkPoll,
) -> Result<Option<f64>, ExcelError> {
    let size = matrix.rows;
    let mut determinant = 1.0;
    for col in 0..size {
        // Dividing by the largest number of the column keeps rounding errors small.
        let mut pivot = col;
        for row in col + 1..size {
            if matrix.get(row, col).abs() > matrix.get(pivot, col).abs() {
                pivot = row;
            }
        }
        if matrix.get(pivot, col) == 0.0 {
            return Ok(None);
        }
        if pivot != col {
            swap_rows(matrix, pivot, col);
            swap_rows(other, pivot, col);
            determinant = -determinant;
        }
        determinant *= matrix.get(col, col);
        for row in col + 1..size {
            poll.advance((matrix.cols + other.cols) as u64)?;
            let factor = matrix.get(row, col) / matrix.get(col, col);
            subtract_row(matrix, row, col, factor);
            subtract_row(other, row, col, factor);
        }
    }
    Ok(Some(determinant))
}

/// Multiplies two matrices.
///
/// The result has the rows of `array1` and the columns of `array2`. Each value is the sum of a
/// row of `array1` times a column of `array2`.
///
/// # Remarks
/// - `array1` needs as many columns as `array2` has rows, otherwise the result is `#VALUE!`.
/// - Every cell must hold a number. Blank cells, text and logical values return `#VALUE!`.
/// - An error in one of the cells is returned as it is.
/// - Returns one `#NUM!` when a number in the result is too large.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Two matrices with two rows and columns"
/// formula: "=MMULT({1,3;7,2},{2,0;0,2})"
/// expected: [[2,6],[14,4]]
/// ```
///
/// ```yaml,sandbox
/// title: "Weights times returns"
/// grid:
///   A1: 0.6
///   B1: 0.4
///   D1: 0.05
///   D2: 0.1
/// formula: "=MMULT(A1:B1,D1:D2)"
/// expected: 0.07
/// ```
///
/// ```yaml,docs
/// related:
///   - MINVERSE
///   - TRANSPOSE
///   - SUMPRODUCT
/// faq:
///   - q: "Why does `MMULT` return `#VALUE!` for a range with blank cells?"
///     a: "Excel only multiplies cells that hold numbers. Use `N` or `--` on the range, or fill the blanks with `0`."
/// ```
#[derive(Debug)]
pub struct MmultFn;

/// [formualizer-docgen:schema:start]
/// Name: MMULT
/// Type: MmultFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: MMULT(arg1: number@range, arg2: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for MmultFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "MMULT"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            let array = &ARG_RANGE_NUM_LENIENT_ONE[0];
            vec![array.clone(), array.clone()]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let left = read_argument(&args[0])?;
        let right = read_argument(&args[1])?;
        if left.cols != right.rows {
            return Err(ExcelError::new_value());
        }
        let shape = (left.rows, right.cols);
        if let Some(error) = materialized_shape_too_large(shape, ctx.materialized_array_cells()) {
            return Err(error);
        }
        let mut product = Matrix::zeros(left.rows, right.cols);
        let mut poll = WorkPoll::new(ctx.cancellation_token());
        for (sums, factors) in product
            .data
            .chunks_mut(right.cols)
            .zip(left.data.chunks(left.cols))
        {
            for (&factor, values) in factors.iter().zip(right.data.chunks(right.cols)) {
                poll.advance(right.cols as u64)?;
                for (sum, value) in sums.iter_mut().zip(values) {
                    *sum += factor * value;
                }
            }
        }
        finish(product, ctx)
    }
}

/// Returns the inverse of a square matrix.
///
/// A matrix times its inverse is the identity matrix. With it `MMULT` solves a system of linear
/// equations.
///
/// # Remarks
/// - The matrix needs as many rows as columns, otherwise the result is `#VALUE!`.
/// - Every cell must hold a number. Blank cells, text and logical values return `#VALUE!`.
/// - Returns `#NUM!` when the matrix has no inverse.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Inverse of two rows and columns"
/// formula: "=MINVERSE({4,-1;2,0})"
/// expected: [[0,0.5],[-1,2]]
/// ```
///
/// ```yaml,sandbox
/// title: "Solve 2x + y = 5 and x - y = 1"
/// formula: "=MMULT(MINVERSE({2,1;1,-1}),{5;1})"
/// expected: [[2],[1]]
/// ```
///
/// ```yaml,docs
/// related:
///   - MMULT
///   - MDETERM
///   - MUNIT
/// faq:
///   - q: "When does a matrix have no inverse?"
///     a: "When one row is a combination of the others, for example twice another row. `MDETERM` is `0` then."
/// ```
#[derive(Debug)]
pub struct MinverseFn;

/// [formualizer-docgen:schema:start]
/// Name: MINVERSE
/// Type: MinverseFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: MINVERSE(arg1: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for MinverseFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "MINVERSE"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_RANGE_NUM_LENIENT_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let mut matrix = read_square_matrix(only_argument(args)?)?;
        let size = matrix.rows;
        let mut inverse = Matrix::zeros(size, size);
        for i in 0..size {
            inverse.data[i * size + i] = 1.0;
        }
        let mut poll = WorkPoll::new(ctx.cancellation_token());
        if eliminate(&mut matrix, &mut inverse, &mut poll)?.is_none() {
            return Err(ExcelError::new_num());
        }
        for row in (0..size).rev() {
            for below in row + 1..size {
                poll.advance(size as u64)?;
                subtract_row(&mut inverse, row, below, matrix.get(row, below));
            }
            let pivot = matrix.get(row, row);
            for value in &mut inverse.data[row * size..(row + 1) * size] {
                *value /= pivot;
            }
        }
        finish(inverse, ctx)
    }
}

/// Returns the determinant of a square matrix.
///
/// # Remarks
/// - The matrix needs as many rows as columns, otherwise the result is `#VALUE!`.
/// - Every cell must hold a number. Blank cells, text and logical values return `#VALUE!`.
/// - The determinant is `0` when the matrix has no inverse. Rounding can leave a very small number instead.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Determinant of three rows and columns"
/// formula: "=MDETERM({3,6,1;1,1,0;3,10,2})"
/// expected: 1
/// ```
///
/// ```yaml,sandbox
/// title: "The second row is twice the first"
/// formula: "=MDETERM({3,6;6,12})"
/// expected: 0
/// ```
///
/// ```yaml,docs
/// related:
///   - MINVERSE
///   - MMULT
///   - MUNIT
/// faq:
///   - q: "Can `MDETERM` take an array that another function returns?"
///     a: "Yes. `=MDETERM(MUNIT(3)*4)` is `64`."
/// ```
#[derive(Debug)]
pub struct MdetermFn;

/// [formualizer-docgen:schema:start]
/// Name: MDETERM
/// Type: MdetermFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: MDETERM(arg1: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for MdetermFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "MDETERM"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_RANGE_NUM_LENIENT_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let mut matrix = read_square_matrix(only_argument(args)?)?;
        let mut poll = WorkPoll::new(ctx.cancellation_token());
        let mut no_columns = Matrix::zeros(matrix.rows, 0);
        let determinant = eliminate(&mut matrix, &mut no_columns, &mut poll)?.unwrap_or(0.0);
        if !determinant.is_finite() {
            return Err(ExcelError::new_num());
        }
        Ok(CalcValue::Scalar(LiteralValue::Number(determinant)))
    }
}

/// Returns the identity matrix of a given size.
///
/// The diagonal holds `1` and all other cells hold `0`.
///
/// # Remarks
/// - `dimension` is truncated to an integer.
/// - Returns `#VALUE!` when `dimension` is below `1`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Identity matrix with three rows and columns"
/// formula: "=MUNIT(3)"
/// expected: [[1,0,0],[0,1,0],[0,0,1]]
/// ```
///
/// ```yaml,sandbox
/// title: "Five on the diagonal"
/// formula: "=MUNIT(2)*5"
/// expected: [[5,0],[0,5]]
/// ```
///
/// ```yaml,docs
/// related:
///   - MMULT
///   - MINVERSE
///   - MAKEARRAY
/// faq:
///   - q: "How large can `dimension` be?"
///     a: "The matrix has to fit on a sheet and in the limit for arrays of the workbook, otherwise the result is an error."
/// ```
#[derive(Debug)]
pub struct MunitFn;

/// [formualizer-docgen:schema:start]
/// Name: MUNIT
/// Type: MunitFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: MUNIT(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for MunitFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "MUNIT"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        static SCHEMA: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::number_lenient_scalar()]);
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let size = coerce_num(&only_argument(args)?.value()?.into_literal())?.trunc();
        if size < 1.0 {
            return Err(ExcelError::new_value());
        }
        let size = size as usize;
        generate_array((size, size), ctx, |row, col| {
            Ok(LiteralValue::Number(f64::from(u8::from(row == col))))
        })
    }
}

pub fn register_builtins() {
    use crate::function_registry::register_builtin;
    use std::sync::Arc;
    register_builtin(Arc::new(MmultFn));
    register_builtin(Arc::new(MinverseFn));
    register_builtin(Arc::new(MdetermFn));
    register_builtin(Arc::new(MunitFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Engine, EvalConfig};
    use crate::test_workbook::TestWorkbook;
    use formualizer_common::ExcelErrorKind::{self, Div, Na, Num, Value};
    use formualizer_parse::parser::parse;

    /// Evaluates the formula in E1 and returns the cells of its result.
    fn eval(
        cells: &[(u32, u32, LiteralValue)],
        formula: &str,
        shape: (u32, u32),
    ) -> Vec<LiteralValue> {
        crate::builtins::load_builtins();
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        for (row, col, value) in cells {
            engine
                .set_cell_value("Sheet1", *row, *col, value.clone())
                .unwrap();
        }
        engine
            .set_cell_formula("Sheet1", 1, 5, parse(formula).unwrap())
            .unwrap();
        engine.evaluate_all().unwrap();
        (0..shape.0)
            .flat_map(|row| (0..shape.1).map(move |col| (row, col)))
            .map(|(row, col)| {
                engine
                    .get_cell_value("Sheet1", 1 + row, 5 + col)
                    .unwrap_or(LiteralValue::Empty)
            })
            .collect()
    }

    fn assert_matrix(formula: &str, expected: &[&[f64]]) {
        let shape = (expected.len() as u32, expected[0].len() as u32);
        let actual = eval(&[], formula, shape);
        for (actual, expected) in actual.iter().zip(expected.iter().copied().flatten()) {
            let LiteralValue::Number(actual) = actual else {
                panic!("{formula}: expected {expected}, got {actual:?}");
            };
            assert!(
                (actual - expected).abs() < 1e-14,
                "{formula}: expected {expected}, got {actual}"
            );
        }
    }

    fn assert_error(cells: &[(u32, u32, LiteralValue)], formula: &str, kind: ExcelErrorKind) {
        match &eval(cells, formula, (1, 1))[0] {
            LiteralValue::Error(error) => assert_eq!(error.kind, kind, "{formula}"),
            other => panic!("{formula}: expected {kind:?}, got {other:?}"),
        }
    }

    #[test]
    fn products() {
        assert_matrix("=MMULT({1,3;7,2},{2,0;0,2})", &[&[2.0, 6.0], &[14.0, 4.0]]);
        assert_matrix(
            "=MMULT({1,2;3,4;5,6},{1,2,3;4,5,6})",
            &[&[9.0, 12.0, 15.0], &[19.0, 26.0, 33.0], &[29.0, 40.0, 51.0]],
        );
        assert_matrix("=MMULT({1;2},{3,4})", &[&[3.0, 4.0], &[6.0, 8.0]]);
        assert_matrix("=MMULT({1,2},{3;4})", &[&[11.0]]);
        assert_matrix("=MMULT(2,5)", &[&[10.0]]);
        assert_matrix("=SUM(MMULT({1,2;3,4},{1,2;3,4}))", &[&[54.0]]);
    }

    /// The inverse of the 3x3 matrix is Excel's.
    #[test]
    fn inverses_and_determinants() {
        assert_matrix("=MINVERSE({4,-1;2,0})", &[&[0.0, 0.5], &[-1.0, 2.0]]);
        assert_matrix(
            "=MINVERSE({3,6,9;9,12,-6;6,10.5,18})",
            &[
                &[-1.878787878787879, 0.09090909090909097, 0.9696969696969693],
                &[1.3333333333333333, 0.0, -0.6666666666666664],
                &[
                    -0.1515151515151515,
                    -0.030303030303030297,
                    0.12121212121212119,
                ],
            ],
        );
        // The first pivot is zero.
        assert_matrix("=MINVERSE({0,2;4,0})", &[&[0.0, 0.25], &[0.5, 0.0]]);
        assert_matrix("=MINVERSE(-1)", &[&[-1.0]]);
        // The determinant is too small for a number, but there is an inverse.
        assert_matrix(
            "=MINVERSE({1E-200,0;0,1E-200})*1E-200",
            &[&[1.0, 0.0], &[0.0, 1.0]],
        );
        assert_matrix("=MDETERM({1,2,3;3,4,-2;2,3.5,6})", &[&[-5.5]]);
        assert_matrix("=MDETERM({0,2;4,0})", &[&[-8.0]]);
        assert_matrix("=MDETERM({3,6;6,12})", &[&[0.0]]);
        assert_matrix("=MDETERM(MUNIT(3)*4)", &[&[64.0]]);
        assert_matrix(
            "=MMULT({2,1,0;1,3,1;0,1,4},MINVERSE({2,1,0;1,3,1;0,1,4}))",
            &[&[1.0, 0.0, 0.0], &[0.0, 1.0, 0.0], &[0.0, 0.0, 1.0]],
        );
    }

    #[test]
    fn identity_matrices() {
        assert_matrix("=MUNIT(2)", &[&[1.0, 0.0], &[0.0, 1.0]]);
        assert_matrix("=MUNIT(1.7)", &[&[1.0]]);
        assert_matrix("=MUNIT(TRUE)", &[&[1.0]]);
        for (formula, kind) in [
            ("=MUNIT(0.2)", Value),
            ("=MUNIT(-1)", Value),
            ("=MUNIT(\"two\")", Value),
            ("=MUNIT(1/0)", Div),
            ("=MUNIT(1E10)", Num),
            ("=MUNIT(2,2)", Value),
        ] {
            assert_error(&[], formula, kind);
        }
    }

    #[test]
    fn shapes_and_cells_that_do_not_fit() {
        for (formula, kind) in [
            ("=MMULT({1,2;3,4},{1,2;3,4;5,6})", Value),
            ("=MMULT(,{1,2;3,4})", Value),
            ("=MMULT(3,)", Value),
            ("=MINVERSE({1,2})", Value),
            ("=MINVERSE(2,2)", Value),
            ("=MDETERM({1,2})", Value),
            ("=MDETERM(2,2)", Value),
            ("=MINVERSE({1,2;2,4})", Num),
            ("=MINVERSE(0)", Num),
            ("=MMULT({1E200,1;1,1},{1E200,1;1,1})", Num),
            ("=MDETERM({1E200,0;0,1E200})", Num),
        ] {
            assert_error(&[], formula, kind);
        }
        let number = |row, col| (row, col, LiteralValue::Number(2.0));
        for (value, kind) in [
            (LiteralValue::Empty, Value),
            (LiteralValue::Text("2".into()), Value),
            (LiteralValue::Boolean(true), Value),
            (LiteralValue::Error(ExcelError::new_na()), Na),
        ] {
            let cells = [number(1, 1), number(1, 2), number(2, 1), (2, 2, value)];
            for formula in [
                "=MMULT(A1:B2,{1,2;3,4})",
                "=MINVERSE(A1:B2)",
                "=MDETERM(A1:B2)",
            ] {
                assert_error(&cells, formula, kind);
            }
        }
    }

    #[test]
    fn the_array_limit_of_the_workbook_applies() {
        crate::builtins::load_builtins();
        let mut config = EvalConfig::default();
        config.evaluation_budgets.scratch.materialized_array_cells = Some(8);
        let mut engine = Engine::new(TestWorkbook::new(), config);
        for (row, formula) in [
            (1, "=SUM(MUNIT(2))"),
            (2, "=SUM(MUNIT(3))"),
            (3, "=SUM(MMULT({1;1;1},{1,1,1}))"),
        ] {
            engine
                .set_cell_formula("Sheet1", row, 1, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Number(2.0))
        );
        for row in 2..=3 {
            assert!(
                matches!(
                    engine.get_cell_value("Sheet1", row, 1),
                    Some(LiteralValue::Error(_))
                ),
                "row {row}"
            );
        }
    }
}
