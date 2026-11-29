use super::super::utils::{ARG_RANGE_NUM_LENIENT_ONE, coerce_num};
use super::{AggregateArgument, resolve_aggregate_argument};
use crate::args::ArgSchema;
use crate::engine::VisibilityMaskMode;
use crate::function::Function;
use crate::function_contract::{
    FunctionContextDependence, FunctionDependencyContract, FunctionSemanticContract,
};
use crate::traits::{ArgumentHandle, FunctionContext};
use arrow_array::Array;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;

/// Add one row chunk in reading order, retaining the caller's accumulator.
/// This order is [`crate::engine::NumericProfile::ExcelCompatible`]; another
/// profile would choose its order here.
/// Null selection adds +0 (the accumulator starts at +0 and cannot become -0).
pub(crate) fn add_number_columns(
    total: &mut f64,
    columns: &[std::sync::Arc<arrow_array::Float64Array>],
) {
    if let [column] = columns {
        if column.null_count() == 0 {
            for &value in column.values() {
                *total += value;
            }
        } else {
            for value in column.iter() {
                *total += value.unwrap_or(0.0);
            }
        }
    } else if let Some(first) = columns.first() {
        for row in 0..first.len() {
            for column in columns {
                *total += if column.is_valid(row) {
                    column.value(row)
                } else {
                    0.0
                };
            }
        }
    }
}

/// Same reading-order accumulation as [`add_number_columns`], also recording
/// `(last_prev, last_term)` for every valid numeric cell so a top-level
/// unparenthesized `SUM` can apply Excel's `< 8` ULP cancellation snap.
fn add_number_columns_tracked(
    total: &mut f64,
    last_step: &mut (f64, f64),
    columns: &[std::sync::Arc<arrow_array::Float64Array>],
) {
    if let [column] = columns {
        if column.null_count() == 0 {
            for &value in column.values() {
                *last_step = (*total, value);
                *total += value;
            }
        } else {
            for v in column.iter().flatten() {
                *last_step = (*total, v);
                *total += v;
            }
        }
    } else if let Some(first) = columns.first() {
        for row in 0..first.len() {
            for column in columns {
                if column.is_valid(row) {
                    let v = column.value(row);
                    *last_step = (*total, v);
                    *total += v;
                }
            }
        }
    }
}

/* ─────────────────────────── SUM() ──────────────────────────── */

#[derive(Debug)]
pub struct SumFn;

/// Adds numeric values across scalars and ranges.
///
/// `SUM` evaluates all arguments, coercing text to numbers where possible,
/// and returns the total. Blank cells and logical values in ranges are ignored.
///
/// # Remarks
/// - If any argument evaluates to an error, `SUM` propagates the first error it encounters.
/// - Unparseable text literals (e.g., `"foo"`) will result in a `#VALUE!` error.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Basic scalar addition"
/// formula: "=SUM(10, 20, 5)"
/// expected: 35
/// ```
///
/// ```yaml,sandbox
/// title: "Summing a range"
/// grid:
///   A1: 10
///   A2: 20
///   A3: "N/A"
/// formula: "=SUM(A1:A3)"
/// expected: 30
/// ```
///
/// ```yaml,docs
/// related:
///   - SUMIF
///   - SUMIFS
///   - SUMPRODUCT
///   - AVERAGE
/// faq:
///   - q: "Why does SUM return #VALUE! for some text arguments?"
///     a: "Direct scalar text that cannot be parsed as a number raises #VALUE! during coercion."
///   - q: "Do text and logical values inside ranges get added?"
///     a: "No. In ranged inputs, only numeric cells contribute to the total."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: SUM
/// Type: SumFn
/// Min args: 0
/// Max args: variadic
/// Variadic: true
/// Signature: SUM(arg1...: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, NUMERIC_ONLY, STREAM_OK, PARALLEL_ARGS
/// [formualizer-docgen:schema:end]
impl Function for SumFn {
    func_caps!(PURE, REDUCTION, NUMERIC_ONLY, STREAM_OK, PARALLEL_ARGS);

    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Sum)
    }

    fn is_builtin_sum(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "SUM"
    }
    fn min_args(&self) -> usize {
        0
    }
    fn variadic(&self) -> bool {
        true
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::static_reduction(arity, self.min_args())
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_RANGE_NUM_LENIENT_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        eval_sum_impl(args, ctx, false)
    }
}

/// Evaluate a top-level unparenthesized `SUM(...)` call with Excel's `< 8` ULP
/// IEEE-754 cancellation snap-to-zero rule.
pub(crate) fn eval_sum_snapped<'a, 'b, 'c>(
    args: &'c [ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    if let Err(e) = crate::args::validate_and_prepare_inline(
        args,
        &ARG_RANGE_NUM_LENIENT_ONE[..],
        crate::args::ValidationOptions {
            warn_only: false,
            min_args: 0,
        },
    ) {
        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
    }
    eval_sum_impl(args, ctx, true)
}

fn eval_sum_impl<'a, 'b, 'c>(
    args: &'c [ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
    snap_to_zero: bool,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    let mut total = 0.0;
    let mut last_step = (0.0_f64, 0.0_f64);
    for arg in args {
        match resolve_aggregate_argument(arg, ctx)? {
            AggregateArgument::Range(view) => {
                let core = view.core_sub_view();
                // Propagate errors from core first, then uniform tails
                for res in core.errors_slices() {
                    let (_, _, err_cols) = res?;
                    for col in err_cols {
                        if col.null_count() < col.len() {
                            for i in 0..col.len() {
                                if !col.is_null(i) {
                                    return Ok(crate::traits::CalcValue::Scalar(
                                        LiteralValue::Error(ExcelError::new(
                                            crate::arrow_store::unmap_error_code(col.value(i)),
                                        )),
                                    ));
                                }
                            }
                        }
                    }
                }
                let mut tail_err: Option<ExcelError> = None;
                view.for_each_tail_entry(|val, _| {
                    if tail_err.is_none()
                        && let LiteralValue::Error(e) = val
                    {
                        tail_err = Some(e.clone());
                    }
                    Ok(())
                })?;
                if let Some(e) = tail_err {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                }

                for res in core.numbers_slices() {
                    let (_, _, num_cols) = res?;
                    if snap_to_zero {
                        add_number_columns_tracked(&mut total, &mut last_step, &num_cols);
                    } else {
                        add_number_columns(&mut total, &num_cols);
                    }
                }
                let date_system = view.sheet().date_system;
                view.for_each_tail_entry(|val, count| {
                    if let Some(n) =
                        crate::engine::range_view::range_numeric_value(val, date_system)
                    {
                        let delta = n * (count as f64);
                        if snap_to_zero {
                            last_step = (total, delta);
                        }
                        total += delta;
                    }
                    Ok(())
                })?;
            }
            AggregateArgument::ReferenceError(e) => {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
            }
            AggregateArgument::Scalar(v) => match v {
                LiteralValue::Error(e) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                }
                v => {
                    let n = coerce_num(&v)?;
                    if snap_to_zero {
                        last_step = (total, n);
                    }
                    total += n;
                }
            },
        }
    }
    if snap_to_zero {
        total = crate::numeric_cmp::snap_cancellation_to_zero(last_step.0, last_step.1, total);
    }
    Ok(crate::traits::CalcValue::Scalar(
        super::super::utils::aggregate_result(total),
    ))
}

/* ─────────────────────────── COUNT() ──────────────────────────── */

#[derive(Debug)]
pub struct CountFn;

/// Counts numeric values across scalars and ranges.
///
/// `COUNT` evaluates all arguments and counts how many are numeric values.
/// Numbers, dates, and text representations of numbers (when supplied directly) are counted.
///
/// # Remarks
/// - Text values inside ranges are ignored and not counted.
/// - Blank cells and logical values in ranges are ignored.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Counting mixed scalar inputs"
/// formula: "=COUNT(1, \"x\", 2, 3)"
/// expected: 3
/// ```
///
/// ```yaml,sandbox
/// title: "Counting in a range"
/// grid:
///   A1: 10
///   A2: "foo"
///   A3: 20
/// formula: "=COUNT(A1:A3)"
/// expected: 2
/// ```
///
/// ```yaml,docs
/// related:
///   - COUNTA
///   - COUNTBLANK
///   - COUNTIF
///   - COUNTIFS
/// faq:
///   - q: "Why doesn't COUNT include text in a range?"
///     a: "COUNT only counts numeric values; text cells in ranges are ignored."
///   - q: "Can direct text like \"12\" be counted?"
///     a: "Yes. Direct scalar arguments are coerced and counted when they parse as numbers."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: COUNT
/// Type: CountFn
/// Min args: 0
/// Max args: variadic
/// Variadic: true
/// Signature: COUNT(arg1...: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, NUMERIC_ONLY, STREAM_OK
/// [formualizer-docgen:schema:end]
impl Function for CountFn {
    func_caps!(PURE, REDUCTION, NUMERIC_ONLY, STREAM_OK);

    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Count)
    }

    fn name(&self) -> &'static str {
        "COUNT"
    }
    fn min_args(&self) -> usize {
        0
    }
    fn variadic(&self) -> bool {
        true
    }
    fn dependency_contract(&self, arity: usize) -> Option<FunctionDependencyContract> {
        FunctionDependencyContract::static_reduction(arity, self.min_args())
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_RANGE_NUM_LENIENT_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let mut count: i64 = 0;
        for arg in args {
            match resolve_aggregate_argument(arg, ctx)? {
                AggregateArgument::Range(view) => {
                    let core = view.core_sub_view();
                    for res in core.numbers_slices() {
                        let (_, _, num_cols) = res?;
                        for col in num_cols {
                            count += (col.len() - col.null_count()) as i64;
                        }
                    }
                    let date_system = view.sheet().date_system;
                    view.for_each_tail_entry(|val, cell_count| {
                        if crate::engine::range_view::range_numeric_value(val, date_system)
                            .is_some()
                        {
                            count += cell_count as i64;
                        }
                        Ok(())
                    })?;
                }
                AggregateArgument::ReferenceError(e) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                }
                AggregateArgument::Scalar(v) => {
                    if let LiteralValue::Error(e) = v {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                    }
                    if !matches!(v, LiteralValue::Empty) && coerce_num(&v).is_ok() {
                        count += 1;
                    }
                }
            }
        }
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(
            count as f64,
        )))
    }
}

/* ─────────────────────────── AVERAGE() ──────────────────────────── */

#[derive(Debug)]
pub struct AverageFn;

/// Returns the arithmetic mean of numeric values across scalars and ranges.
///
/// `AVERAGE` sums numeric inputs and divides by the count of numeric values that participated.
///
/// # Remarks
/// - Errors in any scalar argument or referenced range propagate immediately.
/// - In ranges, only numeric/date-time serial values are included; text and blanks are ignored.
/// - Scalar arguments use lenient number coercion with locale support.
/// - If no numeric values are found, `AVERAGE` returns `#DIV/0!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Average of scalar values"
/// formula: "=AVERAGE(10, 20, 5)"
/// expected: 11.666666666666666
/// ```
///
/// ```yaml,sandbox
/// title: "Average over a mixed range"
/// grid:
///   A1: 10
///   A2: "x"
///   A3: 20
/// formula: "=AVERAGE(A1:A3)"
/// expected: 15
/// ```
///
/// ```yaml,sandbox
/// title: "No numeric values returns divide-by-zero"
/// formula: "=AVERAGE(\"x\", \"\")"
/// expected: "#DIV/0!"
/// ```
///
/// ```yaml,docs
/// related:
///   - SUM
///   - COUNT
///   - AVERAGEIF
///   - AVERAGEIFS
/// faq:
///   - q: "When does AVERAGE return #DIV/0!?"
///     a: "It returns #DIV/0! when no numeric values are found after filtering/coercion."
///   - q: "Do text cells in ranges affect the denominator?"
///     a: "No. Only numeric values are counted toward the divisor."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: AVERAGE
/// Type: AverageFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: AVERAGE(arg1...: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, NUMERIC_ONLY, STREAM_OK
/// [formualizer-docgen:schema:end]
impl Function for AverageFn {
    func_caps!(PURE, REDUCTION, NUMERIC_ONLY, STREAM_OK);

    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Average)
    }

    fn name(&self) -> &'static str {
        "AVERAGE"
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
        &ARG_RANGE_NUM_LENIENT_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let mut sum = 0.0f64;
        let mut cnt: i64 = 0;
        for arg in args {
            match resolve_aggregate_argument(arg, ctx)? {
                AggregateArgument::Range(view) => {
                    let core = view.core_sub_view();
                    // Propagate errors from core first, then uniform tails
                    for res in core.errors_slices() {
                        let (_, _, err_cols) = res?;
                        for col in err_cols {
                            if col.null_count() < col.len() {
                                for i in 0..col.len() {
                                    if !col.is_null(i) {
                                        return Ok(crate::traits::CalcValue::Scalar(
                                            LiteralValue::Error(ExcelError::new(
                                                crate::arrow_store::unmap_error_code(col.value(i)),
                                            )),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    let mut tail_err: Option<ExcelError> = None;
                    view.for_each_tail_entry(|val, _| {
                        if tail_err.is_none()
                            && let LiteralValue::Error(e) = val
                        {
                            tail_err = Some(e.clone());
                        }
                        Ok(())
                    })?;
                    if let Some(e) = tail_err {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                    }

                    for res in core.numbers_slices() {
                        let (_, _, num_cols) = res?;
                        add_number_columns(&mut sum, &num_cols);
                        for col in num_cols {
                            cnt += (col.len() - col.null_count()) as i64;
                        }
                    }
                    let date_system = view.sheet().date_system;
                    view.for_each_tail_entry(|val, cell_count| {
                        if let Some(n) =
                            crate::engine::range_view::range_numeric_value(val, date_system)
                        {
                            sum += n * (cell_count as f64);
                            cnt += cell_count as i64;
                        }
                        Ok(())
                    })?;
                }
                AggregateArgument::ReferenceError(e) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                }
                AggregateArgument::Scalar(v) => {
                    if let LiteralValue::Error(e) = v {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                    }
                    if let Ok(n) = crate::coercion::to_number_lenient_with_locale(&v, &ctx.locale())
                    {
                        sum += n;
                        cnt += 1;
                    }
                }
            }
        }
        if cnt == 0 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_div(),
            )));
        }
        Ok(crate::traits::CalcValue::Scalar(
            super::super::utils::aggregate_result(sum / (cnt as f64)),
        ))
    }
}

/* ──────────────────────── SUMPRODUCT() ───────────────────────── */

#[derive(Debug)]
pub struct SumProductFn;

/// Multiplies aligned values across arrays and returns the sum of those products.
///
/// `SUMPRODUCT` supports scalar or range inputs, applies broadcast semantics, and accumulates
/// the product for each aligned cell position.
///
/// # Remarks
/// - Input shapes must be broadcast-compatible; otherwise `SUMPRODUCT` returns `#VALUE!`.
/// - Non-numeric values are treated as `0` during multiplication.
/// - Any explicit error value in the inputs propagates immediately.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Pairwise sum of products"
/// formula: "=SUMPRODUCT({1,2,3}, {4,5,6})"
/// expected: 32
/// ```
///
/// ```yaml,sandbox
/// title: "Range-based sumproduct"
/// grid:
///   A1: 2
///   A2: 3
///   A3: 4
///   B1: 10
///   B2: 20
///   B3: 30
/// formula: "=SUMPRODUCT(A1:A3, B1:B3)"
/// expected: 200
/// ```
///
/// ```yaml,sandbox
/// title: "Text entries contribute zero"
/// formula: "=SUMPRODUCT({1,\"x\",3}, {1,1,1})"
/// expected: 4
/// ```
///
/// ```yaml,docs
/// related:
///   - SUM
///   - PRODUCT
///   - MMULT
///   - SUMIFS
/// faq:
///   - q: "Why does SUMPRODUCT return #VALUE! with some array shapes?"
///     a: "The argument arrays must be broadcast-compatible; incompatible shapes raise #VALUE!."
///   - q: "How are text values handled in multiplication?"
///     a: "Non-numeric values are treated as 0, unless an explicit error is present."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: SUMPRODUCT
/// Type: SumProductFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: SUMPRODUCT(arg1...: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION
/// [formualizer-docgen:schema:end]
impl Function for SumProductFn {
    // Pure reduction over arrays; uses broadcasting and lenient coercion
    func_caps!(PURE, REDUCTION);

    fn name(&self) -> &'static str {
        "SUMPRODUCT"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        // Accept ranges or scalars; numeric lenient coercion
        &ARG_RANGE_NUM_LENIENT_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        use crate::engine::range_view::{TailedOperand, combined_active_dims};

        if args.is_empty() {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(0.0)));
        }

        // Keep range arguments as views (avoiding dense materialization of large sparse ranges).
        let mut operands: Vec<TailedOperand<'b>> = Vec::with_capacity(args.len());
        let mut shapes: Vec<(usize, usize)> = Vec::with_capacity(args.len());
        for a in args.iter() {
            let op = match resolve_aggregate_argument(a, ctx)? {
                AggregateArgument::Range(rv) => {
                    if let Some(error) = rv.materialization_error() {
                        return Err(error);
                    }
                    TailedOperand::Range(rv)
                }
                AggregateArgument::ReferenceError(error) => return Err(error),
                AggregateArgument::Scalar(v) => match v {
                    LiteralValue::Array(arr) => TailedOperand::Array(arr),
                    other => TailedOperand::Scalar(other),
                },
            };
            shapes.push(op.dims());
            operands.push(op);
        }

        // An argument that is itself an error is the result, whatever the
        // sizes of the others.
        if let Some(TailedOperand::Scalar(LiteralValue::Error(e))) = operands
            .iter()
            .find(|op| matches!(op, TailedOperand::Scalar(LiteralValue::Error(_))))
        {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                e.clone(),
            )));
        }
        // Excel multiplies arguments of exactly one size: a single row, column
        // or value is not repeated to meet the others, so any difference is
        // #VALUE!.
        if shapes.windows(2).any(|pair| pair[0] != pair[1]) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let target = shapes[0];

        // SUMPRODUCT does not allocate the broadcast shape, but a column and a
        // row broadcast to their product: bound the walk like a dense array.
        if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
            target.0,
            target.1,
            ctx.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }

        let op_refs: Vec<&TailedOperand<'b>> = operands.iter().collect();
        let (active_rows, active_cols) = combined_active_dims(target, &op_refs);
        let token = ctx.cancellation_token();
        let is_cancelled = || {
            token
                .as_ref()
                .is_some_and(crate::engine::CancelToken::is_cancelled)
        };
        let mut poll = super::super::utils::CancelPoll::new(&is_cancelled);

        // Like Excel, text (even "5") and booleans count as 0 unless coerced first (--A1:A5).
        let factor = |lv: LiteralValue| -> Result<f64, ExcelError> {
            match lv {
                LiteralValue::Error(e) => Err(e),
                LiteralValue::Text(_) | LiteralValue::Boolean(_) => Ok(0.0),
                other => Ok(super::super::utils::coerce_num(&other).unwrap_or(0.0)),
            }
        };

        let tail_cols = (target.1 - active_cols) as u64;
        let tail_rows = (target.0 - active_rows) as u64;

        let mut total = 0.0f64;
        for r in 0..active_rows {
            for c in 0..active_cols {
                poll.advance(1)?;
                let mut prod = 1.0f64;
                for op in &operands {
                    match factor(op.get_core(r, c)) {
                        Ok(n) => prod *= n,
                        Err(e) => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                        }
                    }
                }
                total += prod;
            }
            if tail_cols > 0 {
                poll.advance(1)?;
                let mut prod = 1.0f64;
                for op in &operands {
                    match factor(op.get_right_tail(r)) {
                        Ok(n) => prod *= n,
                        Err(e) => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                        }
                    }
                }
                total += prod * (tail_cols as f64);
            }
        }

        if tail_rows > 0 {
            for c in 0..active_cols {
                poll.advance(1)?;
                let mut prod = 1.0f64;
                for op in &operands {
                    match factor(op.get_bottom_tail(c)) {
                        Ok(n) => prod *= n,
                        Err(e) => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                        }
                    }
                }
                total += prod * (tail_rows as f64);
            }

            if tail_cols > 0 {
                poll.advance(1)?;
                let mut prod = 1.0f64;
                for op in &operands {
                    match factor(op.get_corner_tail()) {
                        Ok(n) => prod *= n,
                        Err(e) => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
                        }
                    }
                }
                total += prod * ((tail_rows as f64) * (tail_cols as f64));
            }
        }

        Ok(crate::traits::CalcValue::Scalar(
            super::super::utils::aggregate_result(total),
        ))
    }
}

#[cfg(test)]
mod tests_sumproduct {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_parse::LiteralValue;
    use formualizer_parse::parser::{ASTNode, ASTNodeType};

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    fn arr(vals: Vec<Vec<LiteralValue>>) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(LiteralValue::Array(vals)), None)
    }

    fn num(n: f64) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(LiteralValue::Number(n)), None)
    }

    #[test]
    fn sumproduct_basic_pairwise() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumProductFn));
        let ctx = interp(&wb);
        // {1,2,3} * {4,5,6} = 1*4 + 2*5 + 3*6 = 32
        let a = arr(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
            LiteralValue::Int(3),
        ]]);
        let b = arr(vec![vec![
            LiteralValue::Int(4),
            LiteralValue::Int(5),
            LiteralValue::Int(6),
        ]]);
        let args = vec![ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)];
        let f = ctx.context.get_function("", "SUMPRODUCT").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(32.0)
        );
    }

    #[test]
    fn sumproduct_variadic_three_arrays() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumProductFn));
        let ctx = interp(&wb);
        // {1,2} * {3,4} * {2,2} = (1*3*2) + (2*4*2) = 6 + 16 = 22
        let a = arr(vec![vec![LiteralValue::Int(1), LiteralValue::Int(2)]]);
        let b = arr(vec![vec![LiteralValue::Int(3), LiteralValue::Int(4)]]);
        let c = arr(vec![vec![LiteralValue::Int(2), LiteralValue::Int(2)]]);
        let args = vec![
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&b, &ctx),
            ArgumentHandle::new(&c, &ctx),
        ];
        let f = ctx.context.get_function("", "SUMPRODUCT").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(22.0)
        );
    }

    #[test]
    fn sumproduct_does_not_repeat_a_scalar_over_an_array() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumProductFn));
        let ctx = interp(&wb);
        // Measured in Excel 16: a single value is not repeated over the
        // array, so {1,2,3} with 10 is #VALUE!.
        let a = arr(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
            LiteralValue::Int(3),
        ]]);
        let s = num(10.0);
        let args = vec![ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&s, &ctx)];
        let f = ctx.context.get_function("", "SUMPRODUCT").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Error(ExcelError::new_value())
        );
    }

    #[test]
    fn sumproduct_does_not_repeat_a_row_over_rows() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumProductFn));
        let ctx = interp(&wb);
        // Measured in Excel 16: a 2x2 and a 1x2 argument are #VALUE!; the
        // row is not repeated.
        let a = arr(vec![
            vec![LiteralValue::Int(1), LiteralValue::Int(2)],
            vec![LiteralValue::Int(3), LiteralValue::Int(4)],
        ]);
        let b = arr(vec![vec![LiteralValue::Int(10), LiteralValue::Int(20)]]);
        let args = vec![ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)];
        let f = ctx.context.get_function("", "SUMPRODUCT").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Error(ExcelError::new_value())
        );
    }

    #[test]
    fn sumproduct_non_numeric_treated_as_zero() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumProductFn));
        let ctx = interp(&wb);
        // {1,"x",3} * {1,1,1} => 1*1 + 0*1 + 3*1 = 4
        let a = arr(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Text("x".into()),
            LiteralValue::Int(3),
        ]]);
        let b = arr(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(1),
            LiteralValue::Int(1),
        ]]);
        let args = vec![ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)];
        let f = ctx.context.get_function("", "SUMPRODUCT").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(4.0)
        );
    }

    #[test]
    fn sumproduct_numeric_text_and_booleans_treated_as_zero() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumProductFn));
        let ctx = interp(&wb);
        // {1,"5",TRUE} * {2,2,2} => 1*2 + 0*2 + 0*2 = 2
        let a = arr(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Text("5".into()),
            LiteralValue::Boolean(true),
        ]]);
        let b = arr(vec![vec![
            LiteralValue::Int(2),
            LiteralValue::Int(2),
            LiteralValue::Int(2),
        ]]);
        let args = vec![ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)];
        let f = ctx.context.get_function("", "SUMPRODUCT").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(2.0)
        );
    }

    #[test]
    fn sumproduct_error_in_input_propagates() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumProductFn));
        let ctx = interp(&wb);
        let a = arr(vec![vec![LiteralValue::Int(1), LiteralValue::Int(2)]]);
        let e = ASTNode::new(
            ASTNodeType::Literal(LiteralValue::Error(ExcelError::new_na())),
            None,
        );
        let args = vec![ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&e, &ctx)];
        let f = ctx.context.get_function("", "SUMPRODUCT").unwrap();
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Error(err) => assert_eq!(err, "#N/A"),
            v => panic!("expected error, got {v:?}"),
        }
    }

    #[test]
    fn sumproduct_incompatible_shapes_value_error() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumProductFn));
        let ctx = interp(&wb);
        // 1x3 and 1x2 -> #VALUE!
        let a = arr(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
            LiteralValue::Int(3),
        ]]);
        let b = arr(vec![vec![LiteralValue::Int(4), LiteralValue::Int(5)]]);
        let args = vec![ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)];
        let f = ctx.context.get_function("", "SUMPRODUCT").unwrap();
        match f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal()
        {
            LiteralValue::Error(e) => assert_eq!(e, "#VALUE!"),
            v => panic!("expected value error, got {v:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::LiteralValue;

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    #[test]
    fn test_sum_caps() {
        let sum_fn = SumFn;
        let caps = sum_fn.caps();

        // Check that the expected capabilities are set
        assert!(caps.contains(crate::function::FnCaps::PURE));
        assert!(caps.contains(crate::function::FnCaps::REDUCTION));
        assert!(caps.contains(crate::function::FnCaps::NUMERIC_ONLY));
        assert!(caps.contains(crate::function::FnCaps::STREAM_OK));

        // Check that other caps are not set
        assert!(!caps.contains(crate::function::FnCaps::VOLATILE));
        assert!(!caps.contains(crate::function::FnCaps::ELEMENTWISE));
    }

    #[test]
    fn test_sum_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SumFn));
        let ctx = interp(&wb);
        let fctx = ctx.function_context(None);

        // Test basic SUM functionality by creating ArgumentHandles manually
        let dummy_ast_1 = formualizer_parse::parser::ASTNode::new(
            formualizer_parse::parser::ASTNodeType::Literal(LiteralValue::Number(1.0)),
            None,
        );
        let dummy_ast_2 = formualizer_parse::parser::ASTNode::new(
            formualizer_parse::parser::ASTNodeType::Literal(LiteralValue::Number(2.0)),
            None,
        );
        let dummy_ast_3 = formualizer_parse::parser::ASTNode::new(
            formualizer_parse::parser::ASTNodeType::Literal(LiteralValue::Number(3.0)),
            None,
        );

        let args = vec![
            ArgumentHandle::new(&dummy_ast_1, &ctx),
            ArgumentHandle::new(&dummy_ast_2, &ctx),
            ArgumentHandle::new(&dummy_ast_3, &ctx),
        ];

        let sum_fn = ctx.context.get_function("", "SUM").unwrap();
        let result = sum_fn.dispatch(&args, &fctx).unwrap().into_literal();
        assert_eq!(result, LiteralValue::Number(6.0));
    }
}

#[cfg(test)]
mod computed_array_tests {
    use super::*;
    use crate::builtins::lookup::ChooseFn;
    use crate::builtins::math::criteria_aggregates::{
        AverageIfFn, AverageIfsFn, CountAFn, CountIfFn, CountIfsFn, SumIfFn, SumIfsFn,
    };
    use crate::builtins::math::numeric::{SeriesSumFn, SumXMY2Fn, SumsqFn};
    use crate::builtins::math::reduction::MaxFn;
    use crate::builtins::reference_fns::{IndexFn, IndirectFn, OffsetFn};
    use crate::test_workbook::TestWorkbook;
    use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn workbook() -> TestWorkbook {
        crate::builtins::lookup::register_builtins();
        TestWorkbook::new()
            .with_function(Arc::new(SumFn))
            .with_function(Arc::new(CountFn))
            .with_function(Arc::new(CountAFn))
            .with_function(Arc::new(AverageFn))
            .with_function(Arc::new(MaxFn))
            .with_function(Arc::new(SeriesSumFn))
            .with_function(Arc::new(SumsqFn))
            .with_function(Arc::new(SumXMY2Fn))
            .with_function(Arc::new(ChooseFn))
            .with_function(Arc::new(IndexFn))
            .with_function(Arc::new(OffsetFn))
            .with_function(Arc::new(IndirectFn))
            .with_function(Arc::new(CountIfFn))
            .with_function(Arc::new(SumIfFn))
            .with_function(Arc::new(AverageIfFn))
            .with_function(Arc::new(CountIfsFn))
            .with_function(Arc::new(SumIfsFn))
            .with_function(Arc::new(AverageIfsFn))
            .with_cell_a1("Sheet1", "A1", LiteralValue::Number(10.0))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Number(20.0))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Number(10.0))
    }

    fn evaluate(wb: &TestWorkbook, formula: &str) -> Result<LiteralValue, ExcelError> {
        wb.interpreter()
            .evaluate_ast(&formualizer_parse::parser::parse(formula).unwrap())
            .map(CalcValue::into_literal)
    }

    #[test]
    fn sequential_sum_regressions() {
        let wb = workbook()
            .with_cell_a1("Sheet1", "D1", LiteralValue::Number(1e16))
            .with_cell_a1("Sheet1", "E1", LiteralValue::Number(1.0))
            .with_cell_a1("Sheet1", "D2", LiteralValue::Number(-1e16))
            .with_cell_a1("Sheet1", "E2", LiteralValue::Number(1.0));
        for (formula, expected) in [
            ("=SUM({10000000000000000;1;-10000000000000000;1})", 1.0),
            ("=SUM(D1:E2)", 1.0),
            ("=SUM(D1,E1:E2,D2)", 0.0),
            ("=SUM(D1,D2:E2)", 1.0),
            ("=SUM(D1,E1:E3,D2)", 0.0),
            ("=AVERAGE(D1:E2)", 0.25),
            ("=SUMIF(D1:E2,\"<>\")", 1.0),
            ("=SUMIFS(D1:E2,D1:E2,\"<>\")", 1.0),
            ("=AVERAGEIF(D1:E2,\"<>\")", 0.25),
            ("=AVERAGEIFS(D1:E2,D1:E2,\"<>\")", 0.25),
        ] {
            assert_eq!(
                evaluate(&wb, formula).unwrap(),
                LiteralValue::Number(expected),
                "{formula}"
            );
        }
    }

    #[test]
    fn ast_aggregates_consume_computed_arrays() {
        let wb = workbook();
        let cases = [
            ("=SUM(SEQUENCE(3))", LiteralValue::Number(6.0)),
            ("=COUNT(UNIQUE(A1:A3))", LiteralValue::Number(2.0)),
            ("=COUNTA(SORT(A1:A3))", LiteralValue::Number(3.0)),
            (
                "=AVERAGE(TRANSPOSE(A1:A3))",
                LiteralValue::Number(40.0 / 3.0),
            ),
            ("=MAX((A1:A3=10)*A1:A3)", LiteralValue::Number(10.0)),
            ("=SUM(OFFSET(A1,0,0,3,1))", LiteralValue::Number(40.0)),
            ("=SUM(INDIRECT(\"A1:A3\"))", LiteralValue::Number(40.0)),
        ];

        for (formula, expected) in cases {
            assert_eq!(evaluate(&wb, formula).unwrap(), expected, "{formula}");
        }
    }

    #[test]
    fn capability_functions_fall_back_to_scalar_and_array_values() {
        let wb = workbook();
        let cases = [
            ("=SUM(CHOOSE(1,5,6))", LiteralValue::Number(5.0)),
            ("=SERIESSUM(2,0,1,CHOOSE(1,3,4))", LiteralValue::Number(3.0)),
            ("=SUMSQ(CHOOSE(1,3,4))", LiteralValue::Number(9.0)),
            (
                "=SUMXMY2(CHOOSE(1,3,4),CHOOSE(1,2,5))",
                LiteralValue::Number(1.0),
            ),
            (
                "=SUM(CHOOSE(1,SEQUENCE(3),SEQUENCE(2)))",
                LiteralValue::Number(6.0),
            ),
            ("=SUM(INDEX(SEQUENCE(3),0))", LiteralValue::Number(6.0)),
        ];

        for (formula, expected) in cases {
            assert_eq!(evaluate(&wb, formula).unwrap(), expected, "{formula}");
        }
    }

    #[test]
    fn if_family_preserves_reference_errors_in_criteria_and_targets() {
        let wb = workbook();
        let formulas = [
            "=COUNTIF(OFFSET(A1,-1,0),1)",
            "=SUMIF(OFFSET(A1,-1,0),1)",
            "=AVERAGEIF(OFFSET(A1,-1,0),1)",
            "=COUNTIFS(OFFSET(A1,-1,0),1)",
            "=SUMIFS(A1,OFFSET(A1,-1,0),1)",
            "=AVERAGEIFS(A1,OFFSET(A1,-1,0),1)",
            "=SUMIF(A1,10,OFFSET(A1,-1,0))",
            "=AVERAGEIF(A1,10,OFFSET(A1,-1,0))",
            "=SUMIFS(OFFSET(A1,-1,0),A1,10)",
            "=AVERAGEIFS(OFFSET(A1,-1,0),A1,10)",
        ];

        for formula in formulas {
            assert_exact_error_value(evaluate(&wb, formula), ExcelErrorKind::Ref, None);
        }
    }

    #[test]
    fn colon_operator_keeps_reference_semantics() {
        use formualizer_parse::parser::{ASTNode, ASTNodeType};

        let wb = workbook();
        let colon = ASTNode::new(
            ASTNodeType::BinaryOp {
                op: formualizer_parse::BinaryOperator::Range,
                left: Box::new(formualizer_parse::parser::parse("=A1").unwrap()),
                right: Box::new(formualizer_parse::parser::parse("=A3").unwrap()),
            },
            None,
        );
        let sum = ASTNode::new(
            ASTNodeType::Function {
                name: "SUM".to_string(),
                args: vec![colon],
            },
            None,
        );
        assert_eq!(
            wb.interpreter().evaluate_ast(&sum).unwrap().into_literal(),
            LiteralValue::Number(40.0)
        );
    }

    #[derive(Debug)]
    struct CountedArrayFn(Arc<AtomicUsize>);

    impl Function for CountedArrayFn {
        fn caps(&self) -> crate::function::FnCaps {
            crate::function::FnCaps::VOLATILE | crate::function::FnCaps::MAY_SPILL
        }

        fn name(&self) -> &'static str {
            "COUNTED_ARRAY"
        }

        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(CalcValue::Scalar(LiteralValue::Array(vec![vec![
                LiteralValue::Number(2.0),
                LiteralValue::Number(3.0),
            ]])))
        }
    }

    #[derive(Debug)]
    struct PretokenizedRangeFn(crate::engine::CancelToken);

    impl Function for PretokenizedRangeFn {
        fn name(&self) -> &'static str {
            "PRETOKENIZED_RANGE"
        }

        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            Ok(CalcValue::Range(
                crate::engine::range_view::RangeView::from_owned_rows(
                    vec![vec![LiteralValue::Number(1.0)]],
                    ctx.date_system(),
                )
                .with_cancel_token(Some(self.0.clone())),
            ))
        }
    }

    #[derive(Debug)]
    struct CountedScalarFn(Arc<AtomicUsize>);

    impl Function for CountedScalarFn {
        fn name(&self) -> &'static str {
            "COUNTED_SCALAR"
        }

        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(CalcValue::Scalar(LiteralValue::Number(4.0)))
        }
    }

    #[derive(Debug)]
    struct ComputedFailureFn(Arc<AtomicUsize>);

    impl Function for ComputedFailureFn {
        fn name(&self) -> &'static str {
            "COMPUTED_FAILURE"
        }

        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(ExcelError::new(ExcelErrorKind::Num).with_message("computed failure sentinel"))
        }
    }

    #[derive(Debug)]
    struct ReferenceFailureFn {
        reference_calls: Arc<AtomicUsize>,
        value_calls: Arc<AtomicUsize>,
    }

    impl Function for ReferenceFailureFn {
        fn caps(&self) -> crate::function::FnCaps {
            crate::function::FnCaps::RETURNS_REFERENCE
        }

        fn name(&self) -> &'static str {
            "REFERENCE_FAILURE"
        }

        fn eval_reference<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Option<Result<formualizer_parse::parser::ReferenceType, ExcelError>> {
            self.reference_calls.fetch_add(1, Ordering::SeqCst);
            Some(Err(
                ExcelError::new(ExcelErrorKind::Ref).with_message("reference failure sentinel")
            ))
        }

        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            self.value_calls.fetch_add(1, Ordering::SeqCst);
            Ok(CalcValue::Scalar(LiteralValue::Number(999.0)))
        }
    }

    fn assert_exact_error_value(
        actual: Result<LiteralValue, ExcelError>,
        kind: ExcelErrorKind,
        message: Option<&str>,
    ) {
        let LiteralValue::Error(error) = actual.expect("reference failures are formula values")
        else {
            panic!("expected an error value");
        };
        assert_eq!(error.kind, kind);
        assert_eq!(error.message(), message);
    }

    #[test]
    fn computed_array_is_evaluated_once_and_errors_remain_exact() {
        let array_calls = Arc::new(AtomicUsize::new(0));
        let scalar_calls = Arc::new(AtomicUsize::new(0));
        let failure_calls = Arc::new(AtomicUsize::new(0));
        let reference_calls = Arc::new(AtomicUsize::new(0));
        let reference_value_calls = Arc::new(AtomicUsize::new(0));
        let wb = workbook()
            .with_function(Arc::new(CountedArrayFn(Arc::clone(&array_calls))))
            .with_function(Arc::new(CountedScalarFn(Arc::clone(&scalar_calls))))
            .with_function(Arc::new(ComputedFailureFn(Arc::clone(&failure_calls))))
            .with_function(Arc::new(ReferenceFailureFn {
                reference_calls: Arc::clone(&reference_calls),
                value_calls: Arc::clone(&reference_value_calls),
            }));

        assert_eq!(
            evaluate(&wb, "=SUM(COUNTED_ARRAY())").unwrap(),
            LiteralValue::Number(5.0)
        );
        assert_eq!(array_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            evaluate(&wb, "=SUM(COUNTED_ARRAY()*1)").unwrap(),
            LiteralValue::Number(5.0)
        );
        assert_eq!(array_calls.load(Ordering::SeqCst), 2);

        assert_eq!(
            evaluate(&wb, "=SUM(COUNTED_SCALAR())").unwrap(),
            LiteralValue::Number(4.0)
        );
        assert_eq!(scalar_calls.load(Ordering::SeqCst), 1);

        let computed = evaluate(&wb, "=SUM(COMPUTED_FAILURE())").unwrap_err();
        assert_eq!(computed.kind, ExcelErrorKind::Num);
        assert_eq!(computed.message(), Some("computed failure sentinel"));
        assert_eq!(failure_calls.load(Ordering::SeqCst), 1);

        assert_exact_error_value(
            evaluate(&wb, "=SUM(REFERENCE_FAILURE())"),
            ExcelErrorKind::Ref,
            Some("reference failure sentinel"),
        );
        assert_eq!(reference_calls.load(Ordering::SeqCst), 1);
        assert_eq!(reference_value_calls.load(Ordering::SeqCst), 0);

        assert_exact_error_value(
            evaluate(&wb, "=SUM(OFFSET(A1,-1,0))"),
            ExcelErrorKind::Ref,
            None,
        );
        assert_exact_error_value(
            evaluate(&wb, "=SUM(INDIRECT(\"not a reference\"))"),
            ExcelErrorKind::Name,
            None,
        );
    }

    #[test]
    fn pretokenized_range_keeps_cancellation_without_context_token() {
        let token = crate::engine::CancelToken::new();
        token.cancel();
        let wb = workbook().with_function(Arc::new(PretokenizedRangeFn(token)));

        let error = evaluate(&wb, "=SUM(PRETOKENIZED_RANGE())").unwrap_err();
        assert_eq!(error.kind, ExcelErrorKind::Cancelled);
        assert_eq!(error.message(), None);
    }

    #[test]
    fn computed_array_range_walk_propagates_cancellation() {
        let calls = Arc::new(AtomicUsize::new(0));
        let token = crate::engine::CancelToken::new();
        token.cancel();
        let wb = workbook()
            .with_cancellation_token(token)
            .with_function(Arc::new(CountedArrayFn(Arc::clone(&calls))));

        let error = evaluate(&wb, "=SUM(COUNTED_ARRAY())").unwrap_err();
        assert_eq!(error.kind, ExcelErrorKind::Cancelled);
        assert_eq!(error.message(), None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[cfg(test)]
mod tests_count {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_parse::LiteralValue;
    use formualizer_parse::parser::ASTNode;
    use formualizer_parse::parser::ASTNodeType;

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    #[test]
    fn count_numbers_ignores_text() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CountFn));
        let ctx = interp(&wb);
        // COUNT({1,2,"x",3}) => 3
        let arr = LiteralValue::Array(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
            LiteralValue::Text("x".into()),
            LiteralValue::Int(3),
        ]]);
        let node = ASTNode::new(ASTNodeType::Literal(arr), None);
        let args = vec![ArgumentHandle::new(&node, &ctx)];
        let f = ctx.context.get_function("", "COUNT").unwrap();
        let fctx = ctx.function_context(None);
        assert_eq!(
            f.dispatch(&args, &fctx).unwrap().into_literal(),
            LiteralValue::Number(3.0)
        );
    }

    #[test]
    fn count_multiple_args_and_scalars() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CountFn));
        let ctx = interp(&wb);
        let n1 = ASTNode::new(ASTNodeType::Literal(LiteralValue::Int(10)), None);
        let n2 = ASTNode::new(ASTNodeType::Literal(LiteralValue::Text("n".into())), None);
        let arr = LiteralValue::Array(vec![vec![LiteralValue::Int(1), LiteralValue::Int(2)]]);
        let a = ASTNode::new(ASTNodeType::Literal(arr), None);
        let args = vec![
            ArgumentHandle::new(&a, &ctx),
            ArgumentHandle::new(&n1, &ctx),
            ArgumentHandle::new(&n2, &ctx),
        ];
        let f = ctx.context.get_function("", "COUNT").unwrap();
        // Two from array + scalar 10 = 3
        let fctx = ctx.function_context(None);
        assert_eq!(
            f.dispatch(&args, &fctx).unwrap().into_literal(),
            LiteralValue::Number(3.0)
        );
    }

    #[test]
    fn count_direct_error_argument_propagates() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CountFn));
        let ctx = interp(&wb);
        let err = ASTNode::new(
            ASTNodeType::Literal(LiteralValue::Error(ExcelError::from_error_string(
                "#DIV/0!",
            ))),
            None,
        );
        let args = vec![ArgumentHandle::new(&err, &ctx)];
        let f = ctx.context.get_function("", "COUNT").unwrap();
        let fctx = ctx.function_context(None);
        match f.dispatch(&args, &fctx).unwrap().into_literal() {
            LiteralValue::Error(e) => assert_eq!(e, "#DIV/0!"),
            v => panic!("unexpected {v:?}"),
        }
    }
}

#[cfg(test)]
mod tests_average {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_parse::LiteralValue;
    use formualizer_parse::parser::ASTNode;
    use formualizer_parse::parser::ASTNodeType;

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    #[test]
    fn average_basic_numbers() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AverageFn));
        let ctx = interp(&wb);
        let arr = LiteralValue::Array(vec![vec![
            LiteralValue::Int(2),
            LiteralValue::Int(4),
            LiteralValue::Int(6),
        ]]);
        let node = ASTNode::new(ASTNodeType::Literal(arr), None);
        let args = vec![ArgumentHandle::new(&node, &ctx)];
        let f = ctx.context.get_function("", "AVERAGE").unwrap();
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(4.0)
        );
    }

    #[test]
    fn average_mixed_with_text() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AverageFn));
        let ctx = interp(&wb);
        let arr = LiteralValue::Array(vec![vec![
            LiteralValue::Int(2),
            LiteralValue::Text("x".into()),
            LiteralValue::Int(6),
        ]]);
        let node = ASTNode::new(ASTNodeType::Literal(arr), None);
        let args = vec![ArgumentHandle::new(&node, &ctx)];
        let f = ctx.context.get_function("", "AVERAGE").unwrap();
        // average of 2 and 6 = 4
        assert_eq!(
            f.dispatch(&args, &ctx.function_context(None))
                .unwrap()
                .into_literal(),
            LiteralValue::Number(4.0)
        );
    }

    #[test]
    fn average_no_numeric_div0() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AverageFn));
        let ctx = interp(&wb);
        let arr = LiteralValue::Array(vec![vec![
            LiteralValue::Text("a".into()),
            LiteralValue::Text("b".into()),
        ]]);
        let node = ASTNode::new(ASTNodeType::Literal(arr), None);
        let args = vec![ArgumentHandle::new(&node, &ctx)];
        let f = ctx.context.get_function("", "AVERAGE").unwrap();
        let fctx = ctx.function_context(None);
        match f.dispatch(&args, &fctx).unwrap().into_literal() {
            LiteralValue::Error(e) => assert_eq!(e, "#DIV/0!"),
            v => panic!("expected #DIV/0!, got {v:?}"),
        }
    }

    #[test]
    fn average_direct_error_argument_propagates() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AverageFn));
        let ctx = interp(&wb);
        let err = ASTNode::new(
            ASTNodeType::Literal(LiteralValue::Error(ExcelError::from_error_string(
                "#DIV/0!",
            ))),
            None,
        );
        let args = vec![ArgumentHandle::new(&err, &ctx)];
        let f = ctx.context.get_function("", "AVERAGE").unwrap();
        let fctx = ctx.function_context(None);
        match f.dispatch(&args, &fctx).unwrap().into_literal() {
            LiteralValue::Error(e) => assert_eq!(e, "#DIV/0!"),
            v => panic!("unexpected {v:?}"),
        }
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum VisibilityPolicy {
    IncludeAll,
    /// SUBTOTAL 1-11: rows a filter hides are skipped, manually hidden rows
    /// are counted.
    ExcludeFilterHidden,
    ExcludeManualOrFilterHidden,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum ErrorPolicy {
    Propagate,
    Ignore,
}

/// Which nested aggregate formulas in a range argument are skipped.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum NestedPolicy {
    /// SUBTOTAL: cells whose formulas call SUBTOTAL.
    SkipSubtotal,
    /// AGGREGATE options 0-3: cells whose formulas call SUBTOTAL or AGGREGATE.
    SkipSubtotalAndAggregate,
    /// AGGREGATE options 4-7: nested aggregates are counted.
    IncludeNested,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum AggregateOp {
    Average,
    Count,
    CountA,
    Max,
    Min,
    Product,
    StdevSample,
    StdevPopulation,
    Sum,
    VarSample,
    VarPopulation,
}

fn aggregate_op_from_function_num(function_num: i32) -> Option<AggregateOp> {
    match function_num {
        1 => Some(AggregateOp::Average),
        2 => Some(AggregateOp::Count),
        3 => Some(AggregateOp::CountA),
        4 => Some(AggregateOp::Max),
        5 => Some(AggregateOp::Min),
        6 => Some(AggregateOp::Product),
        7 => Some(AggregateOp::StdevSample),
        8 => Some(AggregateOp::StdevPopulation),
        9 => Some(AggregateOp::Sum),
        10 => Some(AggregateOp::VarSample),
        11 => Some(AggregateOp::VarPopulation),
        _ => None,
    }
}

fn parse_strict_int_arg(arg: &ArgumentHandle<'_, '_>) -> Result<i32, ExcelError> {
    let raw = arg.value()?.into_literal();
    if let LiteralValue::Error(e) = raw {
        return Err(e);
    }

    let n = coerce_num(&raw)?;
    if !n.is_finite() {
        return Err(ExcelError::new_value());
    }

    let rounded = n.round();
    if (n - rounded).abs() > 1e-9 {
        return Err(ExcelError::new_value());
    }

    if rounded < i32::MIN as f64 || rounded > i32::MAX as f64 {
        return Err(ExcelError::new_value());
    }

    Ok(rounded as i32)
}

fn row_is_visible(mask: Option<&arrow_array::BooleanArray>, relative_row: usize) -> bool {
    let Some(mask) = mask else {
        return true;
    };

    if relative_row >= mask.len() || mask.is_null(relative_row) {
        return true;
    }

    mask.value(relative_row)
}

fn numeric_from_range_value(value: &LiteralValue) -> Option<f64> {
    match value {
        LiteralValue::Number(n) => Some(*n),
        LiteralValue::Int(i) => Some(*i as f64),
        LiteralValue::Date(_)
        | LiteralValue::DateTime(_)
        | LiteralValue::Time(_)
        | LiteralValue::Duration(_) => coerce_num(value).ok(),
        _ => None,
    }
}

#[derive(Debug, Default)]
struct AggregateCollector {
    numeric_values: Vec<f64>,
    counta: usize,
}

impl AggregateCollector {
    fn collect_args<'a, 'b>(
        args: &[ArgumentHandle<'a, 'b>],
        start_idx: usize,
        ctx: &dyn FunctionContext<'b>,
        op: AggregateOp,
        visibility_policy: VisibilityPolicy,
        error_policy: ErrorPolicy,
        nested: NestedPolicy,
    ) -> Result<Self, ExcelError> {
        let mut out = Self::default();

        for arg in args.iter().skip(start_idx) {
            match resolve_aggregate_argument(arg, ctx)? {
                AggregateArgument::Range(view) => {
                    out.collect_range_arg(&view, ctx, op, visibility_policy, error_policy, nested)?;
                }
                AggregateArgument::ReferenceError(error) => {
                    out.consume_scalar_value(LiteralValue::Error(error), op, error_policy)?;
                }
                AggregateArgument::Scalar(value) => {
                    out.consume_scalar_value(value, op, error_policy)?;
                }
            }
        }

        Ok(out)
    }

    fn collect_range_arg<'b>(
        &mut self,
        view: &crate::engine::range_view::RangeView<'_>,
        ctx: &dyn FunctionContext<'b>,
        op: AggregateOp,
        visibility_policy: VisibilityPolicy,
        error_policy: ErrorPolicy,
        nested: NestedPolicy,
    ) -> Result<(), ExcelError> {
        let visibility_mask = match visibility_policy {
            VisibilityPolicy::IncludeAll => None,
            VisibilityPolicy::ExcludeFilterHidden => {
                ctx.get_row_visibility_mask(view, VisibilityMaskMode::ExcludeFilterHidden)
            }
            VisibilityPolicy::ExcludeManualOrFilterHidden => {
                ctx.get_row_visibility_mask(view, VisibilityMaskMode::ExcludeManualOrFilterHidden)
            }
        };

        let (_, cols) = view.dims();
        if cols == 0 {
            return Ok(());
        }

        // Cells whose formulas call SUBTOTAL (or AGGREGATE) are skipped, as
        // Excel ignores nested subtotals to avoid double counting.
        let nested_cells = match nested {
            NestedPolicy::SkipSubtotal => ctx.get_nested_subtotal_cells(view, false),
            NestedPolicy::SkipSubtotalAndAggregate => ctx.get_nested_subtotal_cells(view, true),
            NestedPolicy::IncludeNested => None,
        }
        .filter(|cells| !cells.is_empty());

        for chunk in view.iter_row_chunks() {
            let chunk = chunk?;
            for row_offset in 0..chunk.row_len {
                let rel_row = chunk.row_start + row_offset;
                if !row_is_visible(visibility_mask.as_deref(), rel_row) {
                    continue;
                }

                for col in 0..cols {
                    if nested_cells.as_ref().is_some_and(|cells| {
                        cells
                            .binary_search_by(|&(c, lo, hi)| {
                                c.cmp(&col).then(if hi < rel_row {
                                    std::cmp::Ordering::Less
                                } else if lo > rel_row {
                                    std::cmp::Ordering::Greater
                                } else {
                                    std::cmp::Ordering::Equal
                                })
                            })
                            .is_ok()
                    }) {
                        continue;
                    }
                    self.consume_range_value(view.get_cell(rel_row, col), op, error_policy)?;
                }
            }
        }

        Ok(())
    }

    fn consume_range_value(
        &mut self,
        value: LiteralValue,
        op: AggregateOp,
        error_policy: ErrorPolicy,
    ) -> Result<(), ExcelError> {
        match value {
            LiteralValue::Error(e) => {
                if op == AggregateOp::CountA {
                    if error_policy == ErrorPolicy::Ignore {
                        return Ok(());
                    }
                    self.counta += 1;
                    return Ok(());
                }
                match error_policy {
                    ErrorPolicy::Propagate => Err(e),
                    ErrorPolicy::Ignore => Ok(()),
                }
            }
            LiteralValue::Empty => Ok(()),
            other => {
                self.counta += 1;
                if let Some(n) = numeric_from_range_value(&other) {
                    self.numeric_values.push(n);
                }
                Ok(())
            }
        }
    }

    fn consume_scalar_value(
        &mut self,
        value: LiteralValue,
        op: AggregateOp,
        error_policy: ErrorPolicy,
    ) -> Result<(), ExcelError> {
        match value {
            LiteralValue::Error(e) => {
                if op == AggregateOp::CountA {
                    if error_policy == ErrorPolicy::Ignore {
                        return Ok(());
                    }
                    self.counta += 1;
                    return Ok(());
                }
                match error_policy {
                    ErrorPolicy::Propagate => Err(e),
                    ErrorPolicy::Ignore => Ok(()),
                }
            }
            LiteralValue::Array(rows) => {
                for row in rows {
                    for cell in row {
                        self.consume_range_value(cell, op, error_policy)?;
                    }
                }
                Ok(())
            }
            other => {
                match op {
                    AggregateOp::CountA => {
                        if !matches!(other, LiteralValue::Empty) {
                            self.counta += 1;
                        }
                    }
                    AggregateOp::Count => {
                        if !matches!(other, LiteralValue::Empty) && coerce_num(&other).is_ok() {
                            self.numeric_values.push(0.0);
                        }
                    }
                    _ => {
                        if let Ok(n) = coerce_num(&other) {
                            self.numeric_values.push(n);
                        }
                    }
                }
                Ok(())
            }
        }
    }

    fn variance(values: &[f64], sample: bool) -> Result<f64, ExcelError> {
        let n = values.len();
        if sample {
            if n < 2 {
                return Err(ExcelError::new_div());
            }
        } else if n == 0 {
            return Err(ExcelError::new_div());
        }

        let mean = values.iter().copied().sum::<f64>() / (n as f64);
        let mut ss = 0.0;
        for value in values {
            let d = *value - mean;
            ss += d * d;
        }

        if sample {
            Ok(ss / ((n - 1) as f64))
        } else {
            Ok(ss / (n as f64))
        }
    }

    fn finalize(self, op: AggregateOp) -> LiteralValue {
        use super::super::utils::aggregate_result;
        match op {
            AggregateOp::Average => {
                if self.numeric_values.is_empty() {
                    LiteralValue::Error(ExcelError::new_div())
                } else {
                    let sum = self.numeric_values.iter().copied().sum::<f64>();
                    aggregate_result(sum / (self.numeric_values.len() as f64))
                }
            }
            // Counts cannot overflow to non-finite; keep them branch-free.
            AggregateOp::Count => LiteralValue::Number(self.numeric_values.len() as f64),
            AggregateOp::CountA => LiteralValue::Number(self.counta as f64),
            AggregateOp::Max => aggregate_result(
                self.numeric_values
                    .iter()
                    .copied()
                    .reduce(f64::max)
                    .unwrap_or(0.0),
            ),
            AggregateOp::Min => aggregate_result(
                self.numeric_values
                    .iter()
                    .copied()
                    .reduce(f64::min)
                    .unwrap_or(0.0),
            ),
            AggregateOp::Product => {
                if self.numeric_values.is_empty() {
                    LiteralValue::Number(0.0)
                } else {
                    aggregate_result(self.numeric_values.iter().copied().product::<f64>())
                }
            }
            AggregateOp::StdevSample => match Self::variance(&self.numeric_values, true) {
                Ok(v) => aggregate_result(v.sqrt()),
                Err(e) => LiteralValue::Error(e),
            },
            AggregateOp::StdevPopulation => match Self::variance(&self.numeric_values, false) {
                Ok(v) => aggregate_result(v.sqrt()),
                Err(e) => LiteralValue::Error(e),
            },
            AggregateOp::Sum => aggregate_result(self.numeric_values.iter().copied().sum()),
            AggregateOp::VarSample => match Self::variance(&self.numeric_values, true) {
                Ok(v) => aggregate_result(v),
                Err(e) => LiteralValue::Error(e),
            },
            AggregateOp::VarPopulation => match Self::variance(&self.numeric_values, false) {
                Ok(v) => aggregate_result(v),
                Err(e) => LiteralValue::Error(e),
            },
        }
    }
}

/// SUBTOTAL and AGGREGATE read row visibility and whether referenced cells
/// hold nested subtotals, besides the referenced values. Value edits reach
/// them through ordinary dependencies; the engine dirties them when row
/// visibility changes (`DependencyGraph::mark_row_visibility_readers_dirty`).
/// The workbook-metadata context keeps them off projected template read
/// summaries, which model only the referenced cells; their dependencies come
/// from the per-formula summary.
fn row_visibility_contract(
    precision: Option<FunctionDependencyContract>,
) -> FunctionSemanticContract {
    let mut contract = FunctionSemanticContract::trusted_builtin_default(precision);
    contract.context = FunctionContextDependence::WorkbookMetadata;
    contract
}

#[derive(Debug)]
pub struct SubtotalFn;

/// [formualizer-docgen:schema:start]
/// Name: SUBTOTAL
/// Type: SubtotalFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: SUBTOTAL(arg1...: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: REDUCTION, NUMERIC_ONLY, STREAM_OK
/// [formualizer-docgen:schema:end]
impl Function for SubtotalFn {
    func_caps!(REDUCTION, NUMERIC_ONLY, STREAM_OK);

    fn name(&self) -> &'static str {
        "SUBTOTAL"
    }

    fn semantic_contract(&self, arity: usize) -> Option<FunctionSemanticContract> {
        Some(row_visibility_contract(self.dependency_contract(arity)))
    }

    fn min_args(&self) -> usize {
        2
    }

    fn variadic(&self) -> bool {
        true
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_RANGE_NUM_LENIENT_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 2 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let function_num = match parse_strict_int_arg(&args[0]) {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };

        // Rows a filter hides are skipped for every function number, as in
        // Excel; 101-111 also skip manually hidden rows.
        let (mapped_code, visibility) = if (1..=11).contains(&function_num) {
            (function_num, VisibilityPolicy::ExcludeFilterHidden)
        } else if (101..=111).contains(&function_num) {
            (
                function_num - 100,
                VisibilityPolicy::ExcludeManualOrFilterHidden,
            )
        } else {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        };

        let Some(op) = aggregate_op_from_function_num(mapped_code) else {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        };

        let collected = match AggregateCollector::collect_args(
            args,
            1,
            ctx,
            op,
            visibility,
            ErrorPolicy::Propagate,
            NestedPolicy::SkipSubtotal,
        ) {
            Ok(c) => c,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };

        Ok(crate::traits::CalcValue::Scalar(collected.finalize(op)))
    }
}

#[derive(Debug)]
pub struct AggregateFn;

/// Aggregates references with options for hidden rows, errors and nested totals.
///
/// # Remarks
/// - Function numbers `1` through `11` select the same operations as SUBTOTAL.
/// - Options `0` through `7` control whether to include hidden rows, errors, and nested SUBTOTAL or AGGREGATE results.
///
/// # Differences from Excel
/// Excel's function numbers `12` through `19`, including the array form that takes a rank or percentile, return `#N/IMPL!` in Formualizer for otherwise valid inputs.
///
/// [formualizer-docgen:schema:start]
/// Name: AGGREGATE
/// Type: AggregateFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: AGGREGATE(arg1...: number@range)
/// Arg schema: arg1{kinds=number,required=true,shape=range,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: REDUCTION, NUMERIC_ONLY, STREAM_OK
/// [formualizer-docgen:schema:end]
impl Function for AggregateFn {
    func_caps!(REDUCTION, NUMERIC_ONLY, STREAM_OK);

    fn name(&self) -> &'static str {
        "AGGREGATE"
    }

    fn semantic_contract(&self, arity: usize) -> Option<FunctionSemanticContract> {
        Some(row_visibility_contract(self.dependency_contract(arity)))
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        true
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_RANGE_NUM_LENIENT_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() < 3 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let function_num = match parse_strict_int_arg(&args[0]) {
            Ok(v) => v,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };

        // Validate options and array-form arity before selecting an unavailable
        // operation. An invalid call must not acquire an AGGREGATE root.
        let options = match parse_strict_int_arg(&args[1]) {
            Ok(v) if (0..=7).contains(&v) => v,
            Ok(_) => {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };
        if (14..=19).contains(&function_num) && args.get(3).is_none_or(ArgumentHandle::is_omitted) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let op = if (1..=11).contains(&function_num) {
            aggregate_op_from_function_num(function_num)
                .expect("validated AGGREGATE function_num maps to operation")
        } else if (12..=19).contains(&function_num) {
            let array_form = function_num >= 14;
            if array_form && args.len() != 4 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            let visibility = if options % 2 == 1 {
                VisibilityPolicy::ExcludeManualOrFilterHidden
            } else {
                VisibilityPolicy::IncludeAll
            };
            let error_policy = if matches!(options, 2 | 3 | 6 | 7) {
                ErrorPolicy::Ignore
            } else {
                ErrorPolicy::Propagate
            };
            let nested = if options <= 3 {
                NestedPolicy::SkipSubtotalAndAggregate
            } else {
                NestedPolicy::IncludeNested
            };
            // Reuse established data traversal/visibility/error policies without
            // including array-form k as another data point. No unavailable
            // receipt may precede a propagated data error.
            let data_args = if array_form { &args[..3] } else { args };
            let data = match AggregateCollector::collect_args(
                data_args,
                2,
                ctx,
                AggregateOp::Sum,
                visibility,
                error_policy,
                nested,
            ) {
                Ok(data) => data,
                Err(error) => {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
            };
            let n = data.numeric_values.len();
            let mut unverified = data.numeric_values.iter().any(|value| !value.is_finite());
            // Direct text/logical/date coercion is not established by the
            // numeric array/range domain fixtures. Preserve uncertainty rather
            // than assert that a skipped/coerced scalar is a valid domain.
            for arg in data_args.iter().skip(2) {
                if matches!(
                    arg.value()?.as_scalar(),
                    Some(
                        LiteralValue::Text(_)
                            | LiteralValue::Boolean(_)
                            | LiteralValue::Date(_)
                            | LiteralValue::DateTime(_)
                            | LiteralValue::Time(_)
                            | LiteralValue::Duration(_)
                    )
                ) {
                    unverified = true;
                }
            }
            if array_form {
                let raw_k = args[3].value()?.into_literal();
                if let LiteralValue::Error(error) = raw_k {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
                if matches!(raw_k, LiteralValue::Array(_)) {
                    unverified = true;
                } else {
                    let k = match coerce_num(&raw_k) {
                        Ok(k) if k.is_finite() => k,
                        Ok(_) => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                                ExcelError::new_num(),
                            )));
                        }
                        Err(error) => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                                error,
                            )));
                        }
                    };
                    let valid = match function_num {
                        14 | 15 => k.trunc() >= 1.0 && k.trunc() <= n as f64,
                        16 => (0.0..=1.0).contains(&k),
                        17 => (0.0..=4.0).contains(&k.trunc()),
                        18 => {
                            k > 0.0
                                && k < 1.0
                                && k * (n as f64 + 1.0) >= 1.0
                                && k * (n as f64 + 1.0) <= n as f64
                        }
                        19 => {
                            (1.0..=3.0).contains(&k.trunc())
                                && k.trunc() / 4.0 * (n as f64 + 1.0) >= 1.0
                                && k.trunc() / 4.0 * (n as f64 + 1.0) <= n as f64
                        }
                        _ => unreachable!(),
                    };
                    // An uncertain data coercion may change n, but cannot make
                    // a syntactically invalid percentile/quartile k valid.
                    let independent_invalid = match function_num {
                        14 | 15 => k.trunc() < 1.0,
                        16 | 18 => {
                            !(0.0..=1.0).contains(&k)
                                || (function_num == 18 && (k == 0.0 || k == 1.0))
                        }
                        17 => !(0.0..=4.0).contains(&k.trunc()),
                        19 => !(1.0..=3.0).contains(&k.trunc()),
                        _ => false,
                    };
                    if independent_invalid || (!unverified && !valid) {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            ExcelError::new_num(),
                        )));
                    }
                }
            }
            if array_form && !unverified && n == 0 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_num(),
                )));
            }
            if unverified {
                ctx.report_unavailable_operation(
                    crate::operation_diagnostics::UnavailableOperation::UnverifiedFunctionMode {
                        name: self.name().into(),
                        mode: "data_or_k_domain",
                    },
                );
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::NImpl),
                )));
            }
            ctx.report_unavailable_operation(
                crate::operation_diagnostics::UnavailableOperation::UnimplementedFunction {
                    name: "AGGREGATE".into(),
                },
            );
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::NImpl),
            )));
        } else {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        };

        // Options 0-3 skip nested SUBTOTAL and AGGREGATE cells; 4-7 count
        // them. Odd options skip hidden rows, 2-3 and 6-7 skip errors.
        let visibility = if options % 2 == 1 {
            VisibilityPolicy::ExcludeManualOrFilterHidden
        } else {
            VisibilityPolicy::IncludeAll
        };
        let error_policy = if matches!(options, 2 | 3 | 6 | 7) {
            ErrorPolicy::Ignore
        } else {
            ErrorPolicy::Propagate
        };
        let nested = if options <= 3 {
            NestedPolicy::SkipSubtotalAndAggregate
        } else {
            NestedPolicy::IncludeNested
        };

        let collected = match AggregateCollector::collect_args(
            args,
            2,
            ctx,
            op,
            visibility,
            error_policy,
            nested,
        ) {
            Ok(c) => c,
            Err(e) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        };

        Ok(crate::traits::CalcValue::Scalar(collected.finalize(op)))
    }
}

#[cfg(test)]
mod tests_subtotal_aggregate {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_common::{ExcelErrorKind, LiteralValue};
    use formualizer_parse::parser::{ASTNode, ASTNodeType};

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    fn lit(value: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(value), None)
    }

    fn dispatch(
        ctx: &crate::interpreter::Interpreter<'_>,
        fn_name: &str,
        nodes: &[ASTNode],
    ) -> LiteralValue {
        let args: Vec<_> = nodes.iter().map(|n| ArgumentHandle::new(n, ctx)).collect();
        let f = ctx.context.get_function("", fn_name).expect("function");
        f.dispatch(&args, &ctx.function_context(None))
            .expect("dispatch")
            .into_literal()
    }

    fn assert_num_close(value: LiteralValue, expected: f64) {
        match value {
            LiteralValue::Number(n) => assert!((n - expected).abs() < 1e-9, "{n} != {expected}"),
            LiteralValue::Int(i) => assert!(((i as f64) - expected).abs() < 1e-9),
            other => panic!("expected numeric {expected}, got {other:?}"),
        }
    }

    fn assert_error_kind(value: LiteralValue, expected: ExcelErrorKind) {
        match value {
            LiteralValue::Error(e) => assert_eq!(e.kind, expected),
            other => panic!("expected error {:?}, got {other:?}", expected),
        }
    }

    #[test]
    fn subtotal_function_num_mapping_basics() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SubtotalFn));
        let ctx = interp(&wb);
        let values = LiteralValue::Array(vec![vec![
            LiteralValue::Int(1),
            LiteralValue::Int(2),
            LiteralValue::Int(3),
        ]]);

        let cases: &[(i64, f64)] = &[
            (1, 2.0),
            (2, 3.0),
            (3, 3.0),
            (4, 3.0),
            (5, 1.0),
            (6, 6.0),
            (7, 1.0),
            (8, (2.0f64 / 3.0).sqrt()),
            (9, 6.0),
            (10, 1.0),
            (11, 2.0 / 3.0),
        ];

        for (code, expected) in cases {
            let args = vec![lit(LiteralValue::Int(*code)), lit(values.clone())];
            let out = dispatch(&ctx, "SUBTOTAL", &args);
            assert_num_close(out, *expected);
        }
    }

    #[test]
    fn subtotal_counta_counts_errors_as_non_empty() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SubtotalFn));
        let ctx = interp(&wb);

        let args = vec![
            lit(LiteralValue::Int(3)),
            lit(LiteralValue::Array(vec![vec![
                LiteralValue::Int(1),
                LiteralValue::Error(ExcelError::new_div()),
                LiteralValue::Text("x".into()),
                LiteralValue::Text("".into()),
            ]])),
        ];
        let out = dispatch(&ctx, "SUBTOTAL", &args);
        assert_num_close(out, 4.0);
    }

    #[test]
    fn subtotal_invalid_function_num_returns_value_error() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SubtotalFn));
        let ctx = interp(&wb);

        let args = vec![
            lit(LiteralValue::Number(9.5)),
            lit(LiteralValue::Array(vec![vec![LiteralValue::Int(1)]])),
        ];
        let out = dispatch(&ctx, "SUBTOTAL", &args);
        assert_error_kind(out, ExcelErrorKind::Value);
    }

    #[test]
    fn subtotal_requires_ref_argument() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(SubtotalFn));
        let ctx = interp(&wb);

        let out = dispatch(&ctx, "SUBTOTAL", &[lit(LiteralValue::Int(9))]);
        assert_error_kind(out, ExcelErrorKind::Value);
    }

    #[test]
    fn aggregate_requires_options_and_ref_argument() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AggregateFn));
        let ctx = interp(&wb);

        let out = dispatch(
            &ctx,
            "AGGREGATE",
            &[lit(LiteralValue::Int(9)), lit(LiteralValue::Int(0))],
        );
        assert_error_kind(out, ExcelErrorKind::Value);
    }

    #[test]
    fn aggregate_options_zero_to_three_control_error_behavior() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AggregateFn));
        let ctx = interp(&wb);
        let values = LiteralValue::Array(vec![vec![
            LiteralValue::Int(10),
            LiteralValue::Error(ExcelError::new_div()),
            LiteralValue::Int(30),
        ]]);

        let opt0 = dispatch(
            &ctx,
            "AGGREGATE",
            &[
                lit(LiteralValue::Int(9)),
                lit(LiteralValue::Int(0)),
                lit(values.clone()),
            ],
        );
        assert_error_kind(opt0, ExcelErrorKind::Div);

        let opt1 = dispatch(
            &ctx,
            "AGGREGATE",
            &[
                lit(LiteralValue::Int(9)),
                lit(LiteralValue::Int(1)),
                lit(values.clone()),
            ],
        );
        assert_error_kind(opt1, ExcelErrorKind::Div);

        let opt2 = dispatch(
            &ctx,
            "AGGREGATE",
            &[
                lit(LiteralValue::Int(9)),
                lit(LiteralValue::Int(2)),
                lit(values.clone()),
            ],
        );
        assert_num_close(opt2, 40.0);

        let opt3 = dispatch(
            &ctx,
            "AGGREGATE",
            &[
                lit(LiteralValue::Int(9)),
                lit(LiteralValue::Int(3)),
                lit(values),
            ],
        );
        assert_num_close(opt3, 40.0);
    }

    #[test]
    fn aggregate_counta_option_ignore_errors_skips_error_values() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AggregateFn));
        let ctx = interp(&wb);

        let out = dispatch(
            &ctx,
            "AGGREGATE",
            &[
                lit(LiteralValue::Int(3)),
                lit(LiteralValue::Int(2)),
                lit(LiteralValue::Array(vec![vec![
                    LiteralValue::Int(1),
                    LiteralValue::Error(ExcelError::new_div()),
                    LiteralValue::Text("x".into()),
                ]])),
            ],
        );
        assert_num_close(out, 2.0);
    }

    #[test]
    fn aggregate_options_four_to_seven_count_values() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AggregateFn));
        let ctx = interp(&wb);
        let values = || {
            lit(LiteralValue::Array(vec![vec![
                LiteralValue::Int(1),
                LiteralValue::Error(ExcelError::new_div()),
                LiteralValue::Int(3),
            ]]))
        };
        let run = |option: i64| {
            dispatch(
                &ctx,
                "AGGREGATE",
                &[
                    lit(LiteralValue::Int(9)),
                    lit(LiteralValue::Int(option)),
                    values(),
                ],
            )
        };

        assert_error_kind(run(4), ExcelErrorKind::Div);
        assert_error_kind(run(5), ExcelErrorKind::Div);
        assert_num_close(run(6), 4.0);
        assert_num_close(run(7), 4.0);
    }

    #[test]
    fn aggregate_unsupported_function_num_returns_nimpl() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(AggregateFn));
        let ctx = interp(&wb);

        let out = dispatch(
            &ctx,
            "AGGREGATE",
            &[
                lit(LiteralValue::Int(12)),
                lit(LiteralValue::Int(0)),
                lit(LiteralValue::Array(vec![vec![LiteralValue::Int(1)]])),
            ],
        );
        assert_error_kind(out, ExcelErrorKind::NImpl);
    }
}

pub fn register_builtins() {
    crate::function_registry::register_builtin(std::sync::Arc::new(SumProductFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(SumFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(CountFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(AverageFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(SubtotalFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(AggregateFn));
}
