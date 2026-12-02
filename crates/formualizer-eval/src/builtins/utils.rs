use crate::args::{ArgSchema, CoercionPolicy, ShapeKind};
use formualizer_common::{DateSystem, ExcelError, LiteralValue};
use std::sync::LazyLock;

/// Small epsilon used to detect near-zero denominators in trig/hyperbolic functions.
pub const EPSILON_NEAR_ZERO: f64 = 1e-12;

/// Final non-finite guard for numeric aggregate results (SUM/MIN/MAX/...):
/// Excel never surfaces inf/NaN — an overflowed aggregate is `#NUM\!`, the
/// same parity rule operators already apply via `coercion::sanitize_numeric`.
/// One branch per aggregate CALL (apply to the finished reduction, never per
/// element — arrow kernels stay untouched).
pub fn aggregate_result(n: f64) -> LiteralValue {
    if n.is_finite() {
        LiteralValue::Number(n)
    } else {
        LiteralValue::Error(ExcelError::new_num())
    }
}

/// Coerce a `LiteralValue` to `f64` using Excel semantics.
/// - Number/Int map to f64
/// - Boolean maps to 1.0/0.0
/// - Empty maps to 0.0
/// - Others -> `#VALUE!`
pub fn coerce_num(value: &LiteralValue) -> Result<f64, ExcelError> {
    crate::coercion::to_number_lenient(value)
}

/// Get a single numeric argument, with count and error checks.
pub fn unary_numeric_arg<'a, 'b>(
    args: &'a [crate::traits::ArgumentHandle<'a, 'b>],
) -> Result<f64, ExcelError> {
    if args.len() != 1 {
        return Err(ExcelError::new_value()
            .with_message(format!("Expected 1 argument, got {}", args.len())));
    }
    let v = args[0].value()?.into_literal();
    match v {
        LiteralValue::Error(e) => Err(e),
        other => coerce_num(&other),
    }
}

/// Get two numeric arguments, with count and error checks.
pub fn binary_numeric_args<'a, 'b>(
    args: &'a [crate::traits::ArgumentHandle<'a, 'b>],
) -> Result<(f64, f64), ExcelError> {
    if args.len() != 2 {
        return Err(ExcelError::new_value()
            .with_message(format!("Expected 2 arguments, got {}", args.len())));
    }
    let a = args[0].value()?.into_literal();
    let b = args[1].value()?.into_literal();
    let a_num = match a {
        LiteralValue::Error(e) => return Err(e),
        other => coerce_num(&other)?,
    };
    let b_num = match b {
        LiteralValue::Error(e) => return Err(e),
        other => coerce_num(&other)?,
    };
    Ok((a_num, b_num))
}

fn calc_from_literal<'b>(
    v: LiteralValue,
    date_system: crate::engine::DateSystem,
) -> crate::traits::CalcValue<'b> {
    match v {
        LiteralValue::Array(rows) => crate::traits::CalcValue::Range(
            crate::engine::range_view::RangeView::from_owned_rows(rows, date_system),
        ),
        other => crate::traits::CalcValue::Scalar(other),
    }
}

/* ─────────────────── generated-array allocation guard ───────────────────
 *
 * Builtins that materialize a whole array result as `Vec<Vec<LiteralValue>>`
 * before the engine ever sees it (generators such as SEQUENCE/RANDARRAY, and
 * elementwise selections such as IFERROR/IFNA) must bound the output shape
 * BEFORE allocating: `=SEQUENCE(1e6,1e6)` would otherwise attempt a
 * 10^12-cell allocation.
 *
 * Cap rationale:
 * - Per-dimension: Excel sheet limits (1,048,576 rows × 16,384 cols — the
 *   same values as `EvalConfig::default().max_sheet_rows/max_sheet_cols`).
 *   A generated array larger than a sheet can never spill successfully
 *   (`SpillBoundsPolicy::Strict`), so it is `#NUM!` unconditionally.
 * - Total cells: the materialisation cell budget
 *   (`evaluation_budgets.scratch.materialized_array_cells`, default 2^24 =
 *   16,777,216). `LiteralValue` is ≥32 bytes, so the default bounds the
 *   transient allocation near ~0.5 GiB — three orders of magnitude above
 *   the engine's default spill cap (`SpillConfig::max_spill_cells` = 10,000)
 *   which would reject the result downstream anyway. Anything larger risks
 *   OOM before that downstream guard can run. The same budget bounds every
 *   range or array copied into a dense array (`CalcValue::into_literal`,
 *   array operators, functions that copy their input).
 *
 * This is a per-array bound, not resource accounting: it does not charge
 * the evaluation ledger.
 */
pub(crate) const GENERATED_ARRAY_MAX_ROWS: i64 = 1_048_576;
pub(crate) const GENERATED_ARRAY_MAX_COLS: i64 = 16_384;
pub(crate) const GENERATED_ARRAY_MAX_CELLS: u64 =
    crate::engine::resource_ledger::DEFAULT_MATERIALIZED_ARRAY_CELLS;

/// Returns `Some(#NUM!)` when a `rows x cols` generated array exceeds the
/// grid or the materialisation cell budget (`cells`, from
/// `FunctionContext::materialized_array_cells`, default
/// [`GENERATED_ARRAY_MAX_CELLS`]); the cell count is the shared check in
/// `resource_ledger`. Callers have already rejected `rows <= 0 || cols <= 0`.
pub(crate) fn generated_array_too_large(rows: i64, cols: i64, cells: u64) -> Option<ExcelError> {
    if rows > GENERATED_ARRAY_MAX_ROWS || cols > GENERATED_ARRAY_MAX_COLS {
        return Some(ExcelError::new(formualizer_common::ExcelErrorKind::Num));
    }
    // 1 <= rows, cols within the grid here, so both fit usize.
    crate::engine::resource_ledger::materialized_cells_exceed(rows as usize, cols as usize, cells)
}

/// [`generated_array_too_large`] for an already-computed output shape.
/// Dimensions that do not fit `i64` fail closed.
pub(crate) fn materialized_shape_too_large(
    shape: (usize, usize),
    cells: u64,
) -> Option<ExcelError> {
    match (i64::try_from(shape.0), i64::try_from(shape.1)) {
        (Ok(rows), Ok(cols)) => generated_array_too_large(rows, cols, cells),
        _ => Some(ExcelError::new(formualizer_common::ExcelErrorKind::Num)),
    }
}

/// Evaluate and materialize an output in row-major order, within the
/// workbook's array and cancellation limits.
pub(crate) fn generate_array<'b>(
    (rows, cols): (usize, usize),
    ctx: &dyn crate::traits::FunctionContext<'b>,
    mut value: impl FnMut(usize, usize) -> Result<LiteralValue, ExcelError>,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    if rows == 0 || cols == 0 {
        return Err(ExcelError::new(formualizer_common::ExcelErrorKind::Calc)
            .with_message("Empty arrays are not supported"));
    }
    if let Some(error) = materialized_shape_too_large((rows, cols), ctx.materialized_array_cells())
    {
        return Err(error);
    }
    let token = ctx.cancellation_token();
    let is_cancelled = || token.as_ref().is_some_and(|token| token.is_cancelled());
    let mut poll = CancelPoll::new(&is_cancelled);
    if rows == 1 && cols == 1 {
        poll.advance(1)?;
        return value(0, 0).map(crate::traits::CalcValue::Scalar);
    }
    // The cell budget does not bound text: one generated cell may hold 32,767
    // characters (`MAKEARRAY(4096,4096,LAMBDA(r,c,REPT("x",32767)))`).
    let mut text =
        crate::engine::resource_ledger::ArrayTextMeter::new(ctx.materialized_array_text_bytes());
    let mut output = Vec::with_capacity(rows);
    for r in 0..rows {
        let mut row = Vec::with_capacity(cols);
        for c in 0..cols {
            poll.advance(1)?;
            let element = value(r, c)?;
            text.charge(&element)?;
            row.push(element);
        }
        output.push(row);
    }
    crate::engine::range_view::RangeView::try_from_owned_rows(output, ctx.date_system(), token)
        .map(crate::traits::CalcValue::Range)
}

/// Extract a single cell without materializing a multi-cell range.
pub(crate) fn single_value(value: crate::traits::CalcValue<'_>) -> Option<LiteralValue> {
    use crate::traits::CalcValue;
    match value {
        CalcValue::Range(range) if range.dims() == (1, 1) => Some(range.get_cell(0, 0)),
        CalcValue::Range(_) | CalcValue::Callable(_) => None,
        CalcValue::Scalar(LiteralValue::Array(mut rows))
            if rows.len() == 1 && rows[0].len() == 1 =>
        {
            rows.pop()?.pop()
        }
        CalcValue::Scalar(LiteralValue::Array(_)) => None,
        CalcValue::Scalar(value) | CalcValue::AnnotatedScalar(value, _) => Some(value),
    }
}

pub(crate) fn positive_array_dimension(
    arg: &crate::traits::ArgumentHandle<'_, '_>,
) -> Result<i64, ExcelError> {
    let value = single_value(arg.value()?).ok_or_else(ExcelError::new_value)?;
    let number = coerce_num(&value)?;
    if !number.is_finite() || number < 1.0 {
        return Err(ExcelError::new_value().with_message("Array dimensions must be positive"));
    }
    Ok(number as i64)
}

/// Number of visited cells between cancellation polls in eager array walks.
pub(crate) const CANCEL_POLL_CELLS: usize = 4096;

/// Cell-count based cancellation polling for eager walks over arrays that
/// are not driven by a [`RangeView`](crate::engine::range_view::RangeView)
/// segment iterator. The first [`Self::advance`] always polls, so a
/// cancellation raised before a walk starts is observed even for tiny or
/// single-row inputs; later polls happen every [`CANCEL_POLL_CELLS`] cells,
/// so one very wide row is still interrupted mid-row.
pub(crate) struct CancelPoll<'p> {
    is_cancelled: &'p dyn Fn() -> bool,
    since_poll: usize,
}

impl<'p> CancelPoll<'p> {
    pub(crate) fn new(is_cancelled: &'p dyn Fn() -> bool) -> Self {
        Self {
            is_cancelled,
            since_poll: CANCEL_POLL_CELLS,
        }
    }

    /// Records `cells` of work, polling first when the stride is reached.
    #[inline]
    pub(crate) fn advance(&mut self, cells: usize) -> Result<(), ExcelError> {
        if self.since_poll >= CANCEL_POLL_CELLS {
            self.since_poll = 0;
            if (self.is_cancelled)() {
                return Err(ExcelError::new(
                    formualizer_common::ExcelErrorKind::Cancelled,
                ));
            }
        }
        self.since_poll = self.since_poll.saturating_add(cells);
        Ok(())
    }
}

/// The stop check for a builtin's own loop: a walk by `get_cell`, a day or
/// period stepper, a grouping pass. It charges the request's work budget and
/// polls the cancel token, the deadline included, on the first step and then
/// every [`CANCEL_POLL_CELLS`] steps, so a loop whose length is set by the
/// formula's inputs stops within one stride of any of the three.
pub(crate) struct WorkPoll {
    token: Option<crate::engine::CancelToken>,
    pending: u64,
    polled: bool,
    /// Units [`Self::tick_and_poll`] has not charged yet.
    deferred: u64,
}

impl WorkPoll {
    pub(crate) fn new(token: Option<crate::engine::CancelToken>) -> Self {
        Self {
            token,
            pending: 0,
            polled: false,
            deferred: 0,
        }
    }

    /// Records one step (about one cell read).
    #[inline]
    pub(crate) fn tick(&mut self) -> Result<(), ExcelError> {
        self.advance(1)
    }

    /// Records `steps` of work done since the last call.
    #[inline]
    pub(crate) fn advance(&mut self, steps: u64) -> Result<(), ExcelError> {
        self.pending = self.pending.saturating_add(steps);
        if self.polled && self.pending < CANCEL_POLL_CELLS as u64 {
            return Ok(());
        }
        self.poll()
    }

    /// Records one step and polls now, whatever the stride: before a step of
    /// unbounded cost, such as one call of a function per array element.
    /// Cancellation and the deadline are checked on every step; without a
    /// work budget the units are charged in batches (see
    /// [`checkpoint_deferred`](crate::engine::cancel::checkpoint_deferred)).
    #[inline]
    pub(crate) fn tick_and_poll(&mut self) -> Result<(), ExcelError> {
        crate::engine::cancel::checkpoint_deferred(self.token.as_ref(), &mut self.deferred)
    }

    #[inline]
    fn poll(&mut self) -> Result<(), ExcelError> {
        self.polled = true;
        let units = std::mem::take(&mut self.pending);
        crate::engine::cancel::checkpoint(self.token.as_ref(), units)
    }
}

impl Drop for WorkPoll {
    fn drop(&mut self) {
        crate::engine::cancel::flush_deferred_work(self.token.as_ref(), self.deferred);
    }
}

/// A 2D argument for elementwise builtins: a view, an owned array, or a
/// scalar that broadcasts over any shape. Out-of-bounds reads are `Empty`.
pub(crate) enum Grid<'b> {
    Range(crate::engine::range_view::RangeView<'b>),
    Array(Vec<Vec<LiteralValue>>),
    Scalar(LiteralValue),
}

impl<'b> Grid<'b> {
    pub(crate) fn shape(&self) -> (usize, usize) {
        match self {
            Grid::Range(rv) => rv.dims(),
            Grid::Array(arr) => (arr.len(), arr.first().map(|r| r.len()).unwrap_or(0)),
            Grid::Scalar(_) => (1, 1),
        }
    }

    pub(crate) fn get(&self, r: usize, c: usize) -> LiteralValue {
        match self {
            Grid::Range(rv) => rv.get_cell(r, c),
            Grid::Array(arr) => arr
                .get(r)
                .and_then(|row| row.get(c))
                .cloned()
                .unwrap_or(LiteralValue::Empty),
            Grid::Scalar(v) => v.clone(),
        }
    }
}

pub fn unary_numeric_elementwise<'a, 'b, F>(
    args: &'a [crate::traits::ArgumentHandle<'a, 'b>],
    ctx: &dyn crate::traits::FunctionContext<'b>,
    mut f: F,
) -> Result<crate::traits::CalcValue<'b>, ExcelError>
where
    F: FnMut(f64) -> Result<LiteralValue, ExcelError>,
{
    if args.len() != 1 {
        return Err(ExcelError::new_value()
            .with_message(format!("Expected 1 argument, got {}", args.len())));
    }

    let shape = if let Ok(rv) = args[0].range_view() {
        rv.dims()
    } else if let Ok(cv) = args[0].value() {
        match cv.into_literal() {
            LiteralValue::Array(arr) => (arr.len(), arr.first().map(|r| r.len()).unwrap_or(0)),
            _ => (1, 1),
        }
    } else {
        (1, 1)
    };

    if shape != (1, 1) {
        if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
            shape.0,
            shape.1,
            ctx.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }
        let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(shape.0);
        if let Ok(view) = args[0].range_view() {
            if view.has_uniform_tail() {
                let locale = ctx.locale();
                let mut eval_cell = |cell: LiteralValue| -> Result<LiteralValue, ExcelError> {
                    let num_opt = match &cell {
                        LiteralValue::Error(e) => return Err(e.clone()),
                        other => {
                            crate::coercion::to_number_lenient_with_locale(other, &locale).ok()
                        }
                    };
                    match num_opt {
                        Some(n) => f(n),
                        None => Ok(LiteralValue::Error(
                            ExcelError::new_value()
                                .with_message("Element is not coercible to number"),
                        )),
                    }
                };
                let active = view.active_dims();
                let out_view = crate::engine::range_view::build_tailed_range_view(
                    shape,
                    active,
                    ctx.date_system(),
                    ctx.cancellation_token(),
                    ctx.materialized_array_cells(),
                    ctx.materialized_array_text_bytes(),
                    |pos| {
                        let cell = match pos {
                            crate::engine::range_view::TailPos::Core(r, c) => view.get_cell(r, c),
                            crate::engine::range_view::TailPos::Right(r) => view.right_tail_cell(r),
                            crate::engine::range_view::TailPos::Bottom(c) => {
                                view.bottom_tail_cell(c)
                            }
                            crate::engine::range_view::TailPos::Corner => view.corner_tail_cell(),
                        };
                        eval_cell(cell)
                    },
                )?;
                return Ok(crate::traits::CalcValue::Range(out_view));
            }
            view.for_each_row(&mut |row| {
                let mut out_row: Vec<LiteralValue> = Vec::with_capacity(row.len());
                for cell in row.iter() {
                    let num_opt = match cell {
                        LiteralValue::Error(e) => return Err(e.clone()),
                        other => {
                            crate::coercion::to_number_lenient_with_locale(other, &ctx.locale())
                                .ok()
                        }
                    };
                    match num_opt {
                        Some(n) => out_row.push(f(n)?),
                        None => out_row.push(LiteralValue::Error(
                            ExcelError::new_value()
                                .with_message("Element is not coercible to number"),
                        )),
                    }
                }
                out.push(out_row);
                Ok(())
            })?;
        } else {
            let v = args[0].value()?.into_literal();
            let LiteralValue::Array(arr) = v else {
                // Defensive: if shape says array but value isn't, treat as scalar.
                let x = unary_numeric_arg(args)?;
                return Ok(calc_from_literal(f(x)?, ctx.date_system()));
            };

            for row in arr {
                let mut out_row: Vec<LiteralValue> = Vec::with_capacity(row.len());
                for cell in row {
                    let num_opt = match &cell {
                        LiteralValue::Error(e) => return Err(e.clone()),
                        other => {
                            crate::coercion::to_number_lenient_with_locale(other, &ctx.locale())
                                .ok()
                        }
                    };
                    match num_opt {
                        Some(n) => out_row.push(f(n)?),
                        None => out_row.push(LiteralValue::Error(
                            ExcelError::new_value()
                                .with_message("Element is not coercible to number"),
                        )),
                    }
                }
                out.push(out_row);
            }
        }

        return Ok(calc_from_literal(
            LiteralValue::Array(out),
            ctx.date_system(),
        ));
    }

    let x = unary_numeric_arg(args)?;
    Ok(calc_from_literal(f(x)?, ctx.date_system()))
}

pub fn binary_numeric_elementwise<'a, 'b, F>(
    args: &'a [crate::traits::ArgumentHandle<'a, 'b>],
    ctx: &dyn crate::traits::FunctionContext<'b>,
    mut f: F,
) -> Result<crate::traits::CalcValue<'b>, ExcelError>
where
    F: FnMut(f64, f64) -> Result<LiteralValue, ExcelError>,
{
    if args.len() != 2 {
        return Err(ExcelError::new_value()
            .with_message(format!("Expected 2 arguments, got {}", args.len())));
    }

    use crate::broadcast::{broadcast_shape, project_index};

    fn to_grid<'a, 'b>(ah: &crate::traits::ArgumentHandle<'a, 'b>) -> Result<Grid<'b>, ExcelError> {
        if let Ok(rv) = ah.range_view() {
            return Ok(Grid::Range(rv));
        }
        let v = ah.value()?.into_literal();
        Ok(match v {
            LiteralValue::Array(arr) => Grid::Array(arr),
            other => Grid::Scalar(other),
        })
    }

    let g0 = to_grid(&args[0])?;
    let g1 = to_grid(&args[1])?;
    let s0 = g0.shape();
    let s1 = g1.shape();
    let target = broadcast_shape(&[s0, s1])?;

    if target != (1, 1) {
        if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
            target.0,
            target.1,
            ctx.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }
        let has_tail = matches!(&g0, Grid::Range(rv) if rv.has_uniform_tail())
            || matches!(&g1, Grid::Range(rv) if rv.has_uniform_tail());
        if has_tail {
            let op0 = match g0 {
                Grid::Range(rv) => crate::engine::range_view::TailedOperand::Range(rv),
                Grid::Array(arr) => crate::engine::range_view::TailedOperand::Array(arr),
                Grid::Scalar(v) => crate::engine::range_view::TailedOperand::Scalar(v),
            };
            let op1 = match g1 {
                Grid::Range(rv) => crate::engine::range_view::TailedOperand::Range(rv),
                Grid::Array(arr) => crate::engine::range_view::TailedOperand::Array(arr),
                Grid::Scalar(v) => crate::engine::range_view::TailedOperand::Scalar(v),
            };
            let active = crate::engine::range_view::combined_active_dims(target, &[&op0, &op1]);
            let locale = ctx.locale();
            let mut eval_pair = |lv0: LiteralValue,
                                 lv1: LiteralValue|
             -> Result<LiteralValue, ExcelError> {
                let n0 = match &lv0 {
                    LiteralValue::Error(e) => return Err(e.clone()),
                    other => crate::coercion::to_number_lenient_with_locale(other, &locale).ok(),
                };
                let n1 = match &lv1 {
                    LiteralValue::Error(e) => return Err(e.clone()),
                    other => crate::coercion::to_number_lenient_with_locale(other, &locale).ok(),
                };
                match (n0, n1) {
                    (Some(a), Some(b)) => f(a, b),
                    _ => Ok(LiteralValue::Error(
                        ExcelError::new_value()
                            .with_message("Elements are not coercible to numbers"),
                    )),
                }
            };
            let out_view = crate::engine::range_view::build_tailed_range_view(
                target,
                active,
                ctx.date_system(),
                ctx.cancellation_token(),
                ctx.materialized_array_cells(),
                ctx.materialized_array_text_bytes(),
                |pos| match pos {
                    crate::engine::range_view::TailPos::Core(r, c) => {
                        eval_pair(op0.get_core(r, c), op1.get_core(r, c))
                    }
                    crate::engine::range_view::TailPos::Right(r) => {
                        eval_pair(op0.get_right_tail(r), op1.get_right_tail(r))
                    }
                    crate::engine::range_view::TailPos::Bottom(c) => {
                        eval_pair(op0.get_bottom_tail(c), op1.get_bottom_tail(c))
                    }
                    crate::engine::range_view::TailPos::Corner => {
                        eval_pair(op0.get_corner_tail(), op1.get_corner_tail())
                    }
                },
            )?;
            return Ok(crate::traits::CalcValue::Range(out_view));
        }
        let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(target.0);
        for r in 0..target.0 {
            let mut out_row = Vec::with_capacity(target.1);
            for c in 0..target.1 {
                let (r0, c0) = project_index((r, c), s0);
                let (r1, c1) = project_index((r, c), s1);
                let lv0 = g0.get(r0, c0);
                let lv1 = g1.get(r1, c1);

                let n0 = match &lv0 {
                    LiteralValue::Error(e) => return Err(e.clone()),
                    other => {
                        crate::coercion::to_number_lenient_with_locale(other, &ctx.locale()).ok()
                    }
                };
                let n1 = match &lv1 {
                    LiteralValue::Error(e) => return Err(e.clone()),
                    other => {
                        crate::coercion::to_number_lenient_with_locale(other, &ctx.locale()).ok()
                    }
                };

                let out_cell = match (n0, n1) {
                    (Some(a), Some(b)) => f(a, b)?,
                    _ => LiteralValue::Error(
                        ExcelError::new_value()
                            .with_message("Elements are not coercible to numbers"),
                    ),
                };
                out_row.push(out_cell);
            }
            out.push(out_row);
        }
        return Ok(calc_from_literal(
            LiteralValue::Array(out),
            ctx.date_system(),
        ));
    }

    let (a, b) = binary_numeric_args(args)?;
    Ok(calc_from_literal(f(a, b)?, ctx.date_system()))
}

/// Forward-looking: clamp numeric result to Excel-friendly finite values.
/// Converts NaN to `#NUM!` and +/-Inf to large finite sentinels if desired.
pub fn sanitize_numeric_result(n: f64) -> Result<f64, ExcelError> {
    crate::coercion::sanitize_numeric(n)
}

/// Forward-looking: try converting text that looks like a number (Excel often parses text numbers).
pub fn coerce_text_to_number_maybe(value: &LiteralValue) -> Option<f64> {
    match value {
        LiteralValue::Text(_) => crate::coercion::to_number_lenient(value).ok(),
        _ => None,
    }
}

/// Forward-looking: common rounding strategy for functions requiring specific rounding.
pub fn round_to_precision(n: f64, digits: i32) -> f64 {
    if digits <= 0 {
        return n.round();
    }
    let factor = 10f64.powi(digits);
    (n * factor).round() / factor
}

pub fn collapse_if_scalar(
    rows: Vec<Vec<LiteralValue>>,
    date_system: crate::engine::DateSystem,
) -> crate::traits::CalcValue<'static> {
    if rows.len() == 1 && rows[0].len() == 1 {
        crate::traits::CalcValue::Scalar(rows[0][0].clone())
    } else {
        // An array too wide to store is the function's error value, not a
        // 1x1 range a shape function (ROWS, COLUMNS) could measure.
        match crate::engine::range_view::RangeView::try_from_owned_rows(rows, date_system, None) {
            Ok(view) => crate::traits::CalcValue::Range(view),
            Err(error) => crate::traits::CalcValue::Scalar(LiteralValue::Error(error)),
        }
    }
}

// ─────────────────────────────── Criteria helpers (shared by *IF* aggregators) ───────────────────────────────

/// Match a value against a parsed `CriteriaPredicate` (see `crate::args::CriteriaPredicate`).
/// Implements Excel's criteria semantics: equality is case-insensitive for text
/// (as the criteria mask compares it, see `text_equality_key`) and lenient for
/// numeric text (`5` matches the text `"5"`), but a number never matches
/// a blank cell or a boolean; numeric comparisons only match numbers; wildcard and
/// text comparisons only match text.
///
/// Date text in a cell and date values in a criterion are read in the Excel
/// 1900 system; the engine calls [`criteria_match_for`] with the workbook's.
pub fn criteria_match(pred: &crate::args::CriteriaPredicate, v: &LiteralValue) -> bool {
    criteria_match_for(pred, v, DateSystem::Excel1900)
}

/// [`criteria_match`] in a workbook's date system: a text cell holding a date
/// (`'10/26/1999`) is that date's serial in `system`, as the predicate's own
/// date operands are when parsed with `parse_criteria_for`.
pub(crate) fn criteria_match_for(
    pred: &crate::args::CriteriaPredicate,
    v: &LiteralValue,
    system: DateSystem,
) -> bool {
    use crate::args::CriteriaPredicate as P;
    // A date value is its serial in `system`, as the criterion's dates are
    // and as a sheet stores date cells.
    let serial;
    let v = match date_value_serial(v, system) {
        Some(n) => {
            serial = LiteralValue::Number(n);
            &serial
        }
        None => v,
    };
    match pred {
        P::Eq(t) => values_equal_invariant(t, v) || number_equals_date_text(t, v, system),
        // Not the complement of `Eq`: Excel's `<>10/26/1999` still counts the
        // text cell `10/26/1999`, because only `=n` reads date text (#576).
        P::Ne(t) => !values_equal_invariant(t, v),
        P::Gt(n) => {
            criteria_number(v).is_some_and(|x| crate::numeric_cmp::cmp_f64_excel_15(x, *n).is_gt())
        }
        P::Ge(n) => {
            criteria_number(v).is_some_and(|x| crate::numeric_cmp::cmp_f64_excel_15(x, *n).is_ge())
        }
        P::Lt(n) => {
            criteria_number(v).is_some_and(|x| crate::numeric_cmp::cmp_f64_excel_15(x, *n).is_lt())
        }
        P::Le(n) => {
            criteria_number(v).is_some_and(|x| crate::numeric_cmp::cmp_f64_excel_15(x, *n).is_le())
        }
        P::TextLike {
            pattern,
            case_insensitive,
        } => text_like_match(pattern, *case_insensitive, v),
        P::NotTextLike {
            pattern,
            case_insensitive,
        } => !text_like_match(pattern, *case_insensitive, v),
        P::TextGt(t) => text_compare(v, t).is_some_and(|o| o.is_gt()),
        P::TextGe(t) => text_compare(v, t).is_some_and(|o| o.is_ge()),
        P::TextLt(t) => text_compare(v, t).is_some_and(|o| o.is_lt()),
        P::TextLe(t) => text_compare(v, t).is_some_and(|o| o.is_le()),
        P::IsBlank => matches!(v, LiteralValue::Empty),
        P::NotBlank => !matches!(v, LiteralValue::Empty),
        P::IsNumber => value_to_number(v).is_ok(),
        P::IsText => matches!(v, LiteralValue::Text(_)),
        P::IsLogical => matches!(v, LiteralValue::Boolean(_)),
    }
}

fn value_to_number(v: &LiteralValue) -> Result<f64, ExcelError> {
    crate::coercion::to_number_lenient(v)
}

/// The number an `=n` criterion sees in a text cell: numeric text (`"5"`),
/// else date or time text (`"10/26/1999"`, `"1999-10-27"`) as its serial in
/// `system` (`criteria_date_text_serial`). `<>n` reads numeric text only
/// (`criteria_numeric_text`), as in Excel. The text stays text everywhere
/// else (`ISTEXT`, `>`/`<` comparisons skip it).
pub(crate) fn criteria_text_number(text: &str, system: DateSystem) -> Option<f64> {
    criteria_numeric_text(text).or_else(|| crate::coercion::date_text_serial(system, text))
}

/// The serial in `system` of a text cell that holds a date or time (and is
/// not numeric text), as an `=n` or a bare numeric criterion (`"36459"`)
/// compares it: the date-function reading (`coercion::date_text_serial`), so
/// `'10/26/1999` matches 36459 in a 1900 workbook and 34997 in a 1904 one.
pub(crate) fn criteria_date_text_serial(text: &str, system: DateSystem) -> Option<f64> {
    if criteria_numeric_text(text).is_some() {
        return None;
    }
    crate::coercion::date_text_serial(system, text)
}

/// The number numeric text in a cell (`"5"`) reads as, for `=n` and `<>n`
/// alike: the invariant-locale parse that `to_number_lenient` uses.
pub(crate) fn criteria_numeric_text(text: &str) -> Option<f64> {
    crate::locale::Locale::invariant().parse_number_invariant(text)
}

/// The number a bare numeric text criterion (`"36459"`, `Eq(Text)`) stands
/// for. This is the criterion operand, not a cell, so it keeps the stricter
/// `str::parse` that `is_numeric_text_equality` in the criteria mask has
/// always used to decide that such a criterion is numeric.
pub(crate) fn criteria_numeric_text_target(text: &str) -> Option<f64> {
    text.trim().parse::<f64>().ok().filter(|n| n.is_finite())
}

/// Whether an equality criterion matches a text cell holding a date: `=n`,
/// a number criterion, or a bare numeric text criterion (`"36459"`) matches
/// the date text whose serial is `n`, as in Excel.
fn number_equals_date_text(target: &LiteralValue, v: &LiteralValue, system: DateSystem) -> bool {
    let LiteralValue::Text(cell) = v else {
        return false;
    };
    let n = match target {
        LiteralValue::Text(t) => criteria_numeric_text_target(t),
        other => criteria_number(other),
    };
    let Some(n) = n else {
        return false;
    };
    criteria_date_text_serial(cell, system)
        .is_some_and(|y| crate::numeric_cmp::cmp_f64_excel_15(n, y).is_eq())
}

/// The serial in `system` of a date or date-time value; `None` for anything
/// else (times and durations do not depend on the date system).
fn date_value_serial(v: &LiteralValue, system: DateSystem) -> Option<f64> {
    match v {
        LiteralValue::Date(_) | LiteralValue::DateTime(_) => v.as_serial_number_for(system),
        _ => None,
    }
}

/// The number a numeric comparison (`>5`) sees: numbers and dates only.
/// Blank cells, text (even numeric text), booleans and errors never match.
fn criteria_number(v: &LiteralValue) -> Option<f64> {
    match v {
        LiteralValue::Boolean(_) => None,
        other => other.as_serial_number(),
    }
}

/// Case-insensitive ordering of a text cell against a text operand; `None`
/// for any other cell.
fn text_compare(v: &LiteralValue, operand: &str) -> Option<std::cmp::Ordering> {
    match v {
        LiteralValue::Text(t) => Some(crate::text_collation::compare(t, operand)),
        _ => None,
    }
}

fn values_equal_invariant(a: &LiteralValue, b: &LiteralValue) -> bool {
    match (a, b) {
        (LiteralValue::Number(x), LiteralValue::Number(y)) => {
            crate::numeric_cmp::cmp_f64_excel_15(*x, *y).is_eq()
        }
        (LiteralValue::Int(x), LiteralValue::Int(y)) => {
            crate::numeric_cmp::cmp_f64_excel_15(*x as f64, *y as f64).is_eq()
        }
        (LiteralValue::Boolean(x), LiteralValue::Boolean(y)) => x == y,
        (LiteralValue::Text(x), LiteralValue::Text(y)) => text_equal(x, y),
        // Treat blank and empty text as equal (Excel semantics)
        (LiteralValue::Text(x), LiteralValue::Empty) if x.is_empty() => true,
        (LiteralValue::Empty, LiteralValue::Text(y)) if y.is_empty() => true,
        (LiteralValue::Empty, LiteralValue::Empty) => true,
        // An error criterion matches cells holding the same error.
        (LiteralValue::Error(x), LiteralValue::Error(y)) => x.kind == y.kind,
        // Date/time/duration equality: compare by serial value.
        // This matches criteria semantics (COUNTIF(S), SUMIF(S), database criteria, etc.) where
        // date-like values participate in numeric comparisons.
        (x, y) if criteria_number(x).is_some() && criteria_number(y).is_some() => {
            criteria_number(x)
                .zip(criteria_number(y))
                .is_some_and(|(sx, sy)| crate::numeric_cmp::cmp_f64_excel_15(sx, sy).is_eq())
        }
        // A number equals numeric text (Excel's criteria coerce text), but never a
        // blank cell, a boolean or an error.
        (LiteralValue::Number(_) | LiteralValue::Int(_), LiteralValue::Text(_)) => {
            criteria_number(a)
                .zip(value_to_number(b).ok())
                .is_some_and(|(x, y)| crate::numeric_cmp::cmp_f64_excel_15(x, y).is_eq())
        }
        (LiteralValue::Text(_), LiteralValue::Number(_) | LiteralValue::Int(_)) => {
            values_equal_invariant(b, a)
        }
        _ => false,
    }
}

/// How many cells of one range each equality criterion matches, from one pass
/// over the range, so that an array of criteria does not walk it per element.
/// `count` gives what the `COUNTIF` walk gives: a number criterion meets numbers
/// (exactly, as the walk's numeric lane does), dates, numeric text and date
/// text; a text criterion meets text, plain numbers, (when empty) blanks, and
/// (when numeric, `"36459"`) date text. The tolerance of
/// `values_equal_invariant` applies wherever the walk uses `criteria_match`.
/// Text is keyed by `text_equality_key`, the walk's text equality.
pub(crate) struct EqualityCounts {
    /// Number cells. These four lanes are sorted by `sorted`.
    numbers: Vec<f64>,
    /// Date, time and duration cells, as serials.
    serials: Vec<f64>,
    /// Text cells that read as numbers.
    numeric_text: Vec<f64>,
    /// Text cells that hold a date or time, as serials
    /// (`criteria_date_text_serial`), in `date_system`.
    date_text: Vec<f64>,
    /// The workbook's date system, in which date text is read.
    date_system: DateSystem,
    /// Text cells, by `text_equality_key`.
    text: rustc_hash::FxHashMap<String, u64>,
    trues: u64,
    falses: u64,
    blanks: u64,
}

impl EqualityCounts {
    /// Counts for a range in a workbook whose date system is `date_system`.
    pub(crate) fn new(date_system: DateSystem) -> Self {
        Self {
            numbers: Vec::new(),
            serials: Vec::new(),
            numeric_text: Vec::new(),
            date_text: Vec::new(),
            text: rustc_hash::FxHashMap::default(),
            trues: 0,
            falses: 0,
            blanks: 0,
            date_system,
        }
    }

    /// Whether `count` can answer this predicate; any other takes the walk.
    pub(crate) fn answers(pred: &crate::args::CriteriaPredicate) -> bool {
        matches!(
            pred,
            crate::args::CriteriaPredicate::Eq(
                LiteralValue::Number(_) | LiteralValue::Boolean(_) | LiteralValue::Text(_)
            )
        )
    }

    pub(crate) fn add(&mut self, cell: &LiteralValue) {
        match cell {
            LiteralValue::Number(n) => {
                self.numbers.push(crate::numeric_cmp::canonicalize_zero(*n));
            }
            LiteralValue::Int(i) => self.numbers.push(*i as f64),
            LiteralValue::Boolean(true) => self.trues += 1,
            LiteralValue::Boolean(false) => self.falses += 1,
            LiteralValue::Empty => self.blanks += 1,
            LiteralValue::Text(t) => {
                *self.text.entry(text_equality_key(t)).or_default() += 1;
                if let Some(n) = criteria_numeric_text(t) {
                    self.numeric_text
                        .push(crate::numeric_cmp::canonicalize_zero(n));
                } else if let Some(serial) = criteria_date_text_serial(t, self.date_system) {
                    self.date_text
                        .push(crate::numeric_cmp::canonicalize_zero(serial));
                }
            }
            other => {
                if let Some(serial) =
                    date_value_serial(other, self.date_system).or_else(|| criteria_number(other))
                {
                    self.serials
                        .push(crate::numeric_cmp::canonicalize_zero(serial));
                }
            }
        }
    }

    /// Count cells that are not stored, all of them blank.
    pub(crate) fn add_blanks(&mut self, cells: u64) {
        self.blanks += cells;
    }

    /// Ready for `count`.
    pub(crate) fn sorted(mut self) -> Self {
        self.numbers.sort_unstable_by(f64::total_cmp);
        self.serials.sort_unstable_by(f64::total_cmp);
        self.numeric_text.sort_unstable_by(f64::total_cmp);
        self.date_text.sort_unstable_by(f64::total_cmp);
        self
    }

    /// The cells equal to `pred`; `None` when `answers` is false.
    pub(crate) fn count(&self, pred: &crate::args::CriteriaPredicate) -> Option<u64> {
        // Excel 15-significant-digit equality on a sorted, zero-canonicalized lane.
        fn equal_15(sorted: &[f64], n: f64) -> u64 {
            let start =
                sorted.partition_point(|&x| crate::numeric_cmp::cmp_f64_excel_15(x, n).is_lt());
            let end =
                sorted.partition_point(|&x| crate::numeric_cmp::cmp_f64_excel_15(x, n).is_le());
            (end - start) as u64
        }
        let crate::args::CriteriaPredicate::Eq(target) = pred else {
            return None;
        };
        match target {
            LiteralValue::Number(n) => Some(
                equal_15(&self.numbers, *n)
                    + equal_15(&self.serials, *n)
                    + equal_15(&self.numeric_text, *n)
                    + equal_15(&self.date_text, *n),
            ),
            LiteralValue::Boolean(true) => Some(self.trues),
            LiteralValue::Boolean(false) => Some(self.falses),
            LiteralValue::Text(t) => {
                let same_text = self.text.get(&text_equality_key(t)).copied().unwrap_or(0);
                let blanks = if t.is_empty() { self.blanks } else { 0 };
                let numbers = value_to_number(target).map_or(0, |n| equal_15(&self.numbers, n));
                let dates =
                    criteria_numeric_text_target(t).map_or(0, |n| equal_15(&self.date_text, n));
                Some(same_text + blanks + numbers + dates)
            }
            _ => None,
        }
    }
}

/// Text equality criteria fold sharp S to SS as well as ignoring case.
pub(crate) fn text_equality_key(text: &str) -> String {
    let folded = simple_case_key(text);
    if folded.contains(['ß', 'ẞ']) {
        folded.replace(['ß', 'ẞ'], "SS")
    } else {
        folded
    }
}

fn simple_case_key(text: &str) -> String {
    if text.is_ascii() {
        return text.to_ascii_uppercase();
    }
    text.to_lowercase().chars().map(fold_char).collect()
}

/// A lowered character's key: the least member of its simple folding class.
fn fold_char(ch: char) -> char {
    use regex_syntax::hir::{ClassUnicode, ClassUnicodeRange};
    if ch.is_ascii() {
        return ch.to_ascii_uppercase();
    }
    let mut class = ClassUnicode::new([ClassUnicodeRange::new(ch, ch)]);
    // The regex folds a literal with this same call.
    match class.try_case_fold_simple() {
        Ok(()) => class.ranges().first().map_or(ch, |range| range.start()),
        Err(_) => ch,
    }
}

fn text_equal(a: &str, b: &str) -> bool {
    if a.is_ascii() && b.is_ascii() {
        return a.eq_ignore_ascii_case(b);
    }
    text_equality_key(a) == text_equality_key(b)
}

/// Wildcard criteria match text cells only: Excel never matches a number,
/// boolean, error or blank cell against `*`, `?` or `~` patterns.
/// Case is ignored as the mask's `ilike` ignores it (see `text_equal`), and
/// `?` is one character, as the mask's `_` is.
fn text_like_match(pattern: &str, case_insensitive: bool, v: &LiteralValue) -> bool {
    let s = match v {
        LiteralValue::Text(t) => t.as_str(),
        _ => return false,
    };
    let (pat, text) = if !case_insensitive {
        (pattern.to_string(), s.to_string())
    } else if pattern.is_ascii() && s.is_ascii() {
        (pattern.to_ascii_lowercase(), s.to_ascii_lowercase())
    } else {
        // Keys map character to character, and `*`, `?` and `~` to themselves.
        (simple_case_key(pattern), simple_case_key(s))
    };

    // Fast-path for anchored patterns without '?' or escape sequences
    if !pat.contains('?') && !pat.contains('~') {
        // Pattern like "text*" - starts with
        if pat.ends_with('*') && !pat[..pat.len() - 1].contains('*') {
            return text.starts_with(&pat[..pat.len() - 1]);
        }
        // Pattern like "*text" - ends with
        if pat.starts_with('*') && !pat[1..].contains('*') {
            return text.ends_with(&pat[1..]);
        }
        // Pattern like "*text*" - contains
        if pat.starts_with('*') && pat.ends_with('*') && !pat[1..pat.len() - 1].contains('*') {
            return text.contains(&pat[1..pat.len() - 1]);
        }
        // Pattern with no wildcards - exact match
        if !pat.contains('*') {
            return text == pat;
        }
    }

    // Fall back to general wildcard matching for complex patterns. ASCII bytes
    // are characters; anything else is matched by character.
    if pat.is_ascii() && text.is_ascii() {
        wildcard_match_units(pat.as_bytes(), text.as_bytes(), false)
    } else {
        let pat: Vec<char> = pat.chars().collect();
        let text: Vec<char> = text.chars().collect();
        wildcard_match_units(&pat, &text, false)
    }
}

/// Match spreadsheet wildcards without recursive branching or token allocation.
/// `~` escapes only `*`, `?`, and `~`; other/trailing tildes remain literal.
/// Criteria match bytes of ASCII text and characters otherwise; SEARCH supplies
/// characters and accepts a prefix.
/// Only the latest star needs a retry position: it can absorb any intervening text.
/// Space is O(1), with at most O(pattern length * text length) matching work.
pub(crate) fn wildcard_match_units<T: Copy + Eq + From<u8>>(
    pattern: &[T],
    text: &[T],
    prefix: bool,
) -> bool {
    let star = T::from(b'*');
    let question = T::from(b'?');
    let tilde = T::from(b'~');
    let (mut p, mut t) = (0, 0);
    let mut retry = None;
    loop {
        if p == pattern.len() && (prefix || t == text.len()) {
            return true;
        }
        if let Some(&unit) = pattern.get(p) {
            let escaped = unit == tilde
                && pattern
                    .get(p + 1)
                    .is_some_and(|&next| next == star || next == question || next == tilde);
            if !escaped && unit == star {
                p += 1;
                retry = Some((p, t));
                continue;
            }
            let literal = if escaped { pattern[p + 1] } else { unit };
            if t < text.len() && ((!escaped && unit == question) || literal == text[t]) {
                p += if escaped { 2 } else { 1 };
                t += 1;
                continue;
            }
        }
        match retry {
            Some((after_star, consumed)) if consumed < text.len() => {
                t = consumed + 1;
                p = after_star;
                retry = Some((after_star, t));
            }
            _ => return false,
        }
    }
}

// ─────────────────────────────── ArgSchema presets ───────────────────────────────

/// Single scalar argument of any type.
/// Used by many unary or variadic-any functions (e.g., `LEN`, `TYPE`, simple wrappers).
pub static ARG_ANY_ONE: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| vec![ArgSchema::any()]);

/// Two scalar arguments of any type.
/// Used by generic binary functions (e.g., comparisons, concatenation variants).
pub static ARG_ANY_TWO: LazyLock<Vec<ArgSchema>> =
    LazyLock::new(|| vec![ArgSchema::any(), ArgSchema::any()]);

/// Single numeric scalar argument, with lenient text-to-number coercion.
/// Ideal for elementwise numeric functions (e.g., `SIN`, `COS`, `ABS`).
pub static ARG_NUM_LENIENT_ONE: LazyLock<Vec<ArgSchema>> =
    LazyLock::new(|| vec![{ ArgSchema::number_lenient_scalar() }]);

/// Two numeric scalar arguments, with lenient text-to-number coercion.
/// Suited for binary numeric operations (e.g., `ATAN2`, `POWER`, `LOG(base)`).
pub static ARG_NUM_LENIENT_TWO: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
    vec![{ ArgSchema::number_lenient_scalar() }, {
        ArgSchema::number_lenient_scalar()
    }]
});

/// Single range argument, numeric semantics with lenient text-to-number coercion.
/// Best for reductions over ranges (e.g., `SUM`, `AVERAGE`, `COUNT`-like families).
pub static ARG_RANGE_NUM_LENIENT_ONE: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
    vec![{
        let mut s = ArgSchema::number_lenient_scalar();
        s.shape = ShapeKind::Range;
        s.coercion = CoercionPolicy::NumberLenientText;
        s
    }]
});
