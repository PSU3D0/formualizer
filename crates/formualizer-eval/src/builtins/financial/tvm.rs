//! Time Value of Money functions: PMT, PV, FV, NPV, NPER, RATE, IPMT, PPMT, XNPV, XIRR, DOLLARDE, DOLLARFR

#[cfg(test)]
#[path = "tvm_tests.rs"]
mod tests;

use crate::args::ArgSchema;
use crate::coercion::to_serial_strict;
use crate::engine::cancel::{CancelToken, checkpoint};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{DateSystem, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_macros::func_caps;

/// Numeric coercion for financial arguments.
///
/// Excel has no separate date type on the sheet: a date cell holds a number
/// and is only *formatted* as a date, so every date/time literal reaching a
/// financial builtin must coerce to its serial in the workbook's date system.
/// This delegates to the crate-central [`crate::coercion::to_serial_strict`]
/// rather than re-implementing the value -> number policy locally; the old
/// private `coerce_literal_num`/`coerce_literal_date_serial` pair silently
/// dropped `Date`/`DateTime`/`Time`/`Duration` cells (see #328).
fn coerce_num(arg: &ArgumentHandle) -> Result<f64, ExcelError> {
    let v = arg.value()?.into_literal();
    to_serial_strict(&v, arg.date_system())
}

/// Excel truncates date serials to whole days inside XNPV/XIRR: a cell holding
/// `2024-01-01 12:00` (serial 45292.5) discounts as day 45292. Documented in
/// Microsoft's XNPV/XIRR remarks ("numbers in dates are truncated to
/// integers") and reproduced by LibreOffice 24.2.7.
fn truncate_date_serials(dates: &mut [f64]) {
    for d in dates.iter_mut() {
        *d = d.trunc();
    }
}

/// Calculates the constant payment amount for a fixed-rate annuity or loan.
///
/// Use this to solve for periodic payment size when rate, term, and present/future value
/// targets are known.
///
/// # Remarks
/// - `rate` is the interest rate per payment period (for example, annual rate / 12 for monthly payments).
/// - Cash-flow sign convention: cash paid out is negative and cash received is positive.
/// - `type = 0` means end-of-period payments; `type != 0` means beginning-of-period payments.
/// - Returns `#NUM!` when `nper` is zero.
/// - Matches Excel on 386 of 392 measured cases, including rates near -100%, negative periods and growth factors that overflow. In the other six, Excel returns 0 when `fv` is about 1e11 times the size of `pv` or more, where its own result is quantized and unstable; this function returns the computed payment there.
/// - Propagates argument conversion and underlying value errors.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Calculate the monthly payment on a 300,000 30-year mortgage at 6% annual interest."
/// formula: =PMT(0.06/12, 360, 300000)
/// result: -1798.6515754582708
/// ```
/// ```yaml,sandbox
/// title: "Find the deposit due at the start of each quarter to offset a 10,000 opening outlay."
/// formula: =PMT(0.05/4, 20, -10000, 0, 1)
/// result: 561.1890334005388
/// ```
/// ```yaml,docs
/// related:
///   - PV
///   - FV
///   - NPER
///   - RATE
/// faq:
///   - q: "Why is `PMT` usually negative for a loan?"
///     a: "TVM sign convention treats cash you pay as negative; with positive `pv`, payment outputs are typically negative."
/// ```
#[derive(Debug)]
pub struct PmtFn;
/// [formualizer-docgen:schema:start]
/// Name: PMT
/// Type: PmtFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: PMT(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for PmtFn {
    func_caps!(PURE, ELEMENTWISE);
    fn family_kernel(&self) -> Option<crate::function::FamilyKernel> {
        Some(crate::function::FamilyKernel::Pmt)
    }
    fn name(&self) -> &'static str {
        "PMT"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // rate
                ArgSchema::number_lenient_scalar(), // nper
                ArgSchema::number_lenient_scalar(), // pv
                ArgSchema::number_lenient_scalar(), // fv (optional)
                ArgSchema::number_lenient_scalar(), // type (optional)
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let rate = coerce_num(&args[0])?;
        let nper = coerce_num(&args[1])?;
        let pv = coerce_num(&args[2])?;
        let fv = if args.len() > 3 {
            coerce_num(&args[3])?
        } else {
            0.0
        };
        let pmt_type = if args.len() > 4 {
            coerce_num(&args[4])?
        } else {
            0.0
        };

        Ok(CalcValue::Scalar(
            match payment_from_numbers(rate, nper, pv, fv, pmt_type) {
                Ok(pmt) => LiteralValue::Number(pmt),
                Err(error) => LiteralValue::Error(error),
            },
        ))
    }
}

/// The natural log of the largest `f64`: a growth `(1 + rate)^nper` whose log is below
/// its negative is `#NUM!` in Excel (its power underflows), one above it is the limit.
const PAYMENT_LOG_GROWTH_LIMIT: f64 = 709.782712893384;

/// `PMT` of coerced numbers as Excel gives it: `#NUM!` when `nper` is zero, when
/// `rate` is -1 or less, when the growth `(1 + rate)^nper` underflows (its log is below
/// -709.78), or when the payment is not finite; any `type` but 0 is 1; a growth that
/// overflows gives the limit of the payment, `-rate * pv`. Shared by `PmtFn::eval` and
/// the lift kernel.
pub(crate) fn payment_from_numbers(
    rate: f64,
    nper: f64,
    pv: f64,
    fv: f64,
    pmt_type: f64,
) -> Result<f64, ExcelError> {
    if nper == 0.0 || rate <= -1.0 {
        return Err(ExcelError::new_num());
    }
    let pays_at_start = pmt_type != 0.0;
    let payment = if rate == 0.0 {
        -(pv + fv) / nper
    } else {
        let log_growth = nper * rate.ln_1p();
        if log_growth < -PAYMENT_LOG_GROWTH_LIMIT {
            return Err(ExcelError::new_num());
        }
        let payment = tvm_pmt(rate, nper, pv, fv, i32::from(pays_at_start));
        if payment.is_finite() {
            payment
        } else {
            // The growth or its product with `pv` overflows: write the payment in
            // terms of the inverse growth, which is then a small number, not an overflow.
            let inverse_growth = (-log_growth).exp();
            let type_adjustment = if pays_at_start { 1.0 + rate } else { 1.0 };
            -rate * (pv + fv * inverse_growth) / ((1.0 - inverse_growth) * type_adjustment)
        }
    };
    if payment.is_finite() {
        Ok(payment)
    } else {
        Err(ExcelError::new_num())
    }
}

/// Computes periodic payment `PMT` for fixed-rate TVM functions.
fn tvm_pmt(rate: f64, nper: f64, pv: f64, fv: f64, pmt_type: i32) -> f64 {
    if rate == 0.0 {
        return -(pv + fv) / nper;
    }
    let (factor, growth) = payment_growth(rate, nper);
    let type_adj = if pmt_type != 0 { 1.0 + rate } else { 1.0 };
    -(pv * factor + fv) / ((growth / rate) * type_adj)
}

// Compute (1 + rate)^periods and its increment from one separately to
// retain the small difference used by the annuity term.
fn payment_growth(rate: f64, periods: f64) -> (f64, f64) {
    if rate > -1.0 {
        let log_growth = periods * rate.ln_1p();
        let growth = log_growth.exp_m1();
        // `1 + growth` loses the digits of a factor near 0 (a rate near -100% over many periods), where
        // Excel's power keeps them.
        let factor = if growth < -0.5 {
            log_growth.exp()
        } else {
            1.0 + growth
        };
        (factor, growth)
    } else {
        let factor = (1.0 + rate).powf(periods);
        (factor, factor - 1.0)
    }
}

/// Computes periodic interest component `IPMT` given precomputed periodic `pmt`.
fn tvm_ipmt(rate: f64, per: f64, pv: f64, pmt_type: i32, pmt: f64) -> f64 {
    if (pmt_type != 0 && per == 1.0) || rate == 0.0 {
        return 0.0;
    }

    // For annuity-due (`type != 0`), payment occurs at the start of each period, so for
    // `per > 1` interest accrues on the balance after the period-start payment rather than
    // before it. Because `pmt(type=1) = pmt(type=0) / (1 + rate)`, dividing the equivalent
    // `type=0` interest by `(1 + rate)` matches Excel for all `fv` and `per > 1`.
    let type_adj = if pmt_type != 0 { 1.0 + rate } else { 1.0 };
    let (factor, growth) = payment_growth(rate, per - 1.0);
    let fv_at_start_type0 = -pv * factor - (pmt * type_adj) * growth / rate;
    (fv_at_start_type0 * rate) / type_adj
}

struct TvmPeriodArgs {
    rate: f64,
    per: f64,
    nper: f64,
    pv: f64,
    fv: f64,
    pmt_type: i32,
}

fn parse_tvm_period_args<'a, 'b>(
    args: &[ArgumentHandle<'a, 'b>],
) -> Result<TvmPeriodArgs, ExcelError> {
    let rate = coerce_num(&args[0])?;
    let per = coerce_num(&args[1])?;
    let nper = coerce_num(&args[2])?;
    let pv = coerce_num(&args[3])?;
    let fv = if args.len() > 4 {
        coerce_num(&args[4])?
    } else {
        0.0
    };
    let pmt_type = if args.len() > 5 {
        coerce_num(&args[5])? as i32
    } else {
        0
    };
    Ok(TvmPeriodArgs {
        rate,
        per,
        nper,
        pv,
        fv,
        pmt_type,
    })
}

/// Calculates present value from periodic cash flows at a fixed rate.
///
/// Use this to discount a regular payment stream and optional terminal value back to time zero.
///
/// # Remarks
/// - `rate` is the discount rate per period.
/// - Cash-flow sign convention: inflows are positive and outflows are negative.
/// - `type = 0` assumes payments at period end; `type != 0` assumes period start.
/// - When `rate` is zero, present value is computed with simple arithmetic (no discounting).
/// - Returns argument-related errors if coercion fails or an input is an error value.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Recover the mortgage principal from its 360 monthly payments."
/// formula: =PV(0.06/12, 360, -1798.65157545827)
/// result: 299999.9999999998
/// ```
/// ```yaml,sandbox
/// title: "Value ten 500 payments at a zero discount rate."
/// formula: =PV(0, 10, -500)
/// result: 5000
/// ```
/// ```yaml,docs
/// related:
///   - PMT
///   - FV
///   - NPER
///   - RATE
/// faq:
///   - q: "How does `type` change `PV`?"
///     a: "`type=0` discounts end-of-period payments, while non-zero `type` treats payments as beginning-of-period (annuity due)."
/// ```
#[derive(Debug)]
pub struct PvFn;
/// [formualizer-docgen:schema:start]
/// Name: PV
/// Type: PvFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: PV(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for PvFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "PV"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let rate = coerce_num(&args[0])?;
        let nper = coerce_num(&args[1])?;
        let pmt = coerce_num(&args[2])?;
        let fv = if args.len() > 3 {
            coerce_num(&args[3])?
        } else {
            0.0
        };
        let pmt_type = if args.len() > 4 {
            coerce_num(&args[4])? as i32
        } else {
            0
        };

        let pv = if rate.abs() < 1e-10 {
            -fv - pmt * nper
        } else {
            let factor = (1.0 + rate).powf(nper);
            let type_adj = if pmt_type != 0 { 1.0 + rate } else { 1.0 };
            (-fv - pmt * type_adj * (factor - 1.0) / rate) / factor
        };

        Ok(CalcValue::Scalar(LiteralValue::Number(pv)))
    }
}

/// Calculates future value from a fixed periodic rate and payment stream.
///
/// Use this to project an ending balance after compounding a present value and periodic payments.
///
/// # Remarks
/// - `rate` is the interest rate per period.
/// - Cash-flow sign convention: payments you make are negative; receipts are positive.
/// - `type = 0` models end-of-period payments; `type != 0` models beginning-of-period payments.
/// - When `rate` is zero, result is linear (`-pv - pmt * nper`).
/// - Returns argument-related errors if coercion fails or an input is an error value.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Project the balance after ten years of 200 monthly deposits at 4% annual interest."
/// formula: =FV(0.04/12, 120, -200)
/// result: 29449.96094509572
/// ```
/// ```yaml,sandbox
/// title: "Accumulate two years of 150 monthly deposits at zero interest while offsetting an initial 1,000 receipt."
/// formula: =FV(0, 24, -150, 1000)
/// result: 2600
/// ```
/// ```yaml,docs
/// related:
///   - PV
///   - PMT
///   - NPER
///   - RATE
/// faq:
///   - q: "What happens when `rate` is zero in `FV`?"
///     a: "It falls back to linear accumulation: `-pv - pmt * nper` with no compounding."
/// ```
#[derive(Debug)]
pub struct FvFn;
/// [formualizer-docgen:schema:start]
/// Name: FV
/// Type: FvFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: FV(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for FvFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "FV"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let rate = coerce_num(&args[0])?;
        let nper = coerce_num(&args[1])?;
        let pmt = coerce_num(&args[2])?;
        let pv = if args.len() > 3 {
            coerce_num(&args[3])?
        } else {
            0.0
        };
        let pmt_type = if args.len() > 4 {
            coerce_num(&args[4])? as i32
        } else {
            0
        };

        let fv = if rate.abs() < 1e-10 {
            -pv - pmt * nper
        } else {
            let factor = (1.0 + rate).powf(nper);
            let type_adj = if pmt_type != 0 { 1.0 + rate } else { 1.0 };
            -pv * factor - pmt * type_adj * (factor - 1.0) / rate
        };

        Ok(CalcValue::Scalar(LiteralValue::Number(fv)))
    }
}

/// Calculates net present value for equally spaced cash flows.
///
/// The first cash-flow argument is discounted one period from the present, matching spreadsheet
/// `NPV` behavior for periodic series.
///
/// # Remarks
/// - `rate` is the discount rate per period.
/// - Cash-flow sign convention: investments/outflows are negative, returns/inflows are positive.
/// - Text, blank, and logical cells in references are ignored. Direct scalar and computed-array
///   values are consumed left-to-right, and direct non-numeric text returns `#VALUE!`.
/// - Embedded error values inside provided cash-flow values are propagated as errors.
/// - Returns argument coercion errors for invalid `rate` or direct scalar failures.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Discount three successive receipts of 4,000, 5,000 and 6,000 at 8% per period."
/// formula: =NPV(0.08, 4000, 5000, 6000)
/// result: 12753.391251333636
/// ```
/// ```yaml,sandbox
/// title: "Discount an outlay in the first period followed by three receipts, all at 10% per period."
/// formula: =NPV(0.10, -5000, 2000, 2500, 3000)
/// result: 1034.7653848780812
/// ```
/// ```yaml,docs
/// related:
///   - XNPV
///   - IRR
///   - MIRR
/// faq:
///   - q: "Is the first cash flow discounted at period 0 or period 1?"
///     a: "`NPV` discounts the first supplied cash flow one full period, matching spreadsheet `NPV` behavior."
/// ```
#[derive(Debug)]
pub struct NpvFn;
/// [formualizer-docgen:schema:start]
/// Name: NPV
/// Type: NpvFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: NPV(arg1: number@scalar, arg2...: any@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=Some(1),default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for NpvFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "NPV"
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
            let mut schema = vec![ArgSchema::number_lenient_scalar(), ArgSchema::any()];
            schema[1].repeating = Some(1);
            schema
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        if args.len() > 255 {
            return Err(ExcelError::new_value()
                .with_message("NPV accepts at most 255 total arguments (rate plus 254 values)"));
        }

        let date_system = ctx.date_system();
        let rate = coerce_num(&args[0])?;
        let mut npv = 0.0;
        let mut period = 1;
        let mut poll = crate::builtins::utils::WorkPoll::new(ctx.cancellation_token());

        for arg in &args[1..] {
            if arg.is_omitted() {
                period += 1;
                continue;
            }

            // CalcValue::Range describes shape, not provenance: both a cell range and a computed
            // array (for example TRANSPOSE(...)) use it, while a one-cell reference is Scalar.
            // ArgumentHandle's reference path retains that distinction, including functions that
            // genuinely return references, without guessing from the argument's syntax.
            let reference_argument = arg.has_reference_semantics();
            match arg.value()? {
                CalcValue::Range(range) => {
                    // NPV skips a blank cell in a reference without advancing
                    // the period, and a reference's cells outside its used
                    // region (a top-left block) are blank, so only that block,
                    // read in the same row-major order, can change the result.
                    // A computed array reads a blank as #VALUE!, so it is
                    // walked in full, as is a view with a non-blank tail.
                    let (rows, cols) = if reference_argument && range.tail().is_none() {
                        range.active_dims()
                    } else {
                        range.dims()
                    };
                    for row in 0..rows {
                        for col in 0..cols {
                            poll.tick()?;
                            accumulate_npv_cash_flow(
                                range.get_cell(row, col),
                                reference_argument,
                                rate,
                                &mut npv,
                                &mut period,
                                date_system,
                            )?;
                        }
                    }
                }
                CalcValue::Scalar(LiteralValue::Array(arr)) => {
                    for row in arr {
                        for cell in row {
                            poll.tick()?;
                            accumulate_npv_cash_flow(
                                cell,
                                reference_argument,
                                rate,
                                &mut npv,
                                &mut period,
                                date_system,
                            )?;
                        }
                    }
                }
                CalcValue::Scalar(value) | CalcValue::AnnotatedScalar(value, _) => {
                    accumulate_npv_cash_flow(
                        value,
                        reference_argument,
                        rate,
                        &mut npv,
                        &mut period,
                        date_system,
                    )?
                }
                CalcValue::Callable(_) => {
                    return Ok(CalcValue::Scalar(LiteralValue::Error(
                        ExcelError::new(ExcelErrorKind::Calc)
                            .with_message("LAMBDA value must be invoked"),
                    )));
                }
            }
        }

        if npv.is_finite() {
            Ok(CalcValue::Scalar(LiteralValue::Number(npv)))
        } else {
            Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ))
        }
    }
}

fn accumulate_npv_cash_flow(
    value: LiteralValue,
    reference_argument: bool,
    rate: f64,
    npv: &mut f64,
    period: &mut i32,
    date_system: DateSystem,
) -> Result<(), ExcelError> {
    let numeric = match value {
        LiteralValue::Number(n) => Some(n),
        LiteralValue::Int(i) => Some(i as f64),
        // Excel's NPV documentation says logical values in references are ignored. LibreOffice
        // 24.2.7 counts them as 1, so this intentionally follows the Excel-targeted rule.
        LiteralValue::Boolean(_) if reference_argument => None,
        LiteralValue::Boolean(b) => Some(if b { 1.0 } else { 0.0 }),
        LiteralValue::Text(_) | LiteralValue::Empty if reference_argument => None,
        LiteralValue::Error(error) => return Err(error),
        // A date cell is a number on the sheet; take its serial rather than #VALUE!.
        ref other
            if matches!(
                other,
                LiteralValue::Date(_)
                    | LiteralValue::DateTime(_)
                    | LiteralValue::Time(_)
                    | LiteralValue::Duration(_)
            ) =>
        {
            Some(to_serial_strict(other, date_system)?)
        }
        _ => return Err(ExcelError::new_value()),
    };

    if let Some(value) = numeric {
        *npv += value / (1.0 + rate).powi(*period);
        *period += 1;
    }
    Ok(())
}

/// Calculates the number of periods needed to satisfy a cash-flow target.
///
/// Use this to solve term length when periodic rate, payment, and value constraints are known.
///
/// # Remarks
/// - `rate` is the interest rate per period.
/// - Cash-flow sign convention: at least one of `pmt`, `pv`, or `fv` should usually have opposite sign.
/// - `type = 0` means payments at period end; `type != 0` means period start.
/// - Returns `#NUM!` when inputs imply no finite solution (for example, invalid logarithm domain).
/// - Returns `#NUM!` when both `rate = 0` and `pmt = 0`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Recover the 360 monthly payments of a 300,000 mortgage."
/// formula: =NPER(0.06/12, -1798.65157545827, 300000)
/// result: 360.00000000000045
/// ```
/// ```yaml,sandbox
/// title: "Find how many 250 payments retire a 5,000 balance at zero interest."
/// formula: =NPER(0, -250, 5000)
/// result: 20
/// ```
/// ```yaml,docs
/// related:
///   - PMT
///   - PV
///   - RATE
/// faq:
///   - q: "Why does `NPER` return `#NUM!` for some sign combinations?"
///     a: "If the logarithm domain is non-positive (or `rate=0` with `pmt=0`), there is no finite solution and `#NUM!` is returned."
/// ```
#[derive(Debug)]
pub struct NperFn;
/// [formualizer-docgen:schema:start]
/// Name: NPER
/// Type: NperFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: NPER(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for NperFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "NPER"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let rate = coerce_num(&args[0])?;
        let pmt = coerce_num(&args[1])?;
        let pv = coerce_num(&args[2])?;
        let fv = if args.len() > 3 {
            coerce_num(&args[3])?
        } else {
            0.0
        };
        let pmt_type = if args.len() > 4 {
            coerce_num(&args[4])? as i32
        } else {
            0
        };

        let nper = if rate.abs() < 1e-10 {
            if pmt.abs() < 1e-10 {
                return Ok(CalcValue::Scalar(
                    LiteralValue::Error(ExcelError::new_num()),
                ));
            }
            -(pv + fv) / pmt
        } else {
            let type_adj = if pmt_type != 0 { 1.0 + rate } else { 1.0 };
            let pmt_adj = pmt * type_adj;
            let numerator = pmt_adj - fv * rate;
            let denominator = pv * rate + pmt_adj;
            if numerator / denominator <= 0.0 {
                return Ok(CalcValue::Scalar(
                    LiteralValue::Error(ExcelError::new_num()),
                ));
            }
            (numerator / denominator).ln() / (1.0 + rate).ln()
        };

        Ok(CalcValue::Scalar(LiteralValue::Number(nper)))
    }
}

/// Solves for the periodic interest rate implied by annuity cash flows.
///
/// This function uses Newton-Raphson iteration and returns the per-period rate that satisfies
/// the TVM equation.
///
/// # Remarks
/// - Output is a rate per period; convert to annual terms externally if needed.
/// - Cash-flow sign convention matters for convergence: use opposite signs for borrow/repay sides.
/// - `guess` defaults to `0.1` and influences convergence speed and branch selection.
/// - `type = 0` means end-of-period payments; `type != 0` means beginning-of-period payments.
/// - Returns `#NUM!` on non-convergence, near-zero derivative, or unsatisfied numeric conditions.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Infer the monthly mortgage rate from a 300,000 principal and a rounded payment of 1,800."
/// formula: =RATE(360, -1800, 300000)
/// result: 0.00500582500676236
/// ```
/// ```yaml,sandbox
/// title: "Infer the periodic rate of a 1,000 loan paid back in twelve payments of 89."
/// formula: =RATE(12, -89, 1000)
/// result: 0.0102692347720166
/// ```
/// ```yaml,docs
/// related:
///   - PMT
///   - NPER
///   - IRR
/// faq:
///   - q: "How important is `guess` for `RATE`?"
///     a: "`RATE` uses Newton-Raphson from `guess` (default `0.1`); a poor starting point can lead to non-convergence and `#NUM!`."
/// ```
#[derive(Debug)]
pub struct RateFn;
/// [formualizer-docgen:schema:start]
/// Name: RATE
/// Type: RateFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: RATE(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5: number@scalar, arg6...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg6{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for RateFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "RATE"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let nper = coerce_num(&args[0])?;
        let pmt = coerce_num(&args[1])?;
        let pv = coerce_num(&args[2])?;
        let fv = if args.len() > 3 {
            coerce_num(&args[3])?
        } else {
            0.0
        };
        let pmt_type = if args.len() > 4 {
            coerce_num(&args[4])? as i32
        } else {
            0
        };
        let guess = if args.len() > 5 {
            coerce_num(&args[5])?
        } else {
            0.1
        };

        if nper <= 0.0 || !valid_return_rate(guess) {
            return Err(ExcelError::new_num());
        }

        let token = ctx.cancellation_token();
        let mut rate = guess;
        const TOLERANCE: f64 = 1e-10;
        for _ in 0..100 {
            checkpoint(token.as_ref(), 1)?;
            let base = 1.0 + rate;
            let type_adj = if pmt_type == 0 { 1.0 } else { base };
            let factor_minus_one = (nper * rate.ln_1p()).exp_m1();
            let factor = factor_minus_one + 1.0;
            let factor_prime = nper * factor / base;
            let (annuity, annuity_prime) = if rate.abs() < 1e-8 {
                // Limit of ((1+r)^n - 1)/r and its derivative at r=0.
                let slope = nper * (nper - 1.0) / 2.0;
                (nper + slope * rate, slope)
            } else {
                let annuity = factor_minus_one / rate;
                (annuity, (factor_prime - annuity) / rate)
            };

            let f = pv * factor + pmt * type_adj * annuity + fv;
            let mut df = pv * factor_prime + pmt * type_adj * annuity_prime;
            if pmt_type != 0 {
                df += pmt * annuity;
            }
            if f == 0.0 {
                return Ok(CalcValue::Scalar(LiteralValue::Number(rate)));
            }
            let next = rate - f / df;
            if !valid_return_rate(next) {
                break;
            }
            if (next - rate).abs() < TOLERANCE {
                return Ok(CalcValue::Scalar(LiteralValue::Number(next)));
            }
            rate = next;
        }

        // If we didn't converge, return error
        Ok(CalcValue::Scalar(
            LiteralValue::Error(ExcelError::new_num()),
        ))
    }
}

/// Returns the interest-only component of a payment for a specific period.
///
/// Use this with `PMT` or `PPMT` to break a fixed payment into interest and principal pieces.
///
/// # Remarks
/// - `rate` is the interest rate per payment period.
/// - `per` is 1-based and must satisfy `1 <= per <= nper`.
/// - Cash-flow sign convention: for a positive loan principal (`pv`), interest components are typically negative.
/// - `type = 1` yields zero interest in period 1 (annuity-due first payment).
/// - Returns `#NUM!` when `per` is outside valid bounds.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Find the interest portion of the first payment on a 30-year mortgage."
/// formula: =IPMT(0.06/12, 1, 360, 300000)
/// result: -1500
/// ```
/// ```yaml,sandbox
/// title: "Find the interest portion of the twelfth payment after eleven principal reductions."
/// formula: =IPMT(0.06/12, 12, 360, 300000)
/// result: -1483.1572957145672
/// ```
/// ```yaml,docs
/// related:
///   - PMT
///   - PPMT
///   - CUMIPMT
/// faq:
///   - q: "Why is `IPMT` period 1 equal to zero for `type=1`?"
///     a: "With beginning-of-period payments, the first payment occurs before interest accrues, so period-1 interest is zero."
/// ```
#[derive(Debug)]
pub struct IpmtFn;
/// [formualizer-docgen:schema:start]
/// Name: IPMT
/// Type: IpmtFn
/// Min args: 4
/// Max args: variadic
/// Variadic: true
/// Signature: IPMT(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5: number@scalar, arg6...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg6{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for IpmtFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "IPMT"
    }
    fn min_args(&self) -> usize {
        4
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let a = parse_tvm_period_args(args)?;

        if a.per < 1.0 || a.per > a.nper {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let pmt = tvm_pmt(a.rate, a.nper, a.pv, a.fv, a.pmt_type);
        let ipmt = tvm_ipmt(a.rate, a.per, a.pv, a.pmt_type, pmt);

        Ok(CalcValue::Scalar(LiteralValue::Number(ipmt)))
    }
}

/// Returns the principal component of a payment for a specific period.
///
/// `PPMT` is computed as `PMT - IPMT` using the same rate, timing, and sign convention.
///
/// # Remarks
/// - `rate` is the interest rate per payment period.
/// - `per` is 1-based and must satisfy `1 <= per <= nper`.
/// - Cash-flow sign convention: with a positive borrowed `pv`, principal components are usually negative.
/// - `type = 1` means beginning-of-period payments.
/// - Returns `#NUM!` when `per` is outside valid bounds.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Find the principal portion of the first mortgage payment."
/// formula: =PPMT(0.06/12, 1, 360, 300000)
/// result: -298.6515754582708
/// ```
/// ```yaml,sandbox
/// title: "Find the principal portion of the twelfth mortgage payment."
/// formula: =PPMT(0.06/12, 12, 360, 300000)
/// result: -315.4942797437036
/// ```
/// ```yaml,docs
/// related:
///   - PMT
///   - IPMT
///   - CUMPRINC
/// faq:
///   - q: "How is `PPMT` computed?"
///     a: "`PPMT` is computed as `PMT - IPMT` for the same `rate`, `per`, `nper`, `pv`, `fv`, and `type`."
/// ```
#[derive(Debug)]
pub struct PpmtFn;
/// [formualizer-docgen:schema:start]
/// Name: PPMT
/// Type: PpmtFn
/// Min args: 4
/// Max args: variadic
/// Variadic: true
/// Signature: PPMT(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5: number@scalar, arg6...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg6{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for PpmtFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "PPMT"
    }
    fn min_args(&self) -> usize {
        4
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let a = parse_tvm_period_args(args)?;

        if a.per < 1.0 || a.per > a.nper {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let pmt = tvm_pmt(a.rate, a.nper, a.pv, a.fv, a.pmt_type);
        let ipmt = tvm_ipmt(a.rate, a.per, a.pv, a.pmt_type, pmt);

        // PPMT = PMT - IPMT
        let ppmt = pmt - ipmt;

        Ok(CalcValue::Scalar(LiteralValue::Number(ppmt)))
    }
}

/// Converts a nominal annual rate into an effective annual rate.
///
/// This is useful when nominal APR is quoted with periodic compounding and you need annualized
/// yield including compounding effects.
///
/// # Remarks
/// - `nominal_rate` is annual; `npery` is compounding periods per year.
/// - `npery` is truncated to an integer before computation.
/// - Sign convention is not cash-flow based; this function transforms rate conventions only.
/// - Returns `#NUM!` when `nominal_rate <= 0` or `npery < 1`.
/// - Result formula: `(1 + nominal_rate / npery)^npery - 1`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Annualize a 12% nominal rate that compounds monthly."
/// formula: =EFFECT(0.12, 12)
/// result: 0.12682503013196977
/// ```
/// ```yaml,sandbox
/// title: "Calculate the effective annual yield from 8% nominal interest compounded quarterly."
/// formula: =EFFECT(0.08, 4)
/// result: 0.08243215999999998
/// ```
/// ```yaml,docs
/// related:
///   - NOMINAL
///   - RATE
/// faq:
///   - q: "Does `EFFECT` accept fractional compounding periods?"
///     a: "`npery` is truncated to an integer first; values less than 1 (or non-positive `nominal_rate`) return `#NUM!`."
/// ```
#[derive(Debug)]
pub struct EffectFn;
/// [formualizer-docgen:schema:start]
/// Name: EFFECT
/// Type: EffectFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: EFFECT(arg1: number@scalar, arg2: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for EffectFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "EFFECT"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let nominal_rate = coerce_num(&args[0])?;
        let npery = coerce_num(&args[1])?.trunc() as i32;

        // Validation
        if nominal_rate <= 0.0 || npery < 1 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // EFFECT = (1 + nominal_rate/npery)^npery - 1
        let effect = (1.0 + nominal_rate / npery as f64).powi(npery) - 1.0;
        Ok(CalcValue::Scalar(LiteralValue::Number(effect)))
    }
}

/// Converts an effective annual rate into a nominal annual rate.
///
/// This is the inverse-style transformation of `EFFECT` for a chosen compounding frequency.
///
/// # Remarks
/// - `effect_rate` is annual effective yield; `npery` is periods per year.
/// - `npery` is truncated to an integer before computation.
/// - Sign convention is not cash-flow based; this function converts annual rate representation.
/// - Returns `#NUM!` when `effect_rate <= 0` or `npery < 1`.
/// - Result formula: `npery * ((1 + effect_rate)^(1/npery) - 1)`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Recover the monthly-compounded nominal rate from an effective annual yield of about 12.68%."
/// formula: =NOMINAL(0.12682503013196977, 12)
/// result: 0.1200000000000001
/// ```
/// ```yaml,sandbox
/// title: "Find the quarterly-compounded nominal rate for an effective annual yield of 8.3%."
/// formula: =NOMINAL(0.083, 4)
/// result: 0.080534983082126
/// ```
/// ```yaml,docs
/// related:
///   - EFFECT
///   - RATE
/// faq:
///   - q: "Is `NOMINAL` an exact inverse of `EFFECT`?"
///     a: "It is the corresponding transformation for the same integer `npery`; both functions require positive rates and `npery >= 1`."
/// ```
#[derive(Debug)]
pub struct NominalFn;
/// [formualizer-docgen:schema:start]
/// Name: NOMINAL
/// Type: NominalFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: NOMINAL(arg1: number@scalar, arg2: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for NominalFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "NOMINAL"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let effect_rate = coerce_num(&args[0])?;
        let npery = coerce_num(&args[1])?.trunc() as i32;

        // Validation
        if effect_rate <= 0.0 || npery < 1 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // NOMINAL = npery * ((1 + effect_rate)^(1/npery) - 1)
        let nominal = npery as f64 * ((1.0 + effect_rate).powf(1.0 / npery as f64) - 1.0);
        Ok(CalcValue::Scalar(LiteralValue::Number(nominal)))
    }
}

const CASH_FLOW_CHECKPOINT_CELLS: usize = 4096;

fn valid_return_rate(rate: f64) -> bool {
    rate.is_finite() && rate > -1.0
}

fn cash_flow_signs(values: &[f64], token: Option<&CancelToken>) -> Result<bool, ExcelError> {
    let mut has_positive = false;
    let mut has_negative = false;
    for chunk in values.chunks(CASH_FLOW_CHECKPOINT_CELLS) {
        checkpoint(token, chunk.len() as u64)?;
        for &value in chunk {
            has_positive |= value > 0.0;
            has_negative |= value < 0.0;
            if has_positive && has_negative {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Reads one array or range entry as a cash flow: `Ok(None)` skips it.
type CashFlowCell = fn(&LiteralValue, DateSystem) -> Result<Option<f64>, ExcelError>;

/// XIRR reads every values and dates entry that coerces to a serial number.
fn dated_cash_flow(
    cell: &LiteralValue,
    date_system: DateSystem,
) -> Result<Option<f64>, ExcelError> {
    // An invalid position must not shift later values onto unrelated dates.
    if let LiteralValue::Error(error) = cell {
        return Err(if crate::traits::is_spreadsheet_error(error) {
            ExcelError::new_value()
        } else {
            error.clone()
        });
    }
    Ok(to_serial_strict(cell, date_system).ok())
}

/// IRR and MIRR count numbers (including dates and times) and ignore blank,
/// text and logical entries, as Excel does; zeros remain cash flows. The
/// first error entry is returned.
fn periodic_cash_flow(
    cell: &LiteralValue,
    date_system: DateSystem,
) -> Result<Option<f64>, ExcelError> {
    match cell {
        LiteralValue::Error(error) => Err(error.clone()),
        LiteralValue::Number(_)
        | LiteralValue::Int(_)
        | LiteralValue::Date(_)
        | LiteralValue::DateTime(_)
        | LiteralValue::Time(_)
        | LiteralValue::Duration(_) => Ok(to_serial_strict(cell, date_system).ok()),
        _ => Ok(None),
    }
}

fn push_cash_flows(
    cells: &[LiteralValue],
    date_system: DateSystem,
    read: CashFlowCell,
    values: &mut Vec<f64>,
) -> Result<(), ExcelError> {
    for cell in cells {
        if let Some(value) = read(cell, date_system)? {
            values.push(value);
        }
    }
    Ok(())
}

fn extend_cash_flows(
    rows: &[Vec<LiteralValue>],
    date_system: DateSystem,
    token: Option<&CancelToken>,
    read: CashFlowCell,
    values: &mut Vec<f64>,
) -> Result<(), ExcelError> {
    for row in rows {
        for chunk in row.chunks(CASH_FLOW_CHECKPOINT_CELLS) {
            checkpoint(token, chunk.len() as u64)?;
            push_cash_flows(chunk, date_system, read, values)?;
        }
    }
    Ok(())
}

fn range_cash_flows(
    range: &crate::engine::range_view::RangeView<'_>,
    date_system: DateSystem,
    token: Option<&CancelToken>,
    read: CashFlowCell,
    values: &mut Vec<f64>,
) -> Result<(), ExcelError> {
    if let Some(error) = range.cell_materialization_error() {
        return Err(error);
    }
    // Every reader takes a number as it is, so a tall column of numbers is read from the numeric
    // lanes of the sheet, without a value for each cell.
    if push_numeric_lanes(range, token, values)? {
        return Ok(());
    }
    // Cell by cell, row by row, with a checkpoint for every `CASH_FLOW_CHECKPOINT_CELLS` cells.
    let (rows, columns) = range.dims();
    let mut unchecked_cells = 0_usize;
    for row in 0..rows {
        for column in 0..columns {
            if let Some(value) = read(&range.get_cell(row, column), date_system)? {
                values.push(value);
            }
            unchecked_cells += 1;
            if unchecked_cells == CASH_FLOW_CHECKPOINT_CELLS {
                checkpoint(token, unchecked_cells as u64)?;
                unchecked_cells = 0;
            }
        }
    }
    checkpoint(token, unchecked_cells as u64)
}

/// A column shorter than this is read cell by cell: setting up the lanes costs more than it saves.
const NUMERIC_LANE_MIN_CELLS: usize = 128;

/// Appends the cells of a tall column `range` to `values` when every one of them is a number. When one is
/// not (a blank, text, a logical value or an error), or the range is not a tall column, nothing is appended
/// and the answer is `false`.
fn push_numeric_lanes(
    range: &crate::engine::range_view::RangeView<'_>,
    token: Option<&CancelToken>,
    values: &mut Vec<f64>,
) -> Result<bool, ExcelError> {
    use arrow_array::Array;

    let (rows, columns) = range.dims();
    if columns != 1 || rows < NUMERIC_LANE_MIN_CELLS {
        return Ok(false);
    }
    let start = values.len();
    for segment in range.numbers_slices() {
        let (_, _, lanes) = segment?;
        let [lane] = lanes.as_slice() else {
            values.truncate(start);
            return Ok(false);
        };
        if lane.null_count() > 0 {
            values.truncate(start);
            return Ok(false);
        }
        checkpoint(token, lane.len() as u64)?;
        values.extend_from_slice(lane.values());
    }
    Ok(true)
}

/// Solve the periodic NPV equation from the user's guess. Excel returns
/// #NUM! when its iteration diverges even if another starting rate converges.
fn irr_solve(
    cashflows: &[f64],
    guess: f64,
    token: Option<&CancelToken>,
) -> Result<f64, ExcelError> {
    let mut rate = guess;
    let mut previous = None;
    for _ in 0..20 {
        if !valid_return_rate(rate) {
            break;
        }
        let base = 1.0 + rate;
        let mut npv = 0.0;
        let mut derivative = 0.0;
        let mut period = 0_i32;
        for chunk in cashflows.chunks(CASH_FLOW_CHECKPOINT_CELLS) {
            checkpoint(token, chunk.len() as u64)?;
            for &value in chunk {
                let factor = base.powi(period);
                npv += value / factor;
                if period > 0 {
                    derivative -= f64::from(period) * value / (factor * base);
                }
                period += 1;
            }
        }
        if npv == 0.0 {
            return Ok(rate);
        }
        // Long schedules can have very steep discount curves. Shorten a
        // Newton step that worsens the residual before taking a new one.
        if let Some((prior_rate, prior_residual)) = previous
            && (!npv.is_finite() || npv.abs() > prior_residual)
        {
            rate = (prior_rate + rate) / 2.0;
            continue;
        }
        let next = rate - npv / derivative;
        if !next.is_finite() {
            break;
        }
        if next > -1.0 && (next - rate).abs() < 1e-12 {
            return Ok(next);
        }
        previous = Some((rate, npv.abs()));
        rate = if next <= -1.0 {
            (rate - 1.0) / 2.0
        } else {
            next
        };
    }
    Err(ExcelError::new_num())
}

/// Calculates periodic internal rate of return for regularly spaced cash flows.
///
/// The function iteratively finds the per-period rate where discounted cash flows sum to zero.
///
/// # Remarks
/// - Output is a rate per cash-flow period (not automatically annualized).
/// - Cash-flow sign convention: outflows are negative and inflows are positive.
/// - Blank, text, and logical entries in arrays and ranges are ignored; zeros count as cash flows.
/// - The first error in the values is returned. A scalar first argument returns `#VALUE!`.
/// - A callable value input returns `#CALC!`.
/// - Returns `#NUM!` if cash flows lack both signs or the solver fails to converge in 20 iterations.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Find the periodic return on a 10,000 outlay followed by three increasing receipts."
/// formula: =IRR({-10000,3000,4200,6800})
/// result: 0.16340560068898924
/// ```
/// ```yaml,sandbox
/// title: "Solve for the return on four receipts using 10% as the starting guess."
/// formula: =IRR({-5000,1200,1410,1875,1050}, 0.1)
/// result: 0.041848876015677466
/// ```
/// ```yaml,docs
/// related:
///   - MIRR
///   - NPV
///   - XIRR
/// faq:
///   - q: "Why can `IRR` return `#NUM!` even with numeric cash flows?"
///     a: "The Newton solve can fail if derivative terms become unstable or no convergent root is reached from the chosen guess."
/// ```
#[derive(Debug)]
pub struct IrrFn;
/// [formualizer-docgen:schema:start]
/// Name: IRR
/// Type: IrrFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: IRR(arg1: any@scalar, arg2...: number@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for IrrFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "IRR"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> =
            LazyLock::new(|| vec![ArgSchema::any(), ArgSchema::number_lenient_scalar()]);
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let date_system = ctx.date_system();
        let token = ctx.cancellation_token();
        let mut cashflows = Vec::new();
        match args[0].value()? {
            CalcValue::Scalar(LiteralValue::Array(rows))
            | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
                extend_cash_flows(
                    &rows,
                    date_system,
                    token.as_ref(),
                    periodic_cash_flow,
                    &mut cashflows,
                )?;
            }
            CalcValue::Range(range) => {
                range_cash_flows(
                    &range,
                    date_system,
                    token.as_ref(),
                    periodic_cash_flow,
                    &mut cashflows,
                )?;
            }
            CalcValue::Callable(_) => {
                return Err(ExcelError::new(ExcelErrorKind::Calc)
                    .with_message("LAMBDA value must be invoked"));
            }
            _ => return Err(ExcelError::new_value()),
        }

        if cashflows.len() < 2 || !cash_flow_signs(&cashflows, token.as_ref())? {
            return Err(ExcelError::new_num());
        }
        let guess = if args.len() > 1 {
            coerce_num(&args[1])?
        } else {
            0.1
        };
        let rate = irr_solve(&cashflows, guess, token.as_ref())?;
        Ok(CalcValue::Scalar(LiteralValue::Number(rate)))
    }
}

/// Calculates modified internal rate of return with separate finance and reinvest rates.
///
/// Negative cash flows are discounted at `finance_rate` and positive cash flows are compounded at
/// `reinvest_rate`, then combined into a single periodic return.
///
/// # Remarks
/// - `finance_rate` and `reinvest_rate` are both rates per cash-flow period.
/// - Cash-flow sign convention: at least one negative and one positive cash flow are required.
/// - Blank, text, and logical entries in arrays/ranges are ignored; zeros count as cash flows.
/// - The first error in the values is returned; direct scalar errors are propagated.
/// - A callable value input returns `#CALC!`.
/// - Returns `#NUM!` for insufficient cash flows, and `#DIV/0!` when computed positive/negative legs are invalid.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Calculate a modified return with 10% financing and 12% reinvestment."
/// formula: =MIRR({-10000,3000,4200,6800}, 0.1, 0.12)
/// result: 0.15147133664676304
/// ```
/// ```yaml,sandbox
/// title: "Calculate the modified return on a 120,000 outlay and five receipts."
/// formula: =MIRR({-120000,39000,30000,21000,37000,46000}, 0.1, 0.12)
/// result: 0.1260941303659051
/// ```
/// ```yaml,docs
/// related:
///   - IRR
///   - NPV
///   - XNPV
/// faq:
///   - q: "Why does `MIRR` return `#DIV/0!` for some cash-flow sets?"
///     a: "`MIRR` needs both a negative leg and a positive leg; if discounted negatives or compounded positives are invalid, it returns `#DIV/0!`."
/// ```
#[derive(Debug)]
pub struct MirrFn;
/// [formualizer-docgen:schema:start]
/// Name: MIRR
/// Type: MirrFn
/// Min args: 3
/// Max args: 3
/// Variadic: false
/// Signature: MIRR(arg1: any@scalar, arg2: number@scalar, arg3: number@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for MirrFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "MIRR"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::any(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let date_system = ctx.date_system();
        let token = ctx.cancellation_token();
        // Collect cash flows
        let mut cashflows = Vec::new();
        let val = args[0].value()?;
        match val {
            CalcValue::Scalar(lit) | CalcValue::AnnotatedScalar(lit, _) => match lit {
                LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
                LiteralValue::Array(rows) => {
                    extend_cash_flows(
                        &rows,
                        date_system,
                        token.as_ref(),
                        periodic_cash_flow,
                        &mut cashflows,
                    )?;
                }
                other => cashflows.push(to_serial_strict(&other, date_system)?),
            },
            CalcValue::Range(range) => {
                // The values are collected into a Vec: bound it by the budget.
                range_cash_flows(
                    &range,
                    date_system,
                    token.as_ref(),
                    periodic_cash_flow,
                    &mut cashflows,
                )?;
            }
            CalcValue::Callable(_) => {
                return Ok(CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Calc)
                        .with_message("LAMBDA value must be invoked"),
                )));
            }
        }

        let finance_rate = coerce_num(&args[1])?;
        let reinvest_rate = coerce_num(&args[2])?;

        if cashflows.len() < 2 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let n = cashflows.len() as i32;

        // Present value of negative cash flows (discounted at finance_rate)
        let mut pv_neg = 0.0;
        // Future value of positive cash flows (compounded at reinvest_rate)
        let mut fv_pos = 0.0;

        for (i, &cf) in cashflows.iter().enumerate() {
            if i % CASH_FLOW_CHECKPOINT_CELLS == 0 {
                checkpoint(
                    token.as_ref(),
                    (cashflows.len() - i).min(CASH_FLOW_CHECKPOINT_CELLS) as u64,
                )?;
            }
            if cf < 0.0 {
                pv_neg += cf / (1.0 + finance_rate).powi(i as i32);
            } else {
                fv_pos += cf * (1.0 + reinvest_rate).powi(n - 1 - i as i32);
            }
        }

        if pv_neg >= 0.0 || fv_pos <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_div()),
            ));
        }

        // MIRR = (FV_pos / -PV_neg)^(1/(n-1)) - 1
        let mirr = (-fv_pos / pv_neg).powf(1.0 / (n - 1) as f64) - 1.0;
        Ok(CalcValue::Scalar(LiteralValue::Number(mirr)))
    }
}

/// Returns cumulative interest paid between two inclusive payment periods.
///
/// Use this to total the interest component over a slice of an amortization schedule.
///
/// # Remarks
/// - `rate` is the interest rate per payment period.
/// - `start_period` and `end_period` are 1-based, inclusive integer periods.
/// - `type` must be `0` (end-of-period) or `1` (beginning-of-period).
/// - With positive `pv`, cumulative interest is a negative cash outflow.
/// - Returns `#NUM!` for invalid domain values (non-positive rate, invalid ranges, invalid type, or non-positive `pv`).
///
/// # Examples
/// ```yaml,sandbox
/// title: "Total the interest paid in the first year of a 30-year mortgage."
/// formula: =CUMIPMT(0.06/12, 360, 300000, 1, 12, 0)
/// result: -17899.783768668927
/// ```
/// ```yaml,sandbox
/// title: "Total the interest paid in the second year of that mortgage."
/// formula: =CUMIPMT(0.06/12, 360, 300000, 13, 24, 0)
/// result: -17672.560542597304
/// ```
/// ```yaml,docs
/// related:
///   - IPMT
///   - PMT
///   - CUMPRINC
/// faq:
///   - q: "Are `start_period` and `end_period` inclusive in `CUMIPMT`?"
///     a: "Yes. Both bounds are inclusive and interpreted as 1-based periods after truncation to integers."
/// ```
#[derive(Debug)]
pub struct CumipmtFn;
/// [formualizer-docgen:schema:start]
/// Name: CUMIPMT
/// Type: CumipmtFn
/// Min args: 6
/// Max args: 6
/// Variadic: false
/// Signature: CUMIPMT(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5: number@scalar, arg6: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg6{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for CumipmtFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "CUMIPMT"
    }
    fn min_args(&self) -> usize {
        6
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let rate = coerce_num(&args[0])?;
        let nper = coerce_num(&args[1])?.trunc() as i32;
        let pv = coerce_num(&args[2])?;
        let start = coerce_num(&args[3])?.trunc() as i32;
        let end = coerce_num(&args[4])?.trunc() as i32;
        let pay_type = coerce_num(&args[5])?.trunc() as i32;

        // Validation
        if rate <= 0.0
            || nper <= 0
            || pv <= 0.0
            || start < 1
            || end < start
            || end > nper
            || (pay_type != 0 && pay_type != 1)
        {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // Negative payment cash flow; annuity-due payments are discounted
        // by one period because the first payment occurs immediately.
        let factor = (1.0 + rate).powi(nper);
        let type_adj = if pay_type == 1 { 1.0 + rate } else { 1.0 };
        let pmt = -pv * rate * factor / ((factor - 1.0) * type_adj);

        // Sum interest payments from start to end
        let mut cum_int = 0.0;
        let mut balance = pv;

        for period in 1..=end {
            let interest = if pay_type == 1 && period == 1 {
                0.0
            } else {
                -balance * rate
            };

            if period >= start {
                cum_int += interest;
            }

            let principal = pmt - interest;
            balance += principal;
        }

        Ok(CalcValue::Scalar(LiteralValue::Number(cum_int)))
    }
}

/// Returns cumulative principal paid between two inclusive payment periods.
///
/// Use this to measure principal reduction over a selected amortization window.
///
/// # Remarks
/// - `rate` is the interest rate per payment period.
/// - `start_period` and `end_period` are 1-based, inclusive integer periods.
/// - `type` must be `0` (end-of-period) or `1` (beginning-of-period).
/// - Sign convention follows payment direction; with positive `pv`, cumulative principal is typically negative.
/// - Returns `#NUM!` for invalid domain values (non-positive rate, invalid ranges, invalid type, or non-positive `pv`).
///
/// # Examples
/// ```yaml,sandbox
/// title: "Find how much principal the first 12 mortgage payments retire."
/// formula: =CUMPRINC(0.06/12, 360, 300000, 1, 12, 0)
/// result: -3684.0351368303236
/// ```
/// ```yaml,sandbox
/// title: "Find how much principal the second year of mortgage payments retires."
/// formula: =CUMPRINC(0.06/12, 360, 300000, 13, 24, 0)
/// result: -3911.2583629019473
/// ```
/// ```yaml,docs
/// related:
///   - PPMT
///   - PMT
///   - CUMIPMT
/// faq:
///   - q: "Why is `CUMPRINC` often negative for loans?"
///     a: "With positive `pv`, payment cash outflows are negative in this convention, so cumulative principal is typically negative."
/// ```
#[derive(Debug)]
pub struct CumprincFn;
/// [formualizer-docgen:schema:start]
/// Name: CUMPRINC
/// Type: CumprincFn
/// Min args: 6
/// Max args: 6
/// Variadic: false
/// Signature: CUMPRINC(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5: number@scalar, arg6: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg6{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for CumprincFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "CUMPRINC"
    }
    fn min_args(&self) -> usize {
        6
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
                ArgSchema::number_lenient_scalar(),
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let rate = coerce_num(&args[0])?;
        let nper = coerce_num(&args[1])?.trunc() as i32;
        let pv = coerce_num(&args[2])?;
        let start = coerce_num(&args[3])?.trunc() as i32;
        let end = coerce_num(&args[4])?.trunc() as i32;
        let pay_type = coerce_num(&args[5])?.trunc() as i32;

        // Validation
        if rate <= 0.0
            || nper <= 0
            || pv <= 0.0
            || start < 1
            || end < start
            || end > nper
            || (pay_type != 0 && pay_type != 1)
        {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // Negative payment cash flow; annuity-due payments are discounted
        // by one period because the first payment occurs immediately.
        let factor = (1.0 + rate).powi(nper);
        let type_adj = if pay_type == 1 { 1.0 + rate } else { 1.0 };
        let pmt = -pv * rate * factor / ((factor - 1.0) * type_adj);

        // Sum principal payments from start to end
        let mut cum_princ = 0.0;
        let mut balance = pv;

        for period in 1..=end {
            let interest = if pay_type == 1 && period == 1 {
                0.0
            } else {
                -balance * rate
            };

            let principal = pmt - interest;

            if period >= start {
                cum_princ += principal;
            }

            balance += principal;
        }

        Ok(CalcValue::Scalar(LiteralValue::Number(cum_princ)))
    }
}

/// Calculates annualized net present value for irregularly dated cash flows.
///
/// Discounting uses an actual-day offset divided by 365 from the first provided date.
///
/// # Remarks
/// - `rate` is an annual discount rate above 0; a rate of 0 or below gives `#NUM!`, as in Excel. Text that holds
///   a number is read as a number; a logical value is `#VALUE!`.
/// - `rate` can be an array. The result is then an array of the same shape, with one value for each rate, and
///   each rate is checked like a single rate (an error in one element stays in that element). A range of several
///   cells as the rate is `#VALUE!`, as in Excel; a range of one cell is that cell.
/// - Cash-flow sign convention: outflows are negative and inflows are positive.
/// - `values` and `dates` are read position by position, as Excel does. An error entry in either is returned as
///   it is; text (also a number typed as text), a blank or a logical value is `#NUM!`. The earlier position
///   decides, and at one position an error wins.
/// - Scalar error inputs are propagated; callable inputs return `#CALC!`.
/// - Returns `#NUM!` when `values` and `dates` lengths differ or no numeric pair exists.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Discount four receipts spaced 365 days apart at an annual rate of 10%."
/// formula: =XNPV(0.10, {-10000,2750,4250,3250,2750}, {0,365,730,1095,1460})
/// result: 332.4567993989465
/// ```
/// ```yaml,sandbox
/// title: "Discount three unequally spaced receipts at an annual rate of 8% and include the initial outlay."
/// formula: =XNPV(0.08, {-5000,1200,1800,2400}, {0,180,365,730})
/// result: -120.41078799700836
/// ```
/// ```yaml,docs
/// related:
///   - NPV
///   - XIRR
///   - MIRR
/// faq:
///   - q: "How are dates interpreted in `XNPV`?"
///     a: "Each cash flow is discounted by `(date_i - first_date) / 365`, so dates must align one-to-one with values."
/// ```
#[derive(Debug)]
pub struct XnpvFn;
/// [formualizer-docgen:schema:start]
/// Name: XNPV
/// Type: XnpvFn
/// Min args: 3
/// Max args: 3
/// Variadic: false
/// Signature: XNPV(arg1: any@scalar, arg2: any@scalar, arg3: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for XnpvFn {
    func_caps!(PURE, MAY_SPILL);
    fn name(&self) -> &'static str {
        "XNPV"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::any(), // rate: a number, or an array of numbers (read by `xnpv_rates`)
                ArgSchema::any(), // values
                ArgSchema::any(), // dates
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let date_system = ctx.date_system();
        let token = ctx.cancellation_token();
        let rates = match xnpv_rates(&args[0], date_system, token.as_ref())? {
            XnpvRateArgument::Rates(rates) => rates,
            XnpvRateArgument::Result(value) => return Ok(CalcValue::Scalar(value)),
        };
        // A rate that is not valid ends a single result before the cash flows are read.
        if let XnpvRates::Single(rate) = &rates {
            xnpv_checked_rate(rate.clone())?;
        }

        // The cash flows are read once, however many rates there are.
        let values = match xnpv_collect_serials(&args[1], date_system, token.as_ref())? {
            Ok(values) => values,
            Err(value) => return Ok(CalcValue::Scalar(value)),
        };
        let dates = match xnpv_collect_serials(&args[2], date_system, token.as_ref())? {
            Ok(dates) => dates,
            Err(value) => return Ok(CalcValue::Scalar(value)),
        };
        if let Some(error) = xnpv_series_error(&values, &dates) {
            return Ok(CalcValue::Scalar(LiteralValue::Error(error)));
        }
        let values = values.serials;
        let mut dates = dates.serials;
        truncate_date_serials(&mut dates);

        // Validate that values and dates have the same length
        if values.len() != dates.len() || values.is_empty() {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // Each value is discounted by (1 + rate)^-years, with years = (date - first date) / 365.
        let first_date = dates[0];
        let years: Vec<f64> = dates
            .iter()
            .map(|date| (date - first_date) / 365.0)
            .collect();
        // An invalid rate is an error value in its own element; a stop of the request (a cancellation or a
        // spent budget) is an `Err` that ends the whole function, so it is never stored in an array element.
        let value_at = |rate: Result<f64, ExcelError>| -> Result<LiteralValue, ExcelError> {
            match xnpv_checked_rate(rate) {
                Ok(rate) => Ok(LiteralValue::Number(xnpv_at_rate(
                    rate,
                    &values,
                    &years,
                    token.as_ref(),
                )?)),
                Err(error) => Ok(LiteralValue::Error(error)),
            }
        };
        Ok(CalcValue::Scalar(match rates {
            XnpvRates::Single(rate) => value_at(rate)?,
            XnpvRates::Grid(rows) => LiteralValue::Array(
                rows.into_iter()
                    .map(|row| {
                        row.into_iter()
                            .map(&value_at)
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
        }))
    }
}

/// The rate argument of XNPV: one rate, or an array of rates that gives an array of results.
enum XnpvRates {
    Single(Result<f64, ExcelError>),
    Grid(Vec<Vec<Result<f64, ExcelError>>>),
}

enum XnpvRateArgument {
    Rates(XnpvRates),
    /// The result of the whole function, without a calculation.
    Result(LiteralValue),
}

/// Excel reads a rate as a number, or as text that holds a number; a logical value is `#VALUE!`.
fn xnpv_rate_from_literal(
    literal: &LiteralValue,
    date_system: DateSystem,
) -> Result<f64, ExcelError> {
    match literal {
        LiteralValue::Boolean(_) => Err(ExcelError::new_value()),
        LiteralValue::Text(_) => crate::coercion::to_number_lenient(literal),
        other => to_serial_strict(other, date_system),
    }
}

/// A rate that XNPV can use: finite and above 0, as in Excel.
fn xnpv_checked_rate(rate: Result<f64, ExcelError>) -> Result<f64, ExcelError> {
    let rate = rate?;
    if rate.is_finite() && rate > 0.0 {
        Ok(rate)
    } else {
        Err(ExcelError::new_num())
    }
}

fn xnpv_rates(
    argument: &ArgumentHandle,
    date_system: DateSystem,
    token: Option<&CancelToken>,
) -> Result<XnpvRateArgument, ExcelError> {
    let rate_of = |literal: &LiteralValue| xnpv_rate_from_literal(literal, date_system);
    // Excel takes a reference to one cell as that cell and gives `#VALUE!` for a reference to several, but
    // it takes an array (a constant, or the result of a formula) as one rate for each element.
    let is_reference = argument.as_reference_or_eval().is_ok();
    Ok(XnpvRateArgument::Rates(match argument.value()? {
        CalcValue::Scalar(LiteralValue::Array(rows))
        | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
            let mut grid = Vec::with_capacity(rows.len());
            for row in &rows {
                let mut rates = Vec::with_capacity(row.len());
                for chunk in row.chunks(CASH_FLOW_CHECKPOINT_CELLS) {
                    checkpoint(token, chunk.len() as u64)?;
                    rates.extend(chunk.iter().map(rate_of));
                }
                grid.push(rates);
            }
            XnpvRates::Grid(grid)
        }
        CalcValue::Scalar(literal) | CalcValue::AnnotatedScalar(literal, _) => {
            XnpvRates::Single(rate_of(&literal))
        }
        CalcValue::Range(range) => {
            let (rows, columns) = range.dims();
            if is_reference && (rows, columns) != (1, 1) {
                return Ok(XnpvRateArgument::Result(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
            if let Some(error) = range.cell_materialization_error() {
                return Ok(XnpvRateArgument::Result(LiteralValue::Error(error)));
            }
            let mut grid: Vec<Vec<Result<f64, ExcelError>>> = Vec::with_capacity(rows);
            let mut unchecked_cells = 0_usize;
            for row in 0..rows {
                let mut rates = Vec::with_capacity(columns);
                for column in 0..columns {
                    rates.push(rate_of(&range.get_cell(row, column)));
                    unchecked_cells += 1;
                    if unchecked_cells == CASH_FLOW_CHECKPOINT_CELLS {
                        checkpoint(token, unchecked_cells as u64)?;
                        unchecked_cells = 0;
                    }
                }
                grid.push(rates);
            }
            checkpoint(token, unchecked_cells as u64)?;
            if is_reference {
                XnpvRates::Single(grid.into_iter().next().unwrap().into_iter().next().unwrap())
            } else {
                XnpvRates::Grid(grid)
            }
        }
        CalcValue::Callable(_) => {
            return Ok(XnpvRateArgument::Result(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
            )));
        }
    }))
}

/// The values or the dates of an XNPV call, up to the first entry that is not a number.
struct XnpvSeries {
    serials: Vec<f64>,
    /// The position and the kind of the first entry that is not a number.
    first_problem: Option<(usize, XnpvProblem)>,
}

enum XnpvProblem {
    /// An error entry: XNPV returns it as it is.
    ErrorEntry(ExcelError),
    /// Text (also a number typed as text), a blank or a logical value: `#NUM!`.
    NotANumber,
}

impl XnpvSeries {
    fn read_cell(&mut self, cell: &LiteralValue, date_system: DateSystem) {
        if self.first_problem.is_some() {
            return;
        }
        let problem = match cell {
            LiteralValue::Error(error) => XnpvProblem::ErrorEntry(error.clone()),
            LiteralValue::Number(_)
            | LiteralValue::Int(_)
            | LiteralValue::Date(_)
            | LiteralValue::DateTime(_)
            | LiteralValue::Time(_)
            | LiteralValue::Duration(_) => match to_serial_strict(cell, date_system) {
                Ok(serial) => {
                    self.serials.push(serial);
                    return;
                }
                Err(_) => XnpvProblem::NotANumber,
            },
            _ => XnpvProblem::NotANumber,
        };
        self.first_problem = Some((self.serials.len(), problem));
    }
}

/// The entries of an XNPV values or dates argument. The inner `Err` is the result of the whole function.
fn xnpv_collect_serials(
    argument: &ArgumentHandle,
    date_system: DateSystem,
    token: Option<&CancelToken>,
) -> Result<Result<XnpvSeries, LiteralValue>, ExcelError> {
    let mut series = XnpvSeries {
        serials: Vec::new(),
        first_problem: None,
    };
    match argument.value()? {
        CalcValue::Scalar(literal) | CalcValue::AnnotatedScalar(literal, _) => match literal {
            LiteralValue::Error(error) => return Ok(Err(LiteralValue::Error(error))),
            LiteralValue::Array(rows) => {
                for row in &rows {
                    for chunk in row.chunks(CASH_FLOW_CHECKPOINT_CELLS) {
                        checkpoint(token, chunk.len() as u64)?;
                        for cell in chunk {
                            series.read_cell(cell, date_system);
                        }
                    }
                }
            }
            other => series.serials.push(to_serial_strict(&other, date_system)?),
        },
        CalcValue::Range(range) => {
            // The values are collected into a Vec: bound it by the budget.
            if let Some(error) = range.cell_materialization_error() {
                return Ok(Err(LiteralValue::Error(error)));
            }
            // A tall column of numbers is read from the numeric lanes of the sheet.
            if !push_numeric_lanes(&range, token, &mut series.serials)? {
                let (rows, columns) = range.dims();
                let mut unchecked_cells = 0_usize;
                'cells: for row in 0..rows {
                    for column in 0..columns {
                        series.read_cell(&range.get_cell(row, column), date_system);
                        if series.first_problem.is_some() {
                            break 'cells;
                        }
                        unchecked_cells += 1;
                        if unchecked_cells == CASH_FLOW_CHECKPOINT_CELLS {
                            checkpoint(token, unchecked_cells as u64)?;
                            unchecked_cells = 0;
                        }
                    }
                }
                checkpoint(token, unchecked_cells as u64)?;
            }
        }
        CalcValue::Callable(_) => {
            return Ok(Err(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
            )));
        }
    }
    Ok(Ok(series))
}

/// The error that Excel gives for the values and the dates of an XNPV call, or `None` when every entry is a
/// number. Excel reads the two arguments position by position: the earlier position with an entry that is not
/// a number decides. At one position an error entry wins (the values first), then `#NUM!` for any other entry.
fn xnpv_series_error(values: &XnpvSeries, dates: &XnpvSeries) -> Option<ExcelError> {
    let problem_error = |problem: &XnpvProblem| match problem {
        XnpvProblem::ErrorEntry(error) => error.clone(),
        XnpvProblem::NotANumber => ExcelError::new_num(),
    };
    match (&values.first_problem, &dates.first_problem) {
        (None, None) => None,
        (Some((_, problem)), None) | (None, Some((_, problem))) => Some(problem_error(problem)),
        (Some((value_position, value_problem)), Some((date_position, date_problem))) => {
            let value_wins = match value_position.cmp(date_position) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Equal => {
                    matches!(value_problem, XnpvProblem::ErrorEntry(_))
                        || !matches!(date_problem, XnpvProblem::ErrorEntry(_))
                }
            };
            Some(problem_error(if value_wins {
                value_problem
            } else {
                date_problem
            }))
        }
    }
}

/// The present value of the flows at `rate`, which is finite and above 0.
/// One work unit is charged for each flow, so a request that discounts at many rates is bounded by its budget.
fn xnpv_at_rate(
    rate: f64,
    values: &[f64],
    years: &[f64],
    token: Option<&CancelToken>,
) -> Result<f64, ExcelError> {
    // exp(-years * ln(1 + rate)) is much cheaper than powf for fractional years.
    let ln_base = (1.0 + rate).ln();
    let mut present_value = 0.0;
    for (values, years) in values
        .chunks(CASH_FLOW_CHECKPOINT_CELLS)
        .zip(years.chunks(CASH_FLOW_CHECKPOINT_CELLS))
    {
        checkpoint(token, values.len() as u64)?;
        present_value += values
            .iter()
            .zip(years)
            .map(|(value, years)| value * (-years * ln_base).exp())
            .sum::<f64>();
    }
    Ok(present_value)
}

// The rates at which `xirr_npv` ran on this thread, in order: tests count the evaluations and look for the pole.
#[cfg(test)]
thread_local! {
    static XIRR_EVALUATED_RATES: std::cell::RefCell<Vec<f64>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Helper function to calculate XNPV given rate, values, and dates
fn xirr_npv(
    rate: f64,
    values: &[f64],
    dates: &[f64],
    token: Option<&CancelToken>,
) -> Result<(f64, f64), ExcelError> {
    #[cfg(test)]
    XIRR_EVALUATED_RATES.with(|rates| rates.borrow_mut().push(rate));
    let base = 1.0 + rate;
    // exp(-years * ln(base)) is much cheaper than powf for fractional years; a base that is not
    // positive has no logarithm.
    let ln_base = (base > 0.0).then(|| base.ln());
    let first_date = dates[0];
    let mut npv = 0.0;
    let mut derivative = 0.0;
    for (values, dates) in values
        .chunks(CASH_FLOW_CHECKPOINT_CELLS)
        .zip(dates.chunks(CASH_FLOW_CHECKPOINT_CELLS))
    {
        checkpoint(token, values.len() as u64)?;
        for (&value, &date) in values.iter().zip(dates) {
            let years = (date - first_date) / 365.0;
            let discounted = match ln_base {
                Some(ln_base) => value * (-years * ln_base).exp(),
                None => value / base.powf(years),
            };
            npv += discounted;
            if years != 0.0 {
                derivative -= years * discounted / base;
            }
        }
    }
    Ok((npv, derivative))
}

// A single sign change in chronological order gives a unique root, so the
// guess only chooses the path to it. Newton's method runs from the guess,
// inside a bracket that the evaluated points keep: the NPV left of the root has
// the sign of the last non-zero flow, which dominates as the rate goes to -1,
// and the NPV right of it has the other sign. A step that leaves the bracket,
// or has no derivative to use, is replaced by a bisection, or by a doubling of
// 1 + rate while the upper end is open. Never evaluate at the pole at -1.
// For other series the guess still selects the root.
fn xirr_single_sign_change(
    values: &[f64],
    dates: &[f64],
    guess: f64,
    token: Option<&CancelToken>,
) -> Result<Option<f64>, ExcelError> {
    let mut sign = 0.0_f64;
    let mut last_date = dates[0];
    let mut changed = false;
    let mut scale = 0.0;
    for (index, (&value, &date)) in values.iter().zip(dates).enumerate() {
        if index.is_multiple_of(CASH_FLOW_CHECKPOINT_CELLS) {
            checkpoint(
                token,
                CASH_FLOW_CHECKPOINT_CELLS.min(values.len() - index) as u64,
            )?;
        }
        if date < last_date || !date.is_finite() || !value.is_finite() {
            return Ok(None);
        }
        if value == 0.0 {
            continue;
        }
        if value.signum() != sign {
            if changed || (sign != 0.0 && date == last_date) {
                return Ok(None);
            }
            changed = sign != 0.0;
            sign = value.signum();
        }
        last_date = date;
        scale += value.abs();
    }
    if !changed || !scale.is_finite() {
        return Ok(None);
    }

    // `sign` is now the sign of the last non-zero flow.
    const RATE_TOLERANCE: f64 = 1e-12;
    const RESIDUAL_TOLERANCE: f64 = 1e-8;
    let mut lower = -1.0_f64;
    let mut upper = f64::INFINITY;
    let mut rate = guess;
    let mut last_step = f64::INFINITY;
    for _ in 0..100 {
        let (npv, derivative) = xirr_npv(rate, values, dates, token)?;
        if npv == 0.0 {
            return Ok(Some(rate));
        }
        if npv.is_nan() {
            return Ok(None);
        }
        if npv.signum() == sign {
            lower = rate;
        } else {
            upper = rate;
        }
        let newton = rate - npv / derivative;
        // The residual bounds the error of the rate relative to the cash flows. When it is too
        // large, keep iterating.
        let is_small_residual = npv.abs() <= RESIDUAL_TOLERANCE * scale;
        if newton.is_finite()
            && (newton - rate).abs() <= RATE_TOLERANCE * newton.abs().max(1.0)
            && is_small_residual
        {
            return Ok(Some(newton));
        }
        // Newton's method crawls where the NPV is far steeper than at the root (a step from the
        // right of the root can land near the pole at -1). Once the bracket is closed, a step
        // that is not at most half of the last one is replaced by a bisection.
        let newton_converges = upper.is_infinite() || (newton - rate).abs() <= 0.5 * last_step;
        let newton_step_is_usable =
            derivative != 0.0 && newton > lower && newton < upper && newton_converges;
        let next = if upper.is_infinite() {
            // Every point so far is left of the root. From there Newton's method under-shoots, and near
            // the pole at -1 each step multiplies 1 + rate by only about 1 + 1/T (T: the horizon in
            // years), which crawls. Take at least a doubling of 1 + rate, which brackets the root.
            let doubled = 2.0 * (1.0 + rate) - 1.0;
            if newton_step_is_usable {
                newton.max(doubled)
            } else {
                doubled
            }
        } else if newton_step_is_usable {
            newton
        } else {
            let middle = lower.midpoint(upper);
            // The bracket has closed to adjacent floats without a root that meets the tolerances: leave it
            // to the general solver rather than evaluate at the pole at -1.
            if middle == lower || middle == upper {
                return Ok(None);
            }
            middle
        };
        if !next.is_finite() {
            return Ok(None);
        }
        if (next - rate).abs() <= RATE_TOLERANCE * next.abs().max(1.0) && is_small_residual {
            return Ok(Some(next));
        }
        last_step = (next - rate).abs();
        rate = next;
    }
    Err(ExcelError::new_num())
}

/// The present value at `rate`, without the derivative. The discount uses `powf`, as Excel's does, so
/// that a rate at which Excel's present value is exactly zero is also zero here. A rate at or below -1
/// has no present value.
fn xirr_value(
    rate: f64,
    values: &[f64],
    dates: &[f64],
    token: Option<&CancelToken>,
) -> Result<f64, ExcelError> {
    #[cfg(test)]
    XIRR_EVALUATED_RATES.with(|rates| rates.borrow_mut().push(rate));
    let base = 1.0 + rate;
    if base.is_nan() || base <= 0.0 {
        return Err(ExcelError::new_num());
    }
    let first_date = dates[0];
    let mut npv = 0.0;
    for (values, dates) in values
        .chunks(CASH_FLOW_CHECKPOINT_CELLS)
        .zip(dates.chunks(CASH_FLOW_CHECKPOINT_CELLS))
    {
        checkpoint(token, values.len() as u64)?;
        for (&value, &date) in values.iter().zip(dates) {
            npv += value / base.powf((date - first_date) / 365.0);
        }
    }
    Ok(npv)
}

/// Where the root of a series with one sign change lies, and on which side the oriented present value is
/// positive. It lets the replay of Excel's bisection decide a sign by a comparison instead of an evaluation.
struct XirrRootHint {
    root: f64,
    margin: f64,
    positive_left_of_root: bool,
}

/// Excel's `XIRR`, reproduced from measurements in Excel (see `docs/research/excel-xirr` in the
/// design-system repo): a bisection of a bracket that starts at the guess and doubles outward, on
/// the present value turned so that it is positive left of the root.
///
/// - A root at or above 0 starts at `[0, guess]` and doubles the upper end while the value there is positive.
/// - A root below 0 starts at `[-|guess|, 0]`, or at `[-1, -|guess|]` when the value at `-|guess|` is not positive.
/// - It stops when the bracket is at most `1e-8 * (1 + |lo + hi|)` wide and the value at the midpoint is at most
///   `2e-8` times the largest flow; the result is that midpoint.
///
/// With a `hint`, a midpoint away from the root takes its sign from the comparison with the root, so only the
/// midpoints that can stop the search, and those within the hint's margin of the root, are evaluated.
/// Returns `None` when the search does not stop (Excel returns about 0 for some of these series).
fn xirr_excel_bisection(
    values: &[f64],
    dates: &[f64],
    guess: f64,
    hint: Option<&XirrRootHint>,
    token: Option<&CancelToken>,
) -> Result<Option<f64>, ExcelError> {
    // Excel treats a guess of 0 as a step of 1e-5.
    let step = if guess == 0.0 { 1e-5 } else { guess };
    let flip = if values[0] > 0.0 { -1.0 } else { 1.0 };
    let largest = values
        .iter()
        .fold(0.0_f64, |largest, value| largest.max(value.abs()));
    let residual_limit = 2e-8 * largest;

    let oriented = |rate: f64| -> Result<f64, ExcelError> {
        Ok(flip * xirr_value(rate, values, dates, token)?)
    };
    let is_positive = |rate: f64| -> Result<bool, ExcelError> {
        if let Some(hint) = hint
            && (rate - hint.root).abs() > hint.margin
        {
            if rate <= -1.0 {
                return Err(ExcelError::new_num());
            }
            return Ok((rate < hint.root) == hint.positive_left_of_root);
        }
        Ok(oriented(rate)? > 0.0)
    };

    let at_zero = flip * values.iter().sum::<f64>();
    let (mut lower, mut upper);
    if at_zero >= 0.0 {
        lower = 0.0;
        upper = step;
        let mut doublings = 0;
        while is_positive(upper)? {
            lower = upper;
            upper *= 2.0;
            doublings += 1;
            if !upper.is_finite() || doublings > 1100 {
                return Err(ExcelError::new_num());
            }
        }
    } else {
        let distance = step.abs();
        if distance >= 1.0 {
            return Err(ExcelError::new_num());
        }
        if is_positive(-distance)? {
            lower = -distance;
            upper = 0.0;
        } else {
            lower = -1.0;
            upper = -distance;
        }
    }

    for _ in 0..300 {
        let middle = (lower + upper) / 2.0;
        let width = upper - lower;
        let positive = if width <= 1e-8 * (1.0 + (lower + upper).abs()) {
            let value = oriented(middle)?;
            if value.abs() <= residual_limit {
                return Ok(Some(middle));
            }
            value > 0.0
        } else {
            is_positive(middle)?
        };
        if positive {
            lower = middle;
        } else {
            upper = middle;
        }
    }
    Ok(None)
}

/// The sign of the last non-zero flow when the series has exactly one sign change in date order and its dates
/// do not decrease; `None` otherwise.
fn single_sign_change_last_sign(values: &[f64], dates: &[f64]) -> Option<f64> {
    let mut sign = 0.0_f64;
    let mut changes = 0;
    let mut previous_date = dates[0];
    for (&value, &date) in values.iter().zip(dates) {
        if date < previous_date || !date.is_finite() || !value.is_finite() {
            return None;
        }
        previous_date = date;
        if value == 0.0 {
            continue;
        }
        if value.signum() != sign {
            if sign != 0.0 {
                changes += 1;
            }
            sign = value.signum();
        }
    }
    (changes == 1).then_some(sign)
}

/// Excel's result for the series, or `None` when the series falls outside what the replay reproduces: the
/// caller then uses the precise solver.
fn xirr_excel_solve(
    values: &[f64],
    dates: &[f64],
    guess: f64,
    token: Option<&CancelToken>,
) -> Result<Option<f64>, ExcelError> {
    if dates.iter().any(|&date| date < dates[0]) {
        return Ok(None);
    }
    let mut hint = None;
    if let Some(last_sign) = single_sign_change_last_sign(values, dates)
        && let Some(root) = xirr_single_sign_change(values, dates, guess, token)?
    {
        // One more Newton step settles the root; the margin covers what is left.
        let (npv, derivative) = xirr_npv(root, values, dates, token)?;
        let step = if derivative != 0.0 && (npv / derivative).is_finite() {
            npv / derivative
        } else {
            0.0
        };
        let root = if root - step > -1.0 {
            root - step
        } else {
            root
        };
        let flip = if values[0] > 0.0 { -1.0 } else { 1.0 };
        hint = Some(XirrRootHint {
            root,
            margin: (1e-9 * (1.0 + root.abs())).max(4.0 * step.abs()),
            positive_left_of_root: flip * last_sign > 0.0,
        });
    }
    xirr_excel_bisection(values, dates, guess, hint.as_ref(), token)
}

fn xirr_solve(
    values: &[f64],
    dates: &[f64],
    guess: f64,
    precise: bool,
    token: Option<&CancelToken>,
) -> Result<f64, ExcelError> {
    if !valid_return_rate(guess) {
        return Err(ExcelError::new_num());
    }
    if !precise && let Some(rate) = xirr_excel_solve(values, dates, guess, token)? {
        return Ok(rate);
    }
    if let Some(rate) = xirr_single_sign_change(values, dates, guess, token)? {
        return Ok(rate);
    }
    let mut rate = guess;
    const TOLERANCE: f64 = 1e-12;
    let mut attempts = 0..100;
    for _ in attempts.by_ref() {
        let (npv, derivative) = xirr_npv(rate, values, dates, token)?;
        if npv == 0.0 {
            return Ok(rate);
        }
        let next = rate - npv / derivative;
        if !valid_return_rate(next) {
            break;
        }
        if (next - rate).abs() < TOLERANCE {
            return Ok(next);
        }
        rate = next;
    }

    // A valid XIRR can lie deep in the negative domain even when Newton
    // runs away from the root at the default guess. Bracket a sign change
    // above the pole at -1, then refine it without crossing the pole.
    const PROBES: [f64; 13] = [
        -0.9999, -0.999, -0.99, -0.95, -0.9, -0.75, -0.5, 0.0, 0.1, 0.25, 0.5, 1.0, 10.0,
    ];
    let mut previous = None;
    for rate in PROBES {
        attempts.next().ok_or_else(ExcelError::new_num)?;
        let (npv, _) = xirr_npv(rate, values, dates, token)?;
        if npv.is_nan() {
            continue;
        }
        if npv == 0.0 {
            return Ok(rate);
        }
        if let Some((mut lo, lo_sign)) = previous
            && npv.signum() != lo_sign
        {
            let mut hi = rate;
            for _ in attempts {
                let mid = (lo + hi) / 2.0;
                if hi - lo <= TOLERANCE {
                    return Ok(mid);
                }
                let (value, _) = xirr_npv(mid, values, dates, token)?;
                if value == 0.0 {
                    return Ok(mid);
                }
                if value.is_nan() {
                    return Err(ExcelError::new_num());
                }
                if value.signum() == lo_sign {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            break;
        }
        previous = Some((rate, npv.signum()));
    }
    Err(ExcelError::new_num())
}

/// Calculates annualized internal rate of return for irregularly dated cash flows.
///
/// The result is the root of the dated present-value equation on a 365-day basis. By default the function
/// reproduces Excel: it bisects a bracket that starts at the guess and widens outward, and stops within about
/// `1e-8` of the root, so the result agrees with Excel to the last digit and is about `1e-8` from the exact root.
/// A series with a single sign change is solved from its root and the bisection is replayed, which costs a few
/// present-value passes instead of about thirty.
///
/// # Remarks
/// - Output is an annualized rate.
/// - Cash-flow sign convention requires at least one negative and one positive value.
/// - `guess` defaults to `0.1`. As in Excel it sets the first step of the bracket, so it changes the last digits of the
///   result. A guess of `1` or more with a root below 0, or a negative guess with a root above 0, returns `#NUM!`.
///   A guess of `0` acts as `1e-5`.
/// - Build with `RUSTFLAGS="--cfg precise_xirr"` to solve to a `1e-12` tolerance instead of Excel's `1e-8`.
/// - Where Excel returns a rate near 0 for a series that has a root below 0 (some series with many outflows), this
///   function returns the root.
/// - Text entries in value/date arrays are ignored. An error in either array or range returns `#VALUE!`.
/// - Callable inputs return `#CALC!`.
/// - Returns `#NUM!` for mismatched lengths, insufficient valid points, missing sign change, derivative failure, or non-convergence.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Find the annualized return on four receipts spaced 365 days apart."
/// formula: =XIRR({-10000,2750,4250,3250,2750}, {0,365,730,1095,1460})
/// result: 0.11541277766227723
/// ```
/// ```yaml,sandbox
/// title: "Find the annualized return on unequally spaced receipts from a 10% starting guess."
/// formula: =XIRR({-5000,1200,1800,2400}, {0,180,365,730}, 0.1)
/// result: 0.06001829206943511
/// ```
/// ```yaml,docs
/// related:
///   - XNPV
///   - IRR
///   - NPV
/// faq:
///   - q: "What data shape does `XIRR` require?"
///     a: "`values` and `dates` must have equal numeric length with at least one positive and one negative cash flow, or `#NUM!` is returned."
/// ```
#[derive(Debug)]
pub struct XirrFn;
/// [formualizer-docgen:schema:start]
/// Name: XIRR
/// Type: XirrFn
/// Min args: 2
/// Max args: variadic
/// Variadic: true
/// Signature: XIRR(arg1: any@scalar, arg2: any@scalar, arg3...: number@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for XirrFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "XIRR"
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
                ArgSchema::any(),                   // values
                ArgSchema::any(),                   // dates
                ArgSchema::number_lenient_scalar(), // guess (optional)
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let date_system = ctx.date_system();
        let token = ctx.cancellation_token();
        // Collect values
        let mut values = Vec::new();
        let val = args[0].value()?;
        match val {
            CalcValue::Scalar(lit) | CalcValue::AnnotatedScalar(lit, _) => match lit {
                LiteralValue::Error(e) => {
                    if !crate::traits::is_spreadsheet_error(&e) {
                        return Err(e);
                    }
                    return Ok(CalcValue::Scalar(LiteralValue::Error(e)));
                }
                LiteralValue::Array(rows) => {
                    extend_cash_flows(
                        &rows,
                        date_system,
                        token.as_ref(),
                        dated_cash_flow,
                        &mut values,
                    )?;
                }
                other => values.push(to_serial_strict(&other, date_system)?),
            },
            CalcValue::Range(range) => {
                range_cash_flows(
                    &range,
                    date_system,
                    token.as_ref(),
                    dated_cash_flow,
                    &mut values,
                )?;
            }
            CalcValue::Callable(_) => {
                return Ok(CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Calc)
                        .with_message("LAMBDA value must be invoked"),
                )));
            }
        }

        // Collect dates
        let mut dates = Vec::new();
        let date_val = args[1].value()?;
        match date_val {
            CalcValue::Scalar(lit) | CalcValue::AnnotatedScalar(lit, _) => match lit {
                LiteralValue::Error(e) => {
                    if !crate::traits::is_spreadsheet_error(&e) {
                        return Err(e);
                    }
                    return Ok(CalcValue::Scalar(LiteralValue::Error(e)));
                }
                LiteralValue::Array(rows) => {
                    extend_cash_flows(
                        &rows,
                        date_system,
                        token.as_ref(),
                        dated_cash_flow,
                        &mut dates,
                    )?;
                }
                other => dates.push(to_serial_strict(&other, date_system)?),
            },
            CalcValue::Range(range) => {
                range_cash_flows(
                    &range,
                    date_system,
                    token.as_ref(),
                    dated_cash_flow,
                    &mut dates,
                )?;
            }
            CalcValue::Callable(_) => {
                return Ok(CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Calc)
                        .with_message("LAMBDA value must be invoked"),
                )));
            }
        }

        truncate_date_serials(&mut dates);

        // Validate
        if values.len() != dates.len() || values.len() < 2 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        if !cash_flow_signs(&values, token.as_ref())? {
            return Err(ExcelError::new_num());
        }
        let mut dates_vary = false;
        for chunk in dates.chunks(CASH_FLOW_CHECKPOINT_CELLS) {
            checkpoint(token.as_ref(), chunk.len() as u64)?;
            dates_vary |= chunk.iter().any(|&date| date != dates[0]);
        }
        if !dates_vary {
            return Err(ExcelError::new_num());
        }

        let guess = if args.len() > 2 {
            coerce_num(&args[2])?
        } else {
            0.1
        };
        let rate = xirr_solve(&values, &dates, guess, cfg!(precise_xirr), token.as_ref())?;
        Ok(CalcValue::Scalar(LiteralValue::Number(rate)))
    }
}

/// Converts fractional-dollar notation into a decimal dollar value.
///
/// This is commonly used for security price formats such as thirty-seconds (`fraction = 32`).
///
/// # Remarks
/// - `fraction` is truncated to an integer denominator and must be `>= 1`.
/// - Sign convention: sign is preserved (`-x` maps to `-result`).
/// - No periodic rate is involved in this conversion.
/// - Returns `#NUM!` when `fraction < 1` after truncation.
/// - Fractional parsing uses denominator digit width (`ceil(log10(fraction))`).
///
/// # Examples
/// ```yaml,sandbox
/// title: "Convert 1 and 2 sixteenths to a decimal dollar quote."
/// formula: =DOLLARDE(1.02, 16)
/// result: 1.125
/// ```
/// ```yaml,sandbox
/// title: "Convert a negative dollar quote whose fractional part is 15 thirty-seconds."
/// formula: =DOLLARDE(-3.15, 32)
/// result: -3.46875
/// ```
/// ```yaml,docs
/// related:
///   - DOLLARFR
/// faq:
///   - q: "Why does `DOLLARDE` truncate `fraction`?"
///     a: "The denominator is treated as an integer quote base; values below `1` after truncation return `#NUM!`."
/// ```
#[derive(Debug)]
pub struct DollardeFn;
/// [formualizer-docgen:schema:start]
/// Name: DOLLARDE
/// Type: DollardeFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: DOLLARDE(arg1: number@scalar, arg2: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for DollardeFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "DOLLARDE"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // fractional_dollar
                ArgSchema::number_lenient_scalar(), // fraction
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let fractional_dollar = coerce_num(&args[0])?;
        let fraction = coerce_num(&args[1])?.trunc() as i32;

        // Validate fraction
        if fraction < 1 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // Determine how many decimal places are in the fractional part
        // The fractional part represents numerator / fraction
        let sign = if fractional_dollar < 0.0 { -1.0 } else { 1.0 };
        let abs_value = fractional_dollar.abs();
        let integer_part = abs_value.trunc();
        let fractional_part = abs_value - integer_part;

        // Calculate the number of digits needed to represent the fraction denominator
        let digits = (fraction as f64).log10().ceil() as i32;
        let multiplier = 10_f64.powi(digits);

        // The fractional part is scaled by the multiplier, then divided by the fraction
        let numerator = (fractional_part * multiplier).round();
        let decimal_fraction = numerator / fraction as f64;

        let result = sign * (integer_part + decimal_fraction);
        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

/// Converts a decimal dollar value into fractional-dollar notation.
///
/// This is the inverse-style formatting helper used for quoted fractional price conventions.
///
/// # Remarks
/// - `fraction` is truncated to an integer denominator and must be `>= 1`.
/// - Sign convention: sign is preserved (`-x` maps to `-result`).
/// - No periodic rate is involved in this conversion.
/// - Returns `#NUM!` when `fraction < 1` after truncation.
/// - Fraction output is encoded by denominator digit width (`ceil(log10(fraction))`).
///
/// # Examples
/// ```yaml,sandbox
/// title: "Express a decimal dollar quote in sixteenths."
/// formula: =DOLLARFR(1.125, 16)
/// result: 1.02
/// ```
/// ```yaml,sandbox
/// title: "Express the fractional portion of a negative dollar quote in thirty-seconds."
/// formula: =DOLLARFR(-3.46875, 32)
/// result: -3.15
/// ```
/// ```yaml,docs
/// related:
///   - DOLLARDE
/// faq:
///   - q: "How does `DOLLARFR` encode the fractional part?"
///     a: "It scales the numerator into decimal digits based on `ceil(log10(fraction))`, preserving the input sign."
/// ```
#[derive(Debug)]
pub struct DollarfrFn;
/// [formualizer-docgen:schema:start]
/// Name: DOLLARFR
/// Type: DollarfrFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: DOLLARFR(arg1: number@scalar, arg2: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for DollarfrFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "DOLLARFR"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // decimal_dollar
                ArgSchema::number_lenient_scalar(), // fraction
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let decimal_dollar = coerce_num(&args[0])?;
        let fraction = coerce_num(&args[1])?.trunc() as i32;

        // Validate fraction
        if fraction < 1 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let sign = if decimal_dollar < 0.0 { -1.0 } else { 1.0 };
        let abs_value = decimal_dollar.abs();
        let integer_part = abs_value.trunc();
        let decimal_part = abs_value - integer_part;

        // Convert decimal fraction to fractional representation
        // numerator = decimal_part * fraction
        let numerator = decimal_part * fraction as f64;

        // Calculate the number of digits needed to represent the fraction denominator
        let digits = (fraction as f64).log10().ceil() as i32;
        let divisor = 10_f64.powi(digits);

        // The fractional dollar format puts the numerator after the decimal point
        let result = sign * (integer_part + numerator / divisor);
        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

/// Returns the equivalent interest rate per period for an investment to grow from `pv` to `fv` over `nper` periods.
///
/// The result is `(fv/pv)^(1/nper) - 1`, the compound annual growth rate when periods are years.
#[derive(Debug)]
pub struct RriFn;
/// [formualizer-docgen:schema:start]
/// Name: RRI
/// Type: RriFn
/// Min args: 3
/// Max args: 3
/// Variadic: false
/// Signature: RRI(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for RriFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "RRI"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // nper
                ArgSchema::number_lenient_scalar(), // pv
                ArgSchema::number_lenient_scalar(), // fv
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let nper = coerce_num(&args[0])?;
        let pv = coerce_num(&args[1])?;
        let fv = coerce_num(&args[2])?;

        // nper must be > 0, pv must be non-zero
        if nper <= 0.0 || pv == 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // If pv and fv have different signs, the ratio is negative and
        // fractional exponent would produce NaN → Excel returns #NUM!
        let ratio = fv / pv;
        if ratio < 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let result = ratio.powf(1.0 / nper) - 1.0;
        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

/// Returns the interest paid in one period of a loan repaid in equal principal installments.
///
/// Unlike `IPMT`, `ISPMT` assumes the principal is repaid in equal installments
/// so the interest portion decreases linearly over the life of the loan.
///
/// # Remarks
/// - `rate` is the interest rate per period.
/// - `per` is 0-based period number (0 to `nper - 1`).
/// - `nper` is the total number of payment periods; must be non-zero.
/// - `pv` is the present value (principal).
/// - Formula: `pv * rate * (per / nper - 1)`.
/// - The result is typically negative for a positive loan principal, representing interest paid.
/// - Returns `#NUM!` when `nper` is zero.
///
/// # Examples
/// ```excel
/// =ISPMT(0.005, 1, 24, 100000)
/// ```
///
/// ```yaml,sandbox
/// title: "Interest in the first period"
/// formula: '=ISPMT(0.005, 1, 24, 100000)'
/// expected: -479.1666666666667
/// ```
///
/// ```yaml,docs
/// related:
///   - IPMT
///   - PPMT
///   - PMT
/// faq:
///   - q: "How is ISPMT different from IPMT?"
///     a: "ISPMT assumes equal principal repayment, so interest declines linearly instead of following an annuity schedule."
/// ```
#[derive(Debug)]
pub struct IspmtFn;

/// [formualizer-docgen:schema:start]
/// Name: ISPMT
/// Type: IspmtFn
/// Min args: 4
/// Max args: 4
/// Variadic: false
/// Signature: ISPMT(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for IspmtFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "ISPMT"
    }
    fn min_args(&self) -> usize {
        4
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // rate
                ArgSchema::number_lenient_scalar(), // per
                ArgSchema::number_lenient_scalar(), // nper
                ArgSchema::number_lenient_scalar(), // pv
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let rate = coerce_num(&args[0])?;
        let per = coerce_num(&args[1])?;
        let nper = coerce_num(&args[2])?;
        let pv = coerce_num(&args[3])?;

        if nper == 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // ISPMT = pv * rate * (per / nper - 1)
        let result = pv * rate * (per / nper - 1.0);
        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

/// Returns the number of periods required for an investment to reach a
/// specified future value at a constant interest rate.
///
/// # Remarks
/// - `rate` is the interest rate per compounding period; must be positive.
/// - `pv` and `fv` must be positive and `fv > pv` (growth scenario) or
///   `fv < pv` is valid as long as both are positive.
/// - Formula: `(ln(fv) - ln(pv)) / ln(1 + rate)`.
/// - Returns `#NUM!` when `rate <= 0`, or `pv` or `fv` are non-positive.
///
/// # Examples
/// ```excel
/// =PDURATION(0.10, 1000, 2000)
/// ```
///
/// ```yaml,sandbox
/// title: "Time to double at ten percent"
/// formula: '=PDURATION(0.10, 1000, 2000)'
/// expected: 7.272540897341713
/// ```
///
/// ```yaml,docs
/// related:
///   - NPER
///   - RRI
///   - FV
/// faq:
///   - q: "Does PDURATION require growth?"
///     a: "It requires positive present and future values plus a positive rate; the logarithmic formula then returns the compounding periods needed to move between them."
/// ```
#[derive(Debug)]
pub struct PdurationFn;

/// [formualizer-docgen:schema:start]
/// Name: PDURATION
/// Type: PdurationFn
/// Min args: 3
/// Max args: 3
/// Variadic: false
/// Signature: PDURATION(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for PdurationFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "PDURATION"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // rate
                ArgSchema::number_lenient_scalar(), // pv
                ArgSchema::number_lenient_scalar(), // fv
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let rate = coerce_num(&args[0])?;
        let pv = coerce_num(&args[1])?;
        let fv = coerce_num(&args[2])?;

        if rate <= 0.0 || pv <= 0.0 || fv <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let result = (fv.ln() - pv.ln()) / (1.0 + rate).ln();
        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(PmtFn));
    crate::function_registry::register_builtin(Arc::new(PvFn));
    crate::function_registry::register_builtin(Arc::new(FvFn));
    crate::function_registry::register_builtin(Arc::new(NpvFn));
    crate::function_registry::register_builtin(Arc::new(NperFn));
    crate::function_registry::register_builtin(Arc::new(RateFn));
    crate::function_registry::register_builtin(Arc::new(IpmtFn));
    crate::function_registry::register_builtin(Arc::new(PpmtFn));
    crate::function_registry::register_builtin(Arc::new(EffectFn));
    crate::function_registry::register_builtin(Arc::new(NominalFn));
    crate::function_registry::register_builtin(Arc::new(IrrFn));
    crate::function_registry::register_builtin(Arc::new(MirrFn));
    crate::function_registry::register_builtin(Arc::new(CumipmtFn));
    crate::function_registry::register_builtin(Arc::new(CumprincFn));
    crate::function_registry::register_builtin(Arc::new(XnpvFn));
    crate::function_registry::register_builtin(Arc::new(XirrFn));
    crate::function_registry::register_builtin(Arc::new(DollardeFn));
    crate::function_registry::register_builtin(Arc::new(DollarfrFn));
    crate::function_registry::register_builtin(Arc::new(RriFn));
    crate::function_registry::register_builtin(Arc::new(IspmtFn));
    crate::function_registry::register_builtin(Arc::new(PdurationFn));
}
