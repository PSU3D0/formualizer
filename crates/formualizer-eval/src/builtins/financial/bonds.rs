//! Bond pricing functions: ACCRINT, ACCRINTM, PRICE, YIELD

use crate::args::ArgSchema;
use crate::builtins::datetime::excel_day::{ExcelDay, days_in_year};
use crate::coercion::to_serial_strict;
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ExcelError, LiteralValue};
use formualizer_macros::func_caps;

/// Numeric coercion for bond arguments.
///
/// `settlement`, `maturity` and `issue` are date arguments, and a workbook
/// loaded from XLSX holds genuine `Date` cells there. The previous local
/// copy of the value -> number policy had no date arm, so `PRICE(A1,B1,...)`
/// over date cells returned `#VALUE!` (see #328). Delegates to the central
/// [`crate::coercion::to_serial_strict`].
fn coerce_num(arg: &ArgumentHandle) -> Result<f64, ExcelError> {
    let v = arg.value()?.into_literal();
    to_serial_strict(&v, arg.date_system())
}

/// Day count basis calculation
/// Returns (num_days, year_basis) for the given basis type
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum DayCountBasis {
    UsNasd30360 = 0,   // US (NASD) 30/360
    ActualActual = 1,  // Actual/actual
    Actual360 = 2,     // Actual/360
    Actual365 = 3,     // Actual/365
    European30360 = 4, // European 30/360
}

impl DayCountBasis {
    pub(super) fn from_int(basis: i32) -> Result<Self, ExcelError> {
        match basis {
            0 => Ok(DayCountBasis::UsNasd30360),
            1 => Ok(DayCountBasis::ActualActual),
            2 => Ok(DayCountBasis::Actual360),
            3 => Ok(DayCountBasis::Actual365),
            4 => Ok(DayCountBasis::European30360),
            _ => Err(ExcelError::new_num()),
        }
    }
}

/// Calculate days between two dates using the specified basis
pub(super) fn days_between(start: &ExcelDay, end: &ExcelDay, basis: DayCountBasis) -> i32 {
    match basis {
        DayCountBasis::UsNasd30360 => days_30_360_us(start, end),
        DayCountBasis::ActualActual | DayCountBasis::Actual360 | DayCountBasis::Actual365 => {
            end.days_since(*start) as i32
        }
        DayCountBasis::European30360 => days_30_360_eu(start, end),
    }
}

/// Calculate days using US (NASD) 30/360 method
fn days_30_360_us(start: &ExcelDay, end: &ExcelDay) -> i32 {
    let mut sd = start.day as i32;
    let sm = start.month as i32;
    let sy = start.year;

    let mut ed = end.day as i32;
    let em = end.month as i32;
    let ey = end.year;

    // Adjust for last day of February
    let start_is_last_feb = start.is_last_of_february();
    let end_is_last_feb = end.is_last_of_february();

    if start_is_last_feb && end_is_last_feb {
        ed = 30;
    }
    // Excel looks at the start day before it moves the end of February here.
    if ed == 31 && sd >= 30 {
        ed = 30;
    }
    if start_is_last_feb || sd == 31 {
        sd = 30;
    }

    (ey - sy) * 360 + (em - sm) * 30 + (ed - sd)
}

/// Calculate days using European 30/360 method
fn days_30_360_eu(start: &ExcelDay, end: &ExcelDay) -> i32 {
    let mut sd = start.day as i32;
    let sm = start.month as i32;
    let sy = start.year;

    let mut ed = end.day as i32;
    let em = end.month as i32;
    let ey = end.year;

    if sd == 31 {
        sd = 30;
    }
    if ed == 31 {
        ed = 30;
    }

    (ey - sy) * 360 + (em - sm) * 30 + (ed - sd)
}

/// Calculate the year fraction between two dates.
///
/// Bond Actual/Actual prorates each partial year separately. YEARFRAC has
/// its own denominator rules for spans crossing a year boundary.
fn year_fraction(start: &ExcelDay, end: &ExcelDay, basis: DayCountBasis) -> f64 {
    if start == end {
        return 0.0;
    }

    let (s, e, sign) = if start <= end {
        (start, end, 1.0)
    } else {
        (end, start, -1.0)
    };

    let frac = match basis {
        DayCountBasis::UsNasd30360 | DayCountBasis::European30360 => {
            days_between(s, e, basis) as f64 / 360.0
        }
        DayCountBasis::Actual360 => e.days_since(*s) as f64 / 360.0,
        DayCountBasis::Actual365 => e.days_since(*s) as f64 / 365.0,
        DayCountBasis::ActualActual => {
            let actual_days = e.days_since(*s) as f64;
            if s.year == e.year {
                actual_days / days_in_year(s.year)
            } else {
                let january_1 = |year| ExcelDay {
                    year,
                    month: 1,
                    day: 1,
                };
                let start_year_end = january_1(s.year + 1);
                let end_year_start = january_1(e.year);

                let mut out = start_year_end.days_since(*s) as f64 / days_in_year(s.year);
                for _year in (s.year + 1)..e.year {
                    out += 1.0;
                }
                out + e.days_since(end_year_start) as f64 / days_in_year(e.year)
            }
        }
    };

    sign * frac
}

/// Find the coupon date before settlement date
// All coupon dates are relative to the original anchor. Stepping from a
// previously clamped February date loses the anchor's day or end-of-month rule.
pub(super) fn coupon_date(anchor: ExcelDay, months: i32) -> ExcelDay {
    anchor.shift_months(months, anchor.is_last_of_month())
}

// Periods from the previous coupon (on or before the date) to the anchor.
// Negative counts allow ACCRINT to use the schedule after first interest.
pub(super) fn coupon_period_index(date: ExcelDay, anchor: ExcelDay, months: i32) -> i32 {
    let month_difference = (anchor.year - date.year) * 12 + anchor.month as i32 - date.month as i32;
    let periods = month_difference.div_euclid(months);
    periods + i32::from(coupon_date(anchor, -periods * months) > date)
}

/// Length of the coupon period between two coupon dates.
pub(super) fn period_days(
    previous: &ExcelDay,
    next: &ExcelDay,
    frequency: i32,
    basis: DayCountBasis,
) -> f64 {
    match basis {
        DayCountBasis::ActualActual => next.days_since(*previous) as f64,
        DayCountBasis::Actual365 => 365.0 / f64::from(frequency),
        _ => 360.0 / f64::from(frequency),
    }
}

/// Returns accrued interest for a coupon-bearing security.
///
/// `ACCRINT` calculates interest up to `settlement`. With basis 1, each partial
/// coupon uses its actual period length.
///
/// # Remarks
/// - Date inputs are spreadsheet serial dates. `settlement` must be after `issue`.
/// - `rate` is the annual coupon rate as a decimal and `par` is the principal amount. Both must be positive.
/// - `frequency` must be `1` (annual), `2` (semiannual), or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
/// - A zero `calc_method` accrues from `first_interest` when settlement follows it. Otherwise accrual starts at `issue`.
/// - Return value is in the same currency units as `par` and is positive for valid positive inputs.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Accrue from issue date (default calc_method)"
/// formula: "=ACCRINT(DATE(2024,1,1), DATE(2024,7,1), DATE(2024,7,1), 0.06, 1000, 2, 0)"
/// expected: 30
/// ```
///
/// ```yaml,sandbox
/// title: "Accrue from first interest (calc_method = 0)"
/// formula: "=ACCRINT(DATE(2024,1,1), DATE(2024,7,1), DATE(2025,10,1), 0.08, 1000, 2, 0, 0)"
/// expected: 100
/// ```
/// ```yaml,docs
/// related:
///   - ACCRINTM
///   - PRICE
///   - YIELD
/// faq:
///   - q: "When does `calc_method` change the result?"
///     a: "With zero, accrual starts at first interest when settlement follows it. Otherwise accrual starts at issue."
///   - q: "Which inputs return `#NUM!`?"
///     a: "Invalid `basis`, non-positive `rate`/`par`, unsupported `frequency`, or `settlement <= issue` return `#NUM!`."
/// ```
#[derive(Debug)]
pub struct AccrintFn;

/// [formualizer-docgen:schema:start]
/// Name: ACCRINT
/// Type: AccrintFn
/// Min args: 6
/// Max args: variadic
/// Variadic: true
/// Signature: ACCRINT(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5: number@scalar, arg6: number@scalar, arg7: number@scalar, arg8...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg6{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg7{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg8{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for AccrintFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "ACCRINT"
    }
    fn min_args(&self) -> usize {
        6
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // issue
                ArgSchema::number_lenient_scalar(), // first_interest
                ArgSchema::number_lenient_scalar(), // settlement
                ArgSchema::number_lenient_scalar(), // rate
                ArgSchema::number_lenient_scalar(), // par
                ArgSchema::number_lenient_scalar(), // frequency
                ArgSchema::number_lenient_scalar(), // basis (optional)
                ArgSchema::number_lenient_scalar(), // calc_method (optional)
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Check minimum required arguments
        if args.len() < 6 {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let issue_serial = coerce_num(&args[0])?;
        let first_interest_serial = coerce_num(&args[1])?;
        let settlement_serial = coerce_num(&args[2])?;
        let rate = coerce_num(&args[3])?;
        let par = coerce_num(&args[4])?;
        let frequency = coerce_num(&args[5])?.trunc() as i32;
        let basis_int = if args.len() > 6 {
            coerce_num(&args[6])?.trunc() as i32
        } else {
            0
        };
        let calc_method = if args.len() > 7 {
            coerce_num(&args[7])?.trunc() as i32
        } else {
            1
        };

        // Validate inputs
        if rate <= 0.0 || par <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }
        if frequency != 1 && frequency != 2 && frequency != 4 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let basis = DayCountBasis::from_int(basis_int)?;

        let system = ctx.date_system();
        let issue = ExcelDay::from_serial(system, issue_serial)?;
        let first_interest = ExcelDay::from_serial(system, first_interest_serial)?;
        let settlement = ExcelDay::from_serial(system, settlement_serial)?;

        // settlement must be after issue
        if settlement <= issue {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let months = 12 / frequency;
        let settlement_period = coupon_period_index(settlement, first_interest, months);
        let start = if calc_method == 0 && settlement > first_interest {
            first_interest.max(issue)
        } else {
            issue
        };

        let accrued_interest = if basis == DayCountBasis::ActualActual {
            // Prorate each partial coupon using its own actual period length.
            let mut period = coupon_period_index(start, first_interest, months);
            let mut previous = coupon_date(first_interest, -period * months);
            let mut fraction = 0.0;
            let token = ctx.cancellation_token();
            while period >= settlement_period {
                crate::engine::cancel::checkpoint(token.as_ref(), 1)?;
                let next = coupon_date(first_interest, -(period - 1) * months);
                let accrued_days = settlement.min(next).days_since(start.max(previous));
                fraction += accrued_days as f64 / next.days_since(previous) as f64;
                previous = next;
                period -= 1;
            }
            par * rate / f64::from(frequency) * fraction
        } else {
            par * rate * year_fraction(&start, &settlement, basis)
        };

        Ok(CalcValue::Scalar(LiteralValue::Number(accrued_interest)))
    }
}

/// Returns accrued interest for a security that pays interest at maturity.
///
/// `ACCRINTM` accrues from `issue` to `settlement` with no periodic coupon schedule.
///
/// # Remarks
/// - Date inputs are spreadsheet serial dates and must satisfy `settlement > issue`.
/// - `rate` is an annual decimal rate (for example, `0.05` for 5%), and `par` must be positive.
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
/// - Return value is accrued interest amount in the same currency units as `par`.
/// - With positive `rate` and `par`, the result is positive.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "One full 30/360 year"
/// formula: "=ACCRINTM(DATE(2024,1,1), DATE(2025,1,1), 0.05, 1000, 0)"
/// expected: 50
/// ```
///
/// ```yaml,sandbox
/// title: "European 30/360 half-year accrual"
/// formula: "=ACCRINTM(DATE(2024,2,28), DATE(2024,8,28), 0.04, 1000, 4)"
/// expected: 20
/// ```
/// ```yaml,docs
/// related:
///   - ACCRINT
///   - PRICE
///   - YIELD
/// faq:
///   - q: "Does `ACCRINTM` use coupon frequency?"
///     a: "No. It accrues directly from `issue` to `settlement` with no periodic coupon schedule."
///   - q: "What causes `#NUM!`?"
///     a: "Invalid `basis`, non-positive `rate`/`par`, or `settlement <= issue`."
/// ```
#[derive(Debug)]
pub struct AccrintmFn;

/// [formualizer-docgen:schema:start]
/// Name: ACCRINTM
/// Type: AccrintmFn
/// Min args: 4
/// Max args: variadic
/// Variadic: true
/// Signature: ACCRINTM(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for AccrintmFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "ACCRINTM"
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
                ArgSchema::number_lenient_scalar(), // issue
                ArgSchema::number_lenient_scalar(), // settlement
                ArgSchema::number_lenient_scalar(), // rate
                ArgSchema::number_lenient_scalar(), // par
                ArgSchema::number_lenient_scalar(), // basis (optional)
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Check minimum required arguments
        if args.len() < 4 {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let issue_serial = coerce_num(&args[0])?;
        let settlement_serial = coerce_num(&args[1])?;
        let rate = coerce_num(&args[2])?;
        let par = coerce_num(&args[3])?;
        let basis_int = if args.len() > 4 {
            coerce_num(&args[4])?.trunc() as i32
        } else {
            0
        };

        // Validate inputs
        if rate <= 0.0 || par <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let basis = DayCountBasis::from_int(basis_int)?;

        let system = ctx.date_system();
        let issue = ExcelDay::from_serial(system, issue_serial)?;
        let settlement = ExcelDay::from_serial(system, settlement_serial)?;

        // settlement must be after issue
        if settlement <= issue {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // ACCRINTM = par * rate * year_fraction(issue, settlement)
        let yf = year_fraction(&issue, &settlement, basis);
        let accrued_interest = par * rate * yf;

        Ok(CalcValue::Scalar(LiteralValue::Number(accrued_interest)))
    }
}

/// Returns clean price per 100 face value for a coupon-paying security.
///
/// `PRICE` discounts remaining coupons and redemption to settlement and subtracts accrued
/// coupon interest according to the chosen day-count basis.
///
/// # Remarks
/// - Date inputs are spreadsheet serial dates and must satisfy `maturity > settlement`.
/// - `rate` (coupon) and `yld` (yield) are annual decimal rates; `redemption` is amount paid per 100 face value at maturity.
/// - `frequency` must be `1` (annual), `2` (semiannual), or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
/// - Return value is quoted per 100 face value; positive inputs usually produce a positive price.
/// - Coupon schedule is derived by stepping backward from `maturity`, with end-of-month adjustment behavior in month arithmetic.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Single remaining coupon period"
/// formula: "=PRICE(DATE(2024,4,1), DATE(2024,7,1), 0.06, 0.05, 100, 2, 0)"
/// expected: 100.2283950617284
/// ```
///
/// ```yaml,sandbox
/// title: "Par bond when coupon rate equals yield"
/// formula: "=PRICE(DATE(2024,3,1), DATE(2026,3,1), 0.05, 0.05, 100, 2, 0)"
/// expected: 100
/// ```
/// ```yaml,docs
/// related:
///   - YIELD
///   - ACCRINT
///   - ACCRINTM
/// faq:
///   - q: "Why is `PRICE` quoted per 100 even if my bond face value differs?"
///     a: "This implementation follows Excel quoting conventions and returns clean price per 100 face value."
///   - q: "Which domain checks return `#NUM!`?"
///     a: "`maturity <= settlement`, invalid `basis`, unsupported `frequency`, negative `rate`/`yld`, or non-positive `redemption`."
/// ```
#[derive(Debug)]
pub struct PriceFn;

/// [formualizer-docgen:schema:start]
/// Name: PRICE
/// Type: PriceFn
/// Min args: 6
/// Max args: variadic
/// Variadic: true
/// Signature: PRICE(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5: number@scalar, arg6: number@scalar, arg7...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg6{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg7{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for PriceFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "PRICE"
    }
    fn min_args(&self) -> usize {
        6
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // settlement
                ArgSchema::number_lenient_scalar(), // maturity
                ArgSchema::number_lenient_scalar(), // rate (coupon rate)
                ArgSchema::number_lenient_scalar(), // yld (yield)
                ArgSchema::number_lenient_scalar(), // redemption
                ArgSchema::number_lenient_scalar(), // frequency
                ArgSchema::number_lenient_scalar(), // basis (optional)
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Check minimum required arguments
        if args.len() < 6 {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let settlement_serial = coerce_num(&args[0])?;
        let maturity_serial = coerce_num(&args[1])?;
        let rate = coerce_num(&args[2])?;
        let yld = coerce_num(&args[3])?;
        let redemption = coerce_num(&args[4])?;
        let frequency = coerce_num(&args[5])?.trunc() as i32;
        let basis_int = if args.len() > 6 {
            coerce_num(&args[6])?.trunc() as i32
        } else {
            0
        };

        // Validate inputs
        if rate < 0.0 || yld < 0.0 || redemption <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }
        if frequency != 1 && frequency != 2 && frequency != 4 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let basis = DayCountBasis::from_int(basis_int)?;

        let system = ctx.date_system();
        let settlement = ExcelDay::from_serial(system, settlement_serial)?;
        let maturity = ExcelDay::from_serial(system, maturity_serial)?;

        // maturity must be after settlement
        if maturity <= settlement {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let price = calculate_price(
            &settlement,
            &maturity,
            rate,
            yld,
            redemption,
            frequency,
            basis,
        );
        Ok(CalcValue::Scalar(crate::builtins::utils::aggregate_result(
            price,
        )))
    }
}

/// Calculate bond price using standard bond pricing formula
fn calculate_price(
    settlement: &ExcelDay,
    maturity: &ExcelDay,
    rate: f64,
    yld: f64,
    redemption: f64,
    frequency: i32,
    basis: DayCountBasis,
) -> f64 {
    let months = 12 / frequency;
    let n = coupon_period_index(*settlement, *maturity, months);
    let coupon = 100.0 * rate / f64::from(frequency);
    let previous = coupon_date(*maturity, -n * months);
    let next = coupon_date(*maturity, -(n - 1) * months);
    let elapsed = f64::from(days_between(&previous, settlement, basis));
    let period_days = period_days(&previous, &next, frequency, basis);
    let accrued = coupon * (elapsed / period_days);
    let dsn = (period_days - elapsed) / period_days;

    let yld_per_period = yld / frequency as f64;

    if n == 1 {
        // Short first period (single coupon remaining)
        // Price = (redemption + coupon) / (1 + dsn * yld_per_period) - (1 - dsn) * coupon
        (redemption + coupon) / (1.0 + dsn * yld_per_period) - accrued
    } else {
        // Multiple coupons remaining
        // Price = sum of discounted coupons + discounted redemption - accrued interest
        let discount_factor = 1.0 + yld_per_period;

        // Discount factor for first coupon (fractional period)
        let first_discount = discount_factor.powf(dsn);

        // Present value of coupon payments
        let mut pv_coupons = 0.0;
        for k in 0..n {
            let discount = first_discount * discount_factor.powi(k);
            pv_coupons += coupon / discount;
        }

        // Present value of redemption
        let pv_redemption = redemption / (first_discount * discount_factor.powi(n - 1));

        pv_coupons + pv_redemption - accrued
    }
}

/// Returns annual yield for a coupon-paying security from its market price.
///
/// `YIELD` solves for the annual rate that makes `PRICE(...)` match the input `pr`.
///
/// # Remarks
/// - Date inputs are spreadsheet serial dates and must satisfy `maturity > settlement`.
/// - `rate` is coupon rate (annual decimal), `pr` is price per 100 face value, and `redemption` is redemption per 100; `pr` and `redemption` must be positive.
/// - `frequency` must be `1` (annual), `2` (semiannual), or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
/// - Result is an annualized decimal yield (for example, `0.05` means 5%).
/// - This implementation uses Newton-Raphson iteration; if it cannot converge, it returns `#NUM!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Par price implies coupon-rate yield"
/// formula: "=YIELD(DATE(2024,3,1), DATE(2026,3,1), 0.05, 100, 100, 2, 0)"
/// expected: 0.05
/// ```
///
/// ```yaml,sandbox
/// title: "Find the yield of a 5% bond trading at 97.5 per 100 of face value."
/// formula: "=YIELD(DATE(2024,2,15), DATE(2027,2,15), 0.05, 97.5, 100, 2, 0)"
/// expected: 0.0592179160028713
/// ```
/// ```yaml,docs
/// related:
///   - PRICE
///   - ACCRINT
///   - ACCRINTM
/// faq:
///   - q: "What does the returned `YIELD` represent?"
///     a: "It is an annualized decimal yield (for example, `0.06` means 6% per year)."
///   - q: "When does `YIELD` return `#NUM!` besides invalid inputs?"
///     a: "The Newton-Raphson solve can fail to converge or hit an unstable derivative; in those cases it returns `#NUM!`."
/// ```
#[derive(Debug)]
pub struct YieldFn;

/// [formualizer-docgen:schema:start]
/// Name: YIELD
/// Type: YieldFn
/// Min args: 6
/// Max args: variadic
/// Variadic: true
/// Signature: YIELD(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4: number@scalar, arg5: number@scalar, arg6: number@scalar, arg7...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg6{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg7{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for YieldFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "YIELD"
    }
    fn min_args(&self) -> usize {
        6
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // settlement
                ArgSchema::number_lenient_scalar(), // maturity
                ArgSchema::number_lenient_scalar(), // rate (coupon rate)
                ArgSchema::number_lenient_scalar(), // pr (price)
                ArgSchema::number_lenient_scalar(), // redemption
                ArgSchema::number_lenient_scalar(), // frequency
                ArgSchema::number_lenient_scalar(), // basis (optional)
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Check minimum required arguments
        if args.len() < 6 {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let settlement_serial = coerce_num(&args[0])?;
        let maturity_serial = coerce_num(&args[1])?;
        let rate = coerce_num(&args[2])?;
        let pr = coerce_num(&args[3])?;
        let redemption = coerce_num(&args[4])?;
        let frequency = coerce_num(&args[5])?.trunc() as i32;
        let basis_int = if args.len() > 6 {
            coerce_num(&args[6])?.trunc() as i32
        } else {
            0
        };

        // Validate inputs
        if rate < 0.0 || pr <= 0.0 || redemption <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }
        if frequency != 1 && frequency != 2 && frequency != 4 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let basis = DayCountBasis::from_int(basis_int)?;

        let system = ctx.date_system();
        let settlement = ExcelDay::from_serial(system, settlement_serial)?;
        let maturity = ExcelDay::from_serial(system, maturity_serial)?;

        // maturity must be after settlement
        if maturity <= settlement {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // Use Newton-Raphson to find yield where price = target price
        let yld = calculate_yield(
            &settlement,
            &maturity,
            rate,
            pr,
            redemption,
            frequency,
            basis,
        );

        match yld {
            Some(y) => Ok(CalcValue::Scalar(LiteralValue::Number(y))),
            None => Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            )),
        }
    }
}

/// Calculate yield using Newton-Raphson iteration
fn calculate_yield(
    settlement: &ExcelDay,
    maturity: &ExcelDay,
    rate: f64,
    target_price: f64,
    redemption: f64,
    frequency: i32,
    basis: DayCountBasis,
) -> Option<f64> {
    const MAX_ITER: i32 = 100;
    const EPSILON: f64 = 1e-10;

    // Initial guess based on coupon rate
    let mut yld = rate;
    if yld == 0.0 {
        yld = 0.05; // Default guess if rate is 0
    }

    for _ in 0..MAX_ITER {
        let price = calculate_price(
            settlement, maturity, rate, yld, redemption, frequency, basis,
        );
        let diff = price - target_price;

        if diff.abs() < EPSILON {
            return Some(yld);
        }

        // Calculate derivative numerically
        let delta = 0.0001;
        let price_up = calculate_price(
            settlement,
            maturity,
            rate,
            yld + delta,
            redemption,
            frequency,
            basis,
        );
        let derivative = (price_up - price) / delta;

        if derivative.abs() < EPSILON {
            return None;
        }

        let new_yld = yld - diff / derivative;

        // Prevent yield from going too negative
        if new_yld < -0.99 {
            yld = -0.99;
        } else {
            yld = new_yld;
        }

        // Prevent yield from going too high
        if yld > 10.0 {
            yld = 10.0;
        }
    }

    // If close enough after max iterations, return the result
    let final_price = calculate_price(
        settlement, maturity, rate, yld, redemption, frequency, basis,
    );
    if (final_price - target_price).abs() < 0.01 {
        Some(yld)
    } else {
        None
    }
}

/// Returns bond-equivalent yield for a US Treasury bill.
///
/// `TBILLEQ` converts a T-bill discount rate into an annualized bond-equivalent yield
/// so it can be compared with coupon-bearing securities.
///
/// # Remarks
/// - Date inputs are spreadsheet serial dates; `maturity` must be after `settlement`.
/// - The T-bill must mature within one year of settlement (DSM <= 365).
/// - `discount` is the T-bill discount rate as a decimal (e.g. `0.09` for 9%).
/// - For bills with DSM <= 182: `yield = 365 * discount / (360 - discount * DSM)`.
/// - For bills with DSM > 182 a quadratic coupon-equivalent formula is used.
/// - Returns `#NUM!` for invalid dates, non-positive discount, or DSM out of range.
///
/// # Examples
/// ```excel
/// =TBILLEQ(DATE(2024,1,1), DATE(2024,4,1), 0.038)
/// ```
///
/// ```yaml,sandbox
/// title: "Short bill bond-equivalent yield"
/// formula: '=TBILLEQ(DATE(2024,1,1), DATE(2024,4,1), 0.038)'
/// expected: 0.03890144779577161
/// ```
///
/// ```yaml,docs
/// related:
///   - TBILLPRICE
///   - TBILLYIELD
///   - YIELD
/// faq:
///   - q: "Why does TBILLEQ differ from the discount rate?"
///     a: "TBILLEQ annualizes the bill using a bond-equivalent convention so it can be compared with coupon-bearing yields."
/// ```
#[derive(Debug)]
pub struct TbilleqFn;

/// [formualizer-docgen:schema:start]
/// Name: TBILLEQ
/// Type: TbilleqFn
/// Min args: 3
/// Max args: 3
/// Variadic: false
/// Signature: TBILLEQ(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for TbilleqFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "TBILLEQ"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // settlement
                ArgSchema::number_lenient_scalar(), // maturity
                ArgSchema::number_lenient_scalar(), // discount
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let settlement_serial = coerce_num(&args[0])?;
        let maturity_serial = coerce_num(&args[1])?;
        let discount = coerce_num(&args[2])?;

        if discount <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let system = ctx.date_system();
        let settlement = ExcelDay::from_serial(system, settlement_serial)?;
        let maturity = ExcelDay::from_serial(system, maturity_serial)?;

        if maturity <= settlement {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let dsm = maturity.days_since(settlement) as f64;
        if dsm > 365.0 || dsm <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let result = if dsm <= 182.0 {
            365.0 * discount / (360.0 - discount * dsm)
        } else {
            // Coupon-equivalent yield for long-dated T-bills (> 182 days)
            // Microsoft formula: (-2a + 2*sqrt(a^2 - (2a-1)*(1 - 1/p))) / (2a-1)
            // where a = DSM/365 and p = price as fraction of par
            let price_frac = 1.0 - discount * dsm / 360.0;
            let a = dsm / 365.0;
            let inner = a * a - (2.0 * a - 1.0) * (1.0 - 1.0 / price_frac);
            if inner < 0.0 {
                return Ok(CalcValue::Scalar(
                    LiteralValue::Error(ExcelError::new_num()),
                ));
            }
            (-2.0 * a + 2.0 * inner.sqrt()) / (2.0 * a - 1.0)
        };

        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

/// Returns price per $100 face value for a US Treasury bill.
///
/// `TBILLPRICE` computes the dollar price from a discount rate using
/// `price = 100 * (1 - discount * DSM / 360)`.
///
/// # Remarks
/// - Date inputs are spreadsheet serial dates; `maturity` must be after `settlement`.
/// - The T-bill must mature within one year of settlement (DSM <= 365).
/// - `discount` is a decimal discount rate; must be positive.
/// - Returns `#NUM!` for invalid dates, non-positive discount, or DSM out of range.
///
/// # Examples
/// ```excel
/// =TBILLPRICE(DATE(2024,1,1), DATE(2024,4,1), 0.038)
/// ```
///
/// ```yaml,sandbox
/// title: "Price a 91-day T-bill"
/// formula: '=TBILLPRICE(DATE(2024,1,1), DATE(2024,4,1), 0.038)'
/// expected: 99.03944444444444
/// ```
///
/// ```yaml,docs
/// related:
///   - TBILLEQ
///   - TBILLYIELD
///   - PRICE
/// faq:
///   - q: "What does TBILLPRICE quote?"
///     a: "The result is the dollar price per 100 of face value, following Excel's Treasury-bill convention."
/// ```
#[derive(Debug)]
pub struct TbillpriceFn;

/// [formualizer-docgen:schema:start]
/// Name: TBILLPRICE
/// Type: TbillpriceFn
/// Min args: 3
/// Max args: 3
/// Variadic: false
/// Signature: TBILLPRICE(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for TbillpriceFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "TBILLPRICE"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // settlement
                ArgSchema::number_lenient_scalar(), // maturity
                ArgSchema::number_lenient_scalar(), // discount
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let settlement_serial = coerce_num(&args[0])?;
        let maturity_serial = coerce_num(&args[1])?;
        let discount = coerce_num(&args[2])?;

        if discount <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let system = ctx.date_system();
        let settlement = ExcelDay::from_serial(system, settlement_serial)?;
        let maturity = ExcelDay::from_serial(system, maturity_serial)?;

        if maturity <= settlement {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let dsm = maturity.days_since(settlement) as f64;
        if dsm > 365.0 || dsm <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let price = 100.0 * (1.0 - discount * dsm / 360.0);
        Ok(CalcValue::Scalar(LiteralValue::Number(price)))
    }
}

/// Returns the yield for a US Treasury bill.
///
/// `TBILLYIELD` computes the discount-rate yield from a T-bill's price using
/// `yield = (100 - price) / price * (360 / DSM)`.
///
/// # Remarks
/// - Date inputs are spreadsheet serial dates; `maturity` must be after `settlement`.
/// - The T-bill must mature within one year of settlement (DSM <= 365).
/// - `price` is the dollar price per $100 face value; must be positive.
/// - Returns `#NUM!` for invalid dates, non-positive price, or DSM out of range.
///
/// # Examples
/// ```excel
/// =TBILLYIELD(DATE(2024,1,1), DATE(2024,4,1), 98.5)
/// ```
///
/// ```yaml,sandbox
/// title: "Yield from quoted T-bill price"
/// formula: '=TBILLYIELD(DATE(2024,1,1), DATE(2024,4,1), 98.5)'
/// expected: 0.060244324203715074
/// ```
///
/// ```yaml,docs
/// related:
///   - TBILLPRICE
///   - TBILLEQ
///   - YIELD
/// faq:
///   - q: "Is TBILLYIELD the same as bond-equivalent yield?"
///     a: "No. TBILLYIELD gives the bill's discount-rate yield, while TBILLEQ converts that pricing into a bond-equivalent yield."
/// ```
#[derive(Debug)]
pub struct TbillyieldFn;

/// [formualizer-docgen:schema:start]
/// Name: TBILLYIELD
/// Type: TbillyieldFn
/// Min args: 3
/// Max args: 3
/// Variadic: false
/// Signature: TBILLYIELD(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for TbillyieldFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "TBILLYIELD"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![
                ArgSchema::number_lenient_scalar(), // settlement
                ArgSchema::number_lenient_scalar(), // maturity
                ArgSchema::number_lenient_scalar(), // price
            ]
        });
        &SCHEMA[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let settlement_serial = coerce_num(&args[0])?;
        let maturity_serial = coerce_num(&args[1])?;
        let price = coerce_num(&args[2])?;

        if price <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let system = ctx.date_system();
        let settlement = ExcelDay::from_serial(system, settlement_serial)?;
        let maturity = ExcelDay::from_serial(system, maturity_serial)?;

        if maturity <= settlement {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let dsm = maturity.days_since(settlement) as f64;
        if dsm > 365.0 || dsm <= 0.0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let yld = (100.0 - price) / price * (360.0 / dsm);
        Ok(CalcValue::Scalar(LiteralValue::Number(yld)))
    }
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(AccrintFn));
    crate::function_registry::register_builtin(Arc::new(AccrintmFn));
    crate::function_registry::register_builtin(Arc::new(PriceFn));
    crate::function_registry::register_builtin(Arc::new(YieldFn));
    crate::function_registry::register_builtin(Arc::new(TbilleqFn));
    crate::function_registry::register_builtin(Arc::new(TbillpriceFn));
    crate::function_registry::register_builtin(Arc::new(TbillyieldFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    fn date(year: i32, month: u32, day: u32) -> ExcelDay {
        ExcelDay { year, month, day }
    }

    #[test]
    fn year_fraction_actual_actual_prorates_cross_year_ranges() {
        let start = date(2023, 12, 1);
        let end = date(2024, 3, 1);
        let expected = 31.0 / 365.0 + 60.0 / 366.0;
        let actual = year_fraction(&start, &end, DayCountBasis::ActualActual);
        assert!(
            (actual - expected).abs() < 1e-12,
            "expected {expected}, got {actual}"
        );
    }

    #[test]
    fn year_fraction_actual_actual_is_sign_symmetric() {
        let start = date(2023, 12, 1);
        let end = date(2024, 3, 1);
        let forward = year_fraction(&start, &end, DayCountBasis::ActualActual);
        let backward = year_fraction(&end, &start, DayCountBasis::ActualActual);
        assert!((forward + backward).abs() < 1e-12);
    }

    fn eval_bond_formula(system: crate::engine::DateSystem, formula: &str) -> LiteralValue {
        use crate::engine::{Engine, EvalConfig};
        use crate::interpreter::Interpreter;
        use crate::test_workbook::TestWorkbook;
        use formualizer_parse::parser::parse;

        crate::builtins::load_builtins();
        let wb = TestWorkbook::new();
        let engine = Engine::new(wb, EvalConfig::default().with_date_system(system));
        let interpreter = Interpreter::new(&engine, "Sheet1");
        interpreter
            .evaluate_ast(&parse(formula).expect("formula should parse"))
            .expect("formula should evaluate")
            .into_literal()
    }

    /// Bond day counts depend on the calendar dates the serials denote, so the
    /// same issue/settlement pair must accrue identically in both date systems.
    #[test]
    fn accrintm_follows_workbook_date_system_1900_and_1904() {
        use crate::engine::DateSystem;
        use formualizer_common::date_to_serial_for;

        // Dates in 1904 are deliberate. Actual/360 accrual depends only on the
        // *difference* between the two dates, which is epoch-invariant, so a
        // modern date pair cannot detect a misread date system at all. Anchored
        // at the 1904 epoch the settlement serials are small, and reading them
        // as 1900 serials lands on entirely different calendar dates -- which is
        // exactly the confusion this test exists to catch.
        let issue = NaiveDate::from_ymd_opt(1904, 1, 1).unwrap();
        let settlement = NaiveDate::from_ymd_opt(1904, 7, 1).unwrap();
        // Actual/360 over 182 days: 1000 * 0.1 * 182 / 360.
        let expected = 1000.0 * 0.1 * 182.0 / 360.0;

        for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
            let i = date_to_serial_for(system, &issue);
            let s = date_to_serial_for(system, &settlement);
            match eval_bond_formula(system, &format!("=ACCRINTM({i},{s},0.1,1000,2)")) {
                LiteralValue::Number(n) => assert!(
                    (n - expected).abs() < 1e-9,
                    "ACCRINTM under {system:?}: expected {expected}, got {n}"
                ),
                other => panic!("expected numeric ACCRINTM under {system:?}, got {other:?}"),
            }
        }
    }

    fn assert_error(formula: &str, kind: formualizer_common::ExcelErrorKind) {
        match eval_bond_formula(crate::engine::DateSystem::Excel1900, formula) {
            LiteralValue::Error(e) => assert_eq!(e.kind, kind, "{formula}"),
            other => panic!("{formula}: expected {kind:?}, got {other:?}"),
        }
    }

    fn assert_number(formula: &str, expected: f64) {
        match eval_bond_formula(crate::engine::DateSystem::Excel1900, formula) {
            LiteralValue::Number(n) => {
                assert!((n - expected).abs() < 1e-7, "{formula}: {n} != {expected}");
            }
            other => panic!("{formula}: expected {expected}, got {other:?}"),
        }
    }

    /// A price that is not finite is `#NUM!`, whether the coupon payments sum
    /// to `inf - inf` or the single remaining payment overflows.
    #[test]
    fn price_overflow_is_num_error() {
        use formualizer_common::ExcelErrorKind::Num;
        for formula in [
            "=PRICE(39493,42689,1E308,0.065,100,2)",
            "=PRICE(39493,42689,1E307,0.065,100,2,1)",
            "=PRICE(42600,42689,1E306,0.05,1.7E308,2)",
        ] {
            assert_error(formula, Num);
        }
        // Large but representable inputs still price.
        assert_number("=PRICE(39493,42689,0.05,1E308,100,2)", -1.25);
    }

    /// Prices from Excel. From a coupon on 28 February 2007 to 31 October it
    /// counts 241 days with basis 0, not 240.
    #[test]
    fn price_counts_days_from_the_end_of_february_like_excel() {
        assert_number(
            "=PRICE(DATE(2007,10,31),DATE(2008,2,29),0.07,0.03,130,1,0)",
            130.968645882,
        );
        assert_number(
            "=PRICE(DATE(2004,3,31),DATE(2008,2,29),0.1,0.03,100,1,0)",
            125.4797494,
        );
    }

    #[test]
    fn yield_when_solver_does_not_converge_is_num_error() {
        use formualizer_common::ExcelErrorKind::Num;
        for formula in [
            "=YIELD(39493,42689,1E308,95,100,2)",
            "=YIELD(39493,42689,0.05,1E308,100,2)",
            "=YIELD(39493,42689,0.05,95,1E308,2)",
        ] {
            assert_error(formula, Num);
        }
    }

    #[test]
    fn price_and_yield_take_at_most_an_optional_basis() {
        use formualizer_common::ExcelErrorKind::Value;
        assert_number("=PRICE(39493,42689,0.0575,0.065,100,2)", 95.04287439939);
        assert_number("=PRICE(39493,42689,0.0575,0.065,100,2,0)", 95.04287439939);
        assert_number("=YIELD(39493,42689,0.0575,95.04287,100,2)", 0.0650000069);
        assert_number("=YIELD(39493,42689,0.0575,95.04287,100,2,0)", 0.0650000069);
        assert_error("=PRICE(39493,42689,0.0575,0.065,100,2,0,0)", Value);
        assert_error("=YIELD(39493,42689,0.0575,95.04287,100,2,0,0)", Value);
    }

    fn num(system: crate::engine::DateSystem, formula: &str) -> f64 {
        match eval_bond_formula(system, formula) {
            LiteralValue::Number(n) => n,
            other => panic!("{formula} under {system:?}: expected a number, got {other:?}"),
        }
    }

    fn assert_numbers(cases: &[(crate::engine::DateSystem, &str, f64)]) {
        for &(system, formula, expected) in cases {
            let actual = num(system, formula);
            assert!(
                (actual - expected).abs() < 1e-9,
                "{formula} under {system:?}: expected {expected}, got {actual}"
            );
        }
    }

    /// Serials 59, 60 and 61 of the 1900 date system are 1900-02-28, the
    /// fictitious 1900-02-29 and 1900-03-01.
    #[test]
    fn tbill_days_to_maturity_count_the_phantom_1900_leap_day() {
        use crate::engine::DateSystem::{Excel1900, Excel1904};
        assert_numbers(&[
            (Excel1900, "=TBILLPRICE(59,60,0.09)", 99.975),
            (Excel1900, "=TBILLPRICE(60,61,0.09)", 99.975),
            (Excel1900, "=TBILLPRICE(59,61,0.09)", 99.95),
            (Excel1900, "=TBILLYIELD(59,61,99)", 180.0 / 99.0),
            (
                Excel1900,
                "=TBILLEQ(1,61,0.09)",
                365.0 * 0.09 / (360.0 - 0.09 * 60.0),
            ),
            // Controls: spans that miss serial 60, and the 1904 date system.
            (Excel1900, "=TBILLPRICE(58,59,0.09)", 99.975),
            (
                Excel1900,
                "=TBILLPRICE(DATE(2008,3,31),DATE(2008,6,1),0.09)",
                98.45,
            ),
            (Excel1904, "=TBILLPRICE(59,61,0.09)", 99.95),
        ]);
        let same_day = eval_bond_formula(Excel1900, "=TBILLPRICE(60,60.5,0.09)");
        assert!(
            matches!(&same_day, LiteralValue::Error(e) if *e == ExcelError::new_num()),
            "{same_day:?}"
        );
    }

    #[test]
    fn bond_day_counts_include_the_phantom_1900_leap_day() {
        use crate::engine::DateSystem::{Excel1900, Excel1904};
        assert_numbers(&[
            (
                Excel1900,
                "=ACCRINTM(59,61,0.1,1000,0)",
                100.0 * 3.0 / 360.0,
            ),
            (Excel1900, "=ACCRINTM(59,60,0.1,1000,0)", 100.0 / 360.0),
            (Excel1900, "=ACCRINTM(60,61,0.1,1000,0)", 100.0 / 360.0),
            (
                Excel1900,
                "=ACCRINTM(59,61,0.1,1000,1)",
                100.0 * 2.0 / 366.0,
            ),
            (
                Excel1900,
                "=ACCRINTM(59,61,0.1,1000,2)",
                100.0 * 2.0 / 360.0,
            ),
            (
                Excel1900,
                "=ACCRINTM(59,61,0.1,1000,3)",
                100.0 * 2.0 / 365.0,
            ),
            (
                Excel1900,
                "=ACCRINTM(59,61,0.1,1000,4)",
                100.0 * 3.0 / 360.0,
            ),
            // Coupon period 1900-02-03 (34) to 1900-08-03 (216) is 182 days.
            (
                Excel1900,
                "=ACCRINT(34,216,61,0.1,1000,2,1)",
                50.0 * 27.0 / 182.0,
            ),
            // Controls: spans that miss serial 60, and the 1904 date system.
            (
                Excel1900,
                "=ACCRINTM(1,59,0.1,1000,3)",
                100.0 * 58.0 / 365.0,
            ),
            (
                Excel1900,
                "=ACCRINTM(61,91,0.1,1000,3)",
                100.0 * 30.0 / 365.0,
            ),
            (
                Excel1904,
                "=ACCRINTM(59,61,0.1,1000,3)",
                100.0 * 2.0 / 365.0,
            ),
        ]);
    }

    /// With its phantom leap day, Excel's calendar for 1900 to 1907 has the
    /// year lengths of 2024 to 2031, so a security moved by those 124 years
    /// has the same price, yield and accrued interest.
    #[test]
    fn bonds_over_the_phantom_leap_day_match_the_same_bonds_in_2024() {
        use crate::engine::DateSystem::Excel1900;
        // DATE(2024,1,1) is 45292, the counterpart of serial 1.
        const SHIFT: i32 = 45_291;
        // Maturities: 1900-08-31 (its semiannual and quarterly schedules have
        // a coupon on the last day of February), 1901-02-03 and 1902-02-28.
        for (settlement, maturity) in [
            (1, 244),
            (59, 244),
            (60, 244),
            (61, 244),
            (59, 400),
            (60, 400),
            (61, 400),
            (40, 790),
            (60, 790),
        ] {
            for basis in 0..=4 {
                let check = |formula: &dyn Fn(i32) -> String| {
                    let (early, late) = (formula(0), formula(SHIFT));
                    let (a, b) = (num(Excel1900, &early), num(Excel1900, &late));
                    assert!((a - b).abs() < 1e-9, "{early} is {a}, {late} is {b}");
                };
                check(&|d| {
                    format!(
                        "=ACCRINTM({},{},0.1,1000,{basis})",
                        settlement + d,
                        maturity + d
                    )
                });
                for frequency in [1, 2, 4] {
                    check(&|d| {
                        format!(
                            "=PRICE({},{},0.05,0.06,100,{frequency},{basis})",
                            settlement + d,
                            maturity + d
                        )
                    });
                    check(&|d| {
                        format!(
                            "=YIELD({},{},0.05,98,100,{frequency},{basis})",
                            settlement + d,
                            maturity + d
                        )
                    });
                    check(&|d| {
                        format!(
                            "=ACCRINT({},{},{},0.05,1000,{frequency},{basis})",
                            settlement + d,
                            maturity + d,
                            maturity + d - 100
                        )
                    });
                }
            }
        }
    }

    #[test]
    fn excel_dates_are_as_far_apart_as_their_serials() {
        use crate::engine::DateSystem;
        for system in [DateSystem::Excel1900, DateSystem::Excel1904] {
            let first = ExcelDay::from_serial(system, 0.0).unwrap();
            let last = formualizer_common::max_excel_serial_for(system) as i64;
            for serial in (0..=150_000).chain([last]) {
                let date = ExcelDay::from_serial(system, serial as f64).unwrap();
                assert_eq!(date.days_since(first), serial, "{date:?} under {system:?}");
            }
        }
    }

    #[test]
    fn month_end_coupons_follow_the_workbook_calendar() {
        use crate::engine::DateSystem::{Excel1900, Excel1904};
        // August 31 anchors a February month-end coupon. In 1904 the
        // leap day is serial 59, one day earlier than in the 1900 system.
        for (system, august, february) in [(Excel1900, 244.0, 60.0), (Excel1904, 243.0, 59.0)] {
            let anchor = ExcelDay::from_serial(system, august).unwrap();
            let coupon = ExcelDay::from_serial(system, february).unwrap();
            assert_eq!(coupon_date(anchor, -6), coupon);
            assert_eq!(coupon_date(coupon, 6), anchor);
            let before = ExcelDay::from_serial(system, february - 1.0).unwrap();
            assert_eq!(coupon_date(before, 6).day, 28);
            assert_eq!(coupon_period_index(before, anchor, 6), 2);
            assert_eq!(coupon_period_index(coupon, anchor, 6), 1);
        }
    }
}
