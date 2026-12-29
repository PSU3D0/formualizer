//! Coupon schedule functions: COUPPCD, COUPNCD, COUPNUM, COUPDAYS, COUPDAYBS, COUPDAYSNC

use super::bonds::{DayCountBasis, coupon_date, coupon_period_index, days_between, period_days};
use crate::args::ArgSchema;
use crate::builtins::datetime::excel_day::ExcelDay;
use crate::coercion::{to_number_lenient, to_serial_lenient};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ExcelError, LiteralValue};
use formualizer_macros::func_caps;
use std::sync::LazyLock;

/// The coupon period that holds the settlement date.
struct CouponPeriod {
    settlement: ExcelDay,
    maturity: ExcelDay,
    /// The last coupon on or before the settlement.
    previous: ExcelDay,
    /// The first coupon after the settlement.
    next: ExcelDay,
    /// Coupons after the settlement, the one at maturity included.
    remaining: i32,
    frequency: i32,
    basis: DayCountBasis,
}

impl CouponPeriod {
    fn from_args<'b>(
        args: &[ArgumentHandle<'_, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<Self, ExcelError> {
        let system = ctx.date_system();
        let date = |arg: &ArgumentHandle| -> Result<ExcelDay, ExcelError> {
            let serial = to_serial_lenient(&arg.value()?.into_literal(), system)?;
            ExcelDay::from_serial(system, serial)
        };
        let integer = |arg: &ArgumentHandle| -> Result<i32, ExcelError> {
            Ok(to_number_lenient(&arg.value()?.into_literal())?.trunc() as i32)
        };

        let settlement = date(&args[0])?;
        let maturity = date(&args[1])?;
        let frequency = integer(&args[2])?;
        let basis = DayCountBasis::from_int(args.get(3).map_or(Ok(0), integer)?)?;
        if !matches!(frequency, 1 | 2 | 4) || maturity <= settlement {
            return Err(ExcelError::new_num());
        }

        let months = 12 / frequency;
        let remaining = coupon_period_index(settlement, maturity, months);
        Ok(Self {
            settlement,
            maturity,
            previous: coupon_date(maturity, -remaining * months),
            next: coupon_date(maturity, -(remaining - 1) * months),
            remaining,
            frequency,
            basis,
        })
    }
}

/// Days of the coupon period in `COUPDAYS` with basis 1.
///
/// Excel does not take the dates of `COUPPCD` and `COUPNCD` here. It steps back
/// from the maturity one coupon at a time, so a short month on the way changes
/// the day for good: 31 August, 28 February, 28 August. The period is that of a
/// bond that matures on the last of these dates after the settlement.
fn actual_period_days(settlement: ExcelDay, maturity: ExcelDay, months: i32) -> f64 {
    let mut last = maturity;
    loop {
        let earlier = last.shift_months(-months, false);
        if earlier <= settlement {
            break;
        }
        last = earlier;
    }
    let remaining = coupon_period_index(settlement, last, months);
    let next = coupon_date(last, -(remaining - 1) * months);
    next.days_since(coupon_date(last, -remaining * months)) as f64
}

/// Days of a whole coupon period in the US 30/360 count. Excel counts the last
/// day of February and a 31st as the 30th in both dates here, whatever the
/// other date is.
fn whole_period_days_30_360_us(start: &ExcelDay, end: &ExcelDay) -> i32 {
    let day = |date: &ExcelDay| {
        if date.is_last_of_february() {
            30
        } else {
            date.day.min(30) as i32
        }
    };
    (end.year - start.year) * 360 + (end.month as i32 - start.month as i32) * 30 + day(end)
        - day(start)
}

fn coupon_arg_schema() -> &'static [ArgSchema] {
    static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
        vec![
            ArgSchema::date_serial_scalar(),    // settlement
            ArgSchema::date_serial_scalar(),    // maturity
            ArgSchema::number_lenient_scalar(), // frequency
            ArgSchema::number_lenient_scalar(), // basis (optional)
        ]
    });
    &SCHEMA[..]
}

fn eval_coupon<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
    value: impl FnOnce(&CouponPeriod) -> Result<f64, ExcelError>,
) -> Result<CalcValue<'b>, ExcelError> {
    let period = CouponPeriod::from_args(args, ctx)?;
    Ok(CalcValue::Scalar(LiteralValue::Number(value(&period)?)))
}

/// Returns the last coupon date on or before the settlement date.
///
/// # Remarks
/// - The result is a date serial in the workbook's date system. Format the cell as a date to read it.
/// - A settlement on a coupon date returns that date.
/// - A date can be a serial, a date value or date text such as `"2024-03-01"`. `maturity` must be after `settlement`.
/// - `frequency` must be `1` (annual), `2` (semiannual) or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Coupon before 25 January 2011 for a bond that matures on 15 November"
/// formula: "=COUPPCD(DATE(2011,1,25), DATE(2011,11,15), 2, 1)"
/// expected: 40497
/// ```
///
/// ```yaml,sandbox
/// title: "The day comes from the maturity, also after a short month"
/// formula: "=COUPPCD(DATE(2027,3,1), DATE(2030,8,30), 2)"
/// expected: 46446
/// ```
///
/// ```yaml,docs
/// related:
///   - COUPNCD
///   - COUPDAYBS
///   - PRICE
/// faq:
///   - q: "Which day does a coupon have in a short month?"
///     a: "The last one. A bond that matures on 30 August pays on 28 or 29 February."
///   - q: "Which inputs return `#NUM!`?"
///     a: "A `maturity` that is not after `settlement`, another `frequency` than `1`, `2` or `4` and a `basis` outside `0` to `4`."
/// ```
#[derive(Debug)]
pub struct CouppcdFn;

/// [formualizer-docgen:schema:start]
/// Name: COUPPCD
/// Type: CouppcdFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: COUPPCD(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for CouppcdFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "COUPPCD"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        coupon_arg_schema()
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_coupon(args, ctx, |period| {
            period.previous.to_serial(ctx.date_system())
        })
    }
}

/// Returns the first coupon date after the settlement date.
///
/// # Remarks
/// - The result is a date serial in the workbook's date system. Format the cell as a date to read it.
/// - A settlement on a coupon date returns the date after it.
/// - A date can be a serial, a date value or date text such as `"2024-03-01"`. `maturity` must be after `settlement`.
/// - `frequency` must be `1` (annual), `2` (semiannual) or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Coupon after 25 January 2011 for a bond that matures on 15 November"
/// formula: "=COUPNCD(DATE(2011,1,25), DATE(2011,11,15), 2, 1)"
/// expected: 40678
/// ```
///
/// ```yaml,sandbox
/// title: "A bond that matures on the last day of a month always pays on the last day"
/// formula: "=COUPNCD(DATE(2028,3,15), DATE(2030,2,28), 2)"
/// expected: 46996
/// ```
///
/// ```yaml,docs
/// related:
///   - COUPPCD
///   - COUPDAYSNC
///   - PRICE
/// faq:
///   - q: "What is the next coupon after the last one?"
///     a: "The maturity date itself, because the last coupon is paid with the redemption."
///   - q: "Which inputs return `#NUM!`?"
///     a: "A `maturity` that is not after `settlement`, another `frequency` than `1`, `2` or `4` and a `basis` outside `0` to `4`."
/// ```
#[derive(Debug)]
pub struct CoupncdFn;

/// [formualizer-docgen:schema:start]
/// Name: COUPNCD
/// Type: CoupncdFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: COUPNCD(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for CoupncdFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "COUPNCD"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        coupon_arg_schema()
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_coupon(args, ctx, |period| period.next.to_serial(ctx.date_system()))
    }
}

/// Returns how many coupons are still to come between settlement and maturity.
///
/// # Remarks
/// - The coupon at maturity counts. One on the settlement date does not.
/// - A date can be a serial, a date value or date text such as `"2024-03-01"`. `maturity` must be after `settlement`.
/// - `frequency` must be `1` (annual), `2` (semiannual) or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Coupons of a semiannual bond over almost two years"
/// formula: "=COUPNUM(DATE(2007,1,25), DATE(2008,11,15), 2, 1)"
/// expected: 4
/// ```
///
/// ```yaml,sandbox
/// title: "Quarterly coupons over the same time"
/// formula: "=COUPNUM(DATE(2007,1,25), DATE(2008,11,15), 4, 1)"
/// expected: 8
/// ```
///
/// ```yaml,docs
/// related:
///   - COUPPCD
///   - COUPNCD
///   - PRICE
/// faq:
///   - q: "Does the basis change the number of coupons?"
///     a: "No. It is checked but only the dates and the frequency count."
///   - q: "Which inputs return `#NUM!`?"
///     a: "A `maturity` that is not after `settlement`, another `frequency` than `1`, `2` or `4` and a `basis` outside `0` to `4`."
/// ```
#[derive(Debug)]
pub struct CoupnumFn;

/// [formualizer-docgen:schema:start]
/// Name: COUPNUM
/// Type: CoupnumFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: COUPNUM(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for CoupnumFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "COUPNUM"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        coupon_arg_schema()
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_coupon(args, ctx, |period| Ok(f64::from(period.remaining)))
    }
}

/// Returns the number of days in the coupon period that holds the settlement date.
///
/// # Remarks
/// - Only basis `1` counts the actual days between the two coupons. The others divide a year of 360 or 365 days by the frequency, which can give half a day.
/// - For a bond that matures on the 29th, 30th or 31st, basis `1` can be a few days off the difference between `COUPNCD` and `COUPPCD`. Excel has the same difference.
/// - A date can be a serial, a date value or date text such as `"2024-03-01"`. `maturity` must be after `settlement`.
/// - `frequency` must be `1` (annual), `2` (semiannual) or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Actual days between the coupons in November and May"
/// formula: "=COUPDAYS(DATE(2011,1,25), DATE(2011,11,15), 2, 1)"
/// expected: 181
/// ```
///
/// ```yaml,sandbox
/// title: "Half a year of 365 days"
/// formula: "=COUPDAYS(DATE(2011,1,25), DATE(2011,11,15), 2, 3)"
/// expected: 182.5
/// ```
///
/// ```yaml,docs
/// related:
///   - COUPDAYBS
///   - COUPDAYSNC
///   - PRICE
/// faq:
///   - q: "Why can the result have a fraction?"
///     a: "With basis `3` a semiannual period is half of 365 days and a quarterly one is 91.25 days."
///   - q: "Which inputs return `#NUM!`?"
///     a: "A `maturity` that is not after `settlement`, another `frequency` than `1`, `2` or `4` and a `basis` outside `0` to `4`."
/// ```
#[derive(Debug)]
pub struct CoupdaysFn;

/// [formualizer-docgen:schema:start]
/// Name: COUPDAYS
/// Type: CoupdaysFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: COUPDAYS(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for CoupdaysFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "COUPDAYS"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        coupon_arg_schema()
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_coupon(args, ctx, |period| {
            Ok(match period.basis {
                DayCountBasis::ActualActual => {
                    actual_period_days(period.settlement, period.maturity, 12 / period.frequency)
                }
                basis => period_days(&period.previous, &period.next, period.frequency, basis),
            })
        })
    }
}

/// Returns the number of days from the last coupon to the settlement date.
///
/// # Remarks
/// - The result is `0` when the settlement is on a coupon date.
/// - A date can be a serial, a date value or date text such as `"2024-03-01"`. `maturity` must be after `settlement`.
/// - `frequency` must be `1` (annual), `2` (semiannual) or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Days since the coupon on 15 November 2010"
/// formula: "=COUPDAYBS(DATE(2011,1,25), DATE(2011,11,15), 2, 1)"
/// expected: 71
/// ```
///
/// ```yaml,sandbox
/// title: "The same days when every month has 30"
/// formula: "=COUPDAYBS(DATE(2011,1,25), DATE(2011,11,15), 2, 0)"
/// expected: 70
/// ```
///
/// ```yaml,docs
/// related:
///   - COUPDAYS
///   - COUPDAYSNC
///   - ACCRINT
/// faq:
///   - q: "What is it used for?"
///     a: "Divided by `COUPDAYS` it gives the part of the coupon that the seller has earned by the settlement."
///   - q: "Which inputs return `#NUM!`?"
///     a: "A `maturity` that is not after `settlement`, another `frequency` than `1`, `2` or `4` and a `basis` outside `0` to `4`."
/// ```
#[derive(Debug)]
pub struct CoupdaybsFn;

/// [formualizer-docgen:schema:start]
/// Name: COUPDAYBS
/// Type: CoupdaybsFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: COUPDAYBS(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for CoupdaybsFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "COUPDAYBS"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        coupon_arg_schema()
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_coupon(args, ctx, |period| {
            Ok(f64::from(days_between(
                &period.previous,
                &period.settlement,
                period.basis,
            )))
        })
    }
}

/// Returns the number of days from the settlement date to the next coupon.
///
/// # Remarks
/// - With basis `0` this is what is left of the coupon period after `COUPDAYBS`, as in Excel. The other codes count from the settlement date.
/// - A date can be a serial, a date value or date text such as `"2024-03-01"`. `maturity` must be after `settlement`.
/// - `frequency` must be `1` (annual), `2` (semiannual) or `4` (quarterly).
/// - `basis` codes: `0=US(NASD)30/360`, `1=Actual/Actual`, `2=Actual/360`, `3=Actual/365`, `4=European30/360`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Days until the coupon on 15 May 2011"
/// formula: "=COUPDAYSNC(DATE(2011,1,25), DATE(2011,11,15), 2, 1)"
/// expected: 110
/// ```
///
/// ```yaml,sandbox
/// title: "The same days when every month has 30"
/// formula: "=COUPDAYSNC(DATE(2011,1,25), DATE(2011,11,15), 2, 0)"
/// expected: 110
/// ```
///
/// ```yaml,docs
/// related:
///   - COUPDAYS
///   - COUPDAYBS
///   - COUPNCD
/// faq:
///   - q: "Do the days before and after the settlement always add up to `COUPDAYS`?"
///     a: "Not always. With basis `2` and `3` the days are actual ones but `COUPDAYS` comes from a year of 360 or 365 days."
///   - q: "Which inputs return `#NUM!`?"
///     a: "A `maturity` that is not after `settlement`, another `frequency` than `1`, `2` or `4` and a `basis` outside `0` to `4`."
/// ```
#[derive(Debug)]
pub struct CoupdaysncFn;

/// [formualizer-docgen:schema:start]
/// Name: COUPDAYSNC
/// Type: CoupdaysncFn
/// Min args: 3
/// Max args: variadic
/// Variadic: true
/// Signature: COUPDAYSNC(arg1: number@scalar, arg2: number@scalar, arg3: number@scalar, arg4...: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=DateTimeSerial,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for CoupdaysncFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "COUPDAYSNC"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        coupon_arg_schema()
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_coupon(args, ctx, |period| {
            Ok(match period.basis {
                // Excel takes the days before the settlement from the whole period here.
                DayCountBasis::UsNasd30360 => f64::from(
                    whole_period_days_30_360_us(&period.previous, &period.next)
                        - days_between(&period.previous, &period.settlement, period.basis),
                ),
                basis => f64::from(days_between(&period.settlement, &period.next, basis)),
            })
        })
    }
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(CouppcdFn));
    crate::function_registry::register_builtin(Arc::new(CoupncdFn));
    crate::function_registry::register_builtin(Arc::new(CoupnumFn));
    crate::function_registry::register_builtin(Arc::new(CoupdaysFn));
    crate::function_registry::register_builtin(Arc::new(CoupdaybsFn));
    crate::function_registry::register_builtin(Arc::new(CoupdaysncFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{DateSystem, Engine, EvalConfig};
    use crate::interpreter::Interpreter;
    use crate::test_workbook::TestWorkbook;
    use formualizer_common::ExcelErrorKind;
    use formualizer_parse::parser::parse;

    fn eval(system: DateSystem, formula: &str) -> LiteralValue {
        crate::builtins::load_builtins();
        let config = EvalConfig::default().with_date_system(system);
        let engine = Engine::new(TestWorkbook::new(), config);
        Interpreter::new(&engine, "Sheet1")
            .evaluate_ast(&parse(formula).expect("formula should parse"))
            .map_or_else(LiteralValue::Error, |value| value.into_literal())
    }

    fn assert_numbers(cases: &[(&str, f64)]) {
        for &(formula, expected) in cases {
            assert_eq!(
                eval(DateSystem::Excel1900, formula),
                LiteralValue::Number(expected),
                "{formula}"
            );
        }
    }

    #[test]
    fn documented_excel_examples() {
        assert_numbers(&[
            ("=COUPDAYBS(DATE(2011,1,25),DATE(2011,11,15),2,1)", 71.0),
            ("=COUPDAYS(DATE(2011,1,25),DATE(2011,11,15),2,1)", 181.0),
            ("=COUPDAYSNC(DATE(2011,1,25),DATE(2011,11,15),2,1)", 110.0),
            ("=COUPNCD(DATE(2011,1,25),DATE(2011,11,15),2,1)", 40_678.0),
            ("=COUPNUM(DATE(2007,1,25),DATE(2008,11,15),2,1)", 4.0),
            ("=COUPPCD(DATE(2011,1,25),DATE(2011,11,15),2,1)", 40_497.0),
        ]);
    }

    /// The expected values come from Excel, except those with a year after 2010.
    #[test]
    fn coupons_of_bonds_that_mature_late_in_a_month() {
        assert_numbers(&[
            ("=COUPPCD(DATE(2026,12,29),DATE(2030,8,30),2)", 46_264.0),
            ("=COUPNCD(DATE(2026,12,29),DATE(2030,8,30),2)", 46_446.0),
            ("=COUPNCD(DATE(2003,2,14),DATE(2008,2,29),1,1)", 37_680.0),
            ("=COUPPCD(DATE(1980,3,15),DATE(2000,2,28),1,2)", 29_279.0),
            ("=COUPNUM(DATE(2026,2,28),DATE(2028,2,29),1)", 2.0),
            ("=COUPNUM(DATE(2026,2,27),DATE(2028,2,29),1)", 3.0),
        ]);
    }

    /// Results from Excel.
    #[test]
    fn day_counts_at_the_end_of_february() {
        assert_numbers(&[
            ("=COUPDAYBS(DATE(1993,12,31),DATE(2000,2,28),1,0)", 301.0),
            ("=COUPDAYSNC(DATE(1993,12,31),DATE(2000,2,28),1,0)", 59.0),
            ("=COUPDAYSNC(DATE(1980,2,15),DATE(1994,1,31),1,0)", 345.0),
            ("=COUPDAYSNC(DATE(1980,2,15),DATE(2000,2,28),1,0)", 13.0),
            ("=COUPDAYBS(DATE(1993,2,28),DATE(2000,2,28),2,0)", 0.0),
            ("=COUPDAYBS(DATE(2007,10,31),DATE(2008,2,29),2,4)", 60.0),
            ("=COUPDAYSNC(DATE(1993,2,28),DATE(1994,1,31),4,4)", 62.0),
            ("=COUPDAYSNC(DATE(1980,2,15),DATE(2008,2,29),1,1)", 14.0),
        ]);
    }

    /// Results from Excel. The coupons around these settlements are 184 and 183
    /// days apart.
    #[test]
    fn days_of_the_period_when_the_day_changes_in_february() {
        assert_numbers(&[
            ("=COUPDAYS(DATE(2024,4,1),DATE(2026,8,31),2,1)", 182.0),
            ("=COUPDAYS(DATE(2024,1,15),DATE(2026,8,30),2,1)", 184.0),
            ("=COUPDAYS(DATE(2024,1,15),DATE(2026,8,30),2,0)", 180.0),
            ("=COUPDAYS(DATE(2024,1,15),DATE(2026,8,30),2,3)", 182.5),
        ]);
    }

    #[test]
    fn optional_basis_and_other_inputs() {
        assert_numbers(&[
            ("=COUPDAYS(DATE(2011,1,25),DATE(2011,11,15),2)", 180.0),
            ("=COUPDAYS(DATE(2011,1,25),DATE(2011,11,15),2,)", 180.0),
            ("=COUPDAYS(DATE(2011,1,25),DATE(2011,11,15),4,3)", 91.25),
            ("=COUPNUM(\"2007-01-25\",\"11/15/2008\",\"2\")", 4.0),
            (
                "=COUPNUM(DATE(2007,1,25)+0.9,DATE(2008,11,15)+0.1,2.9,1.9)",
                4.0,
            ),
            // A coupon on the settlement date is the last one, not the next one.
            ("=COUPPCD(DATE(2024,7,15),DATE(2027,1,15),2)", 45_488.0),
            ("=COUPNCD(DATE(2024,7,15),DATE(2027,1,15),2)", 45_672.0),
            ("=COUPNUM(DATE(2024,7,15),DATE(2027,1,15),2)", 5.0),
        ]);
    }

    #[test]
    fn invalid_inputs() {
        use ExcelErrorKind::{Na, Num, Value};
        for name in [
            "COUPPCD",
            "COUPNCD",
            "COUPNUM",
            "COUPDAYS",
            "COUPDAYBS",
            "COUPDAYSNC",
        ] {
            for (args, kind) in [
                ("DATE(2011,1,25),DATE(2011,11,15),3", Num),
                ("DATE(2011,1,25),DATE(2011,11,15),2,5", Num),
                ("DATE(2011,1,25),DATE(2011,11,15),2,-1", Num),
                ("DATE(2011,11,15),DATE(2011,11,15),2", Num),
                ("DATE(2011,11,16),DATE(2011,11,15),2", Num),
                ("\"soon\",DATE(2011,11,15),2", Value),
                ("DATE(2011,1,25),DATE(2011,11,15)", Value),
                ("DATE(2011,1,25),DATE(2011,11,15),2,0,0", Value),
                ("NA(),DATE(2011,11,15),2", Na),
            ] {
                let formula = format!("={name}({args})");
                match eval(DateSystem::Excel1900, &formula) {
                    LiteralValue::Error(error) => assert_eq!(error.kind, kind, "{formula}"),
                    other => panic!("{formula}: expected {kind:?}, got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn coupon_dates_follow_the_workbook_date_system() {
        for (system, settlement, maturity, next) in [
            (DateSystem::Excel1900, 40_568, 40_862, 40_678.0),
            (DateSystem::Excel1904, 39_106, 39_400, 39_216.0),
        ] {
            assert_eq!(
                eval(system, &format!("=COUPNCD({settlement},{maturity},2)")),
                LiteralValue::Number(next),
                "{system:?}"
            );
        }
    }
}
