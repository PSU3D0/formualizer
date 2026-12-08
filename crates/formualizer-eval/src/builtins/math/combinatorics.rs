use super::super::utils::{ARG_NUM_LENIENT_ONE, ARG_NUM_LENIENT_TWO, coerce_num};
use crate::args::{ArgSchema, ShapeKind};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ExcelError, LiteralValue};
use formualizer_macros::func_caps;

#[derive(Debug)]
pub struct FactFn;
/// Returns the factorial of a non-negative integer.
///
/// `FACT` truncates fractional inputs toward zero before computing the factorial.
///
/// # Remarks
/// - Non-numeric values that cannot be coerced return `#VALUE!`.
/// - Negative inputs return `#NUM!`.
/// - Results above `170!` overflow Excel-compatible limits and return `#NUM!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Basic factorial"
/// formula: "=FACT(5)"
/// expected: 120
/// ```
///
/// ```yaml,sandbox
/// title: "Fractional input is truncated"
/// formula: "=FACT(5.9)"
/// expected: 120
/// ```
///
/// ```yaml,sandbox
/// title: "Negative input returns numeric error"
/// formula: "=FACT(-1)"
/// expected: "#NUM!"
/// ```
///
/// ```yaml,docs
/// related:
///   - FACTDOUBLE
///   - GAMMALN
///   - COMBIN
/// faq:
///   - q: "Why does FACT(171) return #NUM!?"
///     a: "Excel-compatible factorial support is capped at 170!; larger values overflow and return #NUM!."
///   - q: "Does FACT round fractional inputs?"
///     a: "No. It truncates toward zero before computing the factorial."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: FACT
/// Type: FactFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: FACT(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for FactFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "FACT"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_NUM_LENIENT_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let v = args[0].value()?.into_literal();
        let n = match v {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };

        // Excel truncates to integer
        let n = n.trunc() as i64;

        if n < 0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // Factorial calculation (Excel supports up to 170!)
        if n > 170 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        let mut result = 1.0_f64;
        for i in 2..=(n as u64) {
            result *= i as f64;
        }

        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

const INTEGER_REDUCTION_LIMIT: u64 = 1 << 53;

static INTEGER_REDUCTION_SCHEMA: std::sync::LazyLock<[ArgSchema; 1]> =
    std::sync::LazyLock::new(|| {
        let mut schema = ArgSchema::any();
        schema.shape = ShapeKind::Range;
        [schema]
    });

fn gcd(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

fn lcm(a: u64, b: u64) -> Result<u64, ExcelError> {
    if a == 0 || b == 0 {
        return Ok(0);
    }
    (a / gcd(a, b))
        .checked_mul(b)
        .filter(|&result| result < INTEGER_REDUCTION_LIMIT)
        .ok_or_else(ExcelError::new_num)
}

fn integer_reduction<'b>(
    args: &[ArgumentHandle<'_, 'b>],
    ctx: &dyn FunctionContext<'b>,
    combine: impl Fn(u64, u64) -> Result<u64, ExcelError>,
) -> Result<CalcValue<'b>, ExcelError> {
    let mut result = None;
    let mut accumulate = |value: &LiteralValue, from_array: bool| {
        if from_array
            && matches!(
                value,
                LiteralValue::Empty | LiteralValue::Text(_) | LiteralValue::Boolean(_)
            )
        {
            return Ok(());
        }
        let number = coerce_num(value)?.trunc();
        if !(0.0..INTEGER_REDUCTION_LIMIT as f64).contains(&number) {
            return Err(ExcelError::new_num());
        }
        let number = number as u64;
        result = Some(match result {
            Some(previous) => combine(previous, number)?,
            None => number,
        });
        Ok(())
    };
    let token = ctx.cancellation_token();

    for arg in args {
        match arg.value()? {
            CalcValue::Range(range) => range.for_each_row(&mut |row| {
                crate::engine::cancel::checkpoint(token.as_ref(), row.len() as u64)?;
                row.iter().try_for_each(|value| accumulate(value, true))
            })?,
            CalcValue::Scalar(LiteralValue::Array(rows))
            | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
                for row in &rows {
                    crate::engine::cancel::checkpoint(token.as_ref(), row.len() as u64)?;
                    row.iter().try_for_each(|value| accumulate(value, true))?;
                }
            }
            scalar => accumulate(&scalar.into_literal(), false)?,
        }
    }
    Ok(CalcValue::Scalar(LiteralValue::Number(
        result.unwrap_or(0) as f64
    )))
}

#[derive(Debug)]
pub struct GcdFn;
/// Returns the greatest common divisor of integers supplied as values or ranges.
///
/// `GCD` truncates each argument toward zero before calculating the divisor.
///
/// # Remarks
/// - Inputs must be non-negative and less than `2^53` after truncation, or `#NUM!` is returned.
/// - Negative values return `#NUM!`.
/// - Any argument error propagates immediately.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Greatest common divisor of two numbers"
/// formula: "=GCD(24, 36)"
/// expected: 12
/// ```
///
/// ```yaml,sandbox
/// title: "Fractional arguments are truncated"
/// formula: "=GCD(18.9, 6)"
/// expected: 6
/// ```
///
/// ```yaml,sandbox
/// title: "Negative values are invalid"
/// formula: "=GCD(-2, 4)"
/// expected: "#NUM!"
/// ```
///
/// ```yaml,docs
/// related:
///   - LCM
///   - MOD
///   - QUOTIENT
/// faq:
///   - q: "What happens to decimal inputs in GCD?"
///     a: "Each argument is truncated toward zero before the divisor is computed."
///   - q: "When does GCD return #NUM!?"
///     a: "Negative values or values outside the supported bound return #NUM!."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: GCD
/// Type: GcdFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: GCD(arg1...: any@range)
/// Arg schema: arg1{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for GcdFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "GCD"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &INTEGER_REDUCTION_SCHEMA[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        integer_reduction(args, ctx, |a, b| Ok(gcd(a, b)))
    }
}

#[derive(Debug)]
pub struct LcmFn;

/// Returns the least common multiple of integers supplied as values or ranges.
///
/// `LCM` truncates fractional arguments toward zero and combines values iteratively.
///
/// # Remarks
/// - Excel returns #NUM! when the least common multiple reaches 2^53.
/// - Inputs must be non-negative and within the supported Excel-compatible range.
/// - If any input is `0`, the resulting least common multiple is `0`.
/// - Any argument error propagates immediately.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Least common multiple for two integers"
/// formula: "=LCM(4, 6)"
/// expected: 12
/// ```
///
/// ```yaml,sandbox
/// title: "Fractional values are truncated"
/// formula: "=LCM(6.8, 8.2)"
/// expected: 24
/// ```
///
/// ```yaml,sandbox
/// title: "Negative values return numeric error"
/// formula: "=LCM(-3, 6)"
/// expected: "#NUM!"
/// ```
///
/// ```yaml,docs
/// related:
///   - GCD
///   - MOD
///   - MROUND
/// faq:
///   - q: "Why does LCM return 0 when one argument is 0?"
///     a: "LCM is defined as 0 if any truncated input is 0 in this implementation."
///   - q: "Are fractional inputs accepted?"
///     a: "Yes, but they are truncated toward zero before the LCM calculation."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: LCM
/// Type: LcmFn
/// Min args: 1
/// Max args: variadic
/// Variadic: true
/// Signature: LCM(arg1...: any@range)
/// Arg schema: arg1{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for LcmFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "LCM"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn variadic(&self) -> bool {
        true
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &INTEGER_REDUCTION_SCHEMA[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        integer_reduction(args, ctx, lcm)
    }
}

#[derive(Debug)]
pub struct CombinFn;
/// Returns the number of combinations for selecting `k` items from `n`.
///
/// `COMBIN` evaluates `n` choose `k` using truncated integer inputs.
///
/// # Remarks
/// - Fractional inputs are truncated toward zero before evaluation.
/// - If `n < 0`, `k < 0`, or `k > n`, the function returns `#NUM!`.
/// - Argument errors propagate directly.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Basic combinations"
/// formula: "=COMBIN(5, 2)"
/// expected: 10
/// ```
///
/// ```yaml,sandbox
/// title: "Fractional arguments are truncated"
/// formula: "=COMBIN(6.9, 3.2)"
/// expected: 20
/// ```
///
/// ```yaml,sandbox
/// title: "Invalid k returns numeric error"
/// formula: "=COMBIN(3, 5)"
/// expected: "#NUM!"
/// ```
///
/// ```yaml,docs
/// related:
///   - COMBINA
///   - PERMUT
///   - FACT
/// faq:
///   - q: "When does COMBIN return #NUM!?"
///     a: "It returns #NUM! if n or k is negative, or if k is greater than n after truncation."
///   - q: "Can COMBIN take non-integer values?"
///     a: "Yes, but both inputs are truncated toward zero before evaluation."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: COMBIN
/// Type: CombinFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: COMBIN(arg1: number@scalar, arg2: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for CombinFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "COMBIN"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_NUM_LENIENT_TWO[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Check minimum required arguments
        if args.len() < 2 {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let n_val = args[0].value()?.into_literal();
        let k_val = args[1].value()?.into_literal();

        let n = match n_val {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };
        let k = match k_val {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };

        let n = n.trunc() as i64;
        let k = k.trunc() as i64;

        if n < 0 || k < 0 || k > n {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // Calculate C(n, k) = n! / (k! * (n-k)!)
        // Use the more efficient formula: C(n, k) = product of (n-i)/(i+1) for i in 0..k
        let k = k.min(n - k) as u64; // Use symmetry for efficiency
        let n = n as u64;

        // After step i the product is C(n, i + 1) >= 2^(i + 1) (k <= n / 2),
        // so it leaves the f64 range within about 1,025 steps: stop there.
        let mut result = 1.0_f64;
        for i in 0..k {
            result = result * (n - i) as f64 / (i + 1) as f64;
            if !result.is_finite() {
                return Ok(CalcValue::Scalar(
                    LiteralValue::Error(ExcelError::new_num()),
                ));
            }
        }

        Ok(CalcValue::Scalar(LiteralValue::Number(result.round())))
    }
}

#[derive(Debug)]
pub struct PermutFn;
/// Returns the number of permutations for selecting and ordering `k` items from `n`.
///
/// `PERMUT` computes `n!/(n-k)!` after truncating both inputs toward zero.
///
/// # Remarks
/// - Fractional inputs are truncated to integers.
/// - If `n < 0`, `k < 0`, or `k > n`, the function returns `#NUM!`.
/// - Argument errors propagate directly.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Basic permutations"
/// formula: "=PERMUT(5, 2)"
/// expected: 20
/// ```
///
/// ```yaml,sandbox
/// title: "Fractional arguments are truncated"
/// formula: "=PERMUT(7.9, 3.1)"
/// expected: 210
/// ```
///
/// ```yaml,sandbox
/// title: "Out-of-range k returns numeric error"
/// formula: "=PERMUT(4, 6)"
/// expected: "#NUM!"
/// ```
///
/// ```yaml,docs
/// related:
///   - COMBIN
///   - FACT
///   - MULTINOMIAL
/// faq:
///   - q: "Why does PERMUT fail when k is larger than n?"
///     a: "Permutations require choosing at most n items, so k > n returns #NUM!."
///   - q: "How are decimal inputs handled?"
///     a: "PERMUT truncates n and k toward zero before computing n!/(n-k)!."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: PERMUT
/// Type: PermutFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: PERMUT(arg1: number@scalar, arg2: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for PermutFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "PERMUT"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_NUM_LENIENT_TWO[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Check minimum required arguments
        if args.len() < 2 {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }

        let n_val = args[0].value()?.into_literal();
        let k_val = args[1].value()?.into_literal();

        let n = match n_val {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };
        let k = match k_val {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };

        let n = n.trunc() as i64;
        let k = k.trunc() as i64;

        if n < 0 || k < 0 || k > n {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }

        // P(n, k) = n! / (n-k)! = n * (n-1) * ... * (n-k+1)
        // The product of k distinct positive integers is at least k!, so it
        // leaves the f64 range within 171 steps: stop there.
        let mut result = 1.0_f64;
        for i in 0..k {
            result *= (n - i) as f64;
            if !result.is_finite() {
                return Ok(CalcValue::Scalar(
                    LiteralValue::Error(ExcelError::new_num()),
                ));
            }
        }

        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

#[derive(Debug)]
pub struct FactDoubleFn;
/// Returns the double factorial of a number.
///
/// # Examples
///
/// ```excel
/// =FACTDOUBLE(7)
/// ```
///
/// ```yaml,sandbox
/// title: "Odd double factorial"
/// formula: '=FACTDOUBLE(7)'
/// expected: 105
/// ```
///
/// ```yaml,docs
/// related:
///   - FACT
///   - COMBIN
/// faq:
///   - q: "What does FACTDOUBLE do with 0 or -1?"
///     a: "It returns 1, matching spreadsheet double-factorial conventions."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: FACTDOUBLE
/// Type: FactDoubleFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: FACTDOUBLE(arg1: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for FactDoubleFn {
    func_caps!(PURE);
    fn name(&self) -> &'static str {
        "FACTDOUBLE"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_NUM_LENIENT_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let v = args[0].value()?.into_literal();
        let n = match v {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };
        let n = n.trunc() as i64;
        if n < -1 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }
        if n <= 0 {
            return Ok(CalcValue::Scalar(LiteralValue::Number(1.0)));
        }
        let mut result = 1.0_f64;
        let mut i = n;
        // The product grows past f64::MAX within about 300 steps: stop there.
        while i > 0 {
            result *= i as f64;
            if !result.is_finite() {
                return Ok(CalcValue::Scalar(
                    LiteralValue::Error(ExcelError::new_num()),
                ));
            }
            i -= 2;
        }
        Ok(CalcValue::Scalar(LiteralValue::Number(result)))
    }
}

#[derive(Debug)]
pub struct CombinaFn;
/// Returns the number of combinations with repetition.
///
/// # Examples
///
/// ```excel
/// =COMBINA(4,2)
/// ```
///
/// ```yaml,sandbox
/// title: "Choose with repetition"
/// formula: '=COMBINA(4,3)'
/// expected: 20
/// ```
///
/// ```yaml,docs
/// related:
///   - COMBIN
/// faq:
///   - q: "How is COMBINA different from COMBIN?"
///     a: "COMBINA counts selections where the same item can be chosen more than once."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: COMBINA
/// Type: CombinaFn
/// Min args: 2
/// Max args: 2
/// Variadic: false
/// Signature: COMBINA(arg1: number@scalar, arg2: number@scalar)
/// Arg schema: arg1{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, ELEMENTWISE
/// [formualizer-docgen:schema:end]
impl Function for CombinaFn {
    func_caps!(PURE, ELEMENTWISE);
    fn name(&self) -> &'static str {
        "COMBINA"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_NUM_LENIENT_TWO[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        if args.len() < 2 {
            return Ok(CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_value(),
            )));
        }
        let n_val = args[0].value()?.into_literal();
        let k_val = args[1].value()?.into_literal();
        let n = match n_val {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };
        let k = match k_val {
            LiteralValue::Error(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
            other => coerce_num(&other)?,
        };
        let n = n.trunc() as i64;
        let k = k.trunc() as i64;
        if n < 0 || k < 0 {
            return Ok(CalcValue::Scalar(
                LiteralValue::Error(ExcelError::new_num()),
            ));
        }
        if k == 0 {
            return Ok(CalcValue::Scalar(LiteralValue::Number(1.0)));
        }
        // COMBINA(n,k) = C(n+k-1, k), which is 0 for n = 0 (k >= 1 here).
        if n == 0 {
            return Ok(CalcValue::Scalar(LiteralValue::Number(0.0)));
        }
        // n, k in 1..=i64::MAX, so n + k - 1 fits in u64 and nn - k = n - 1.
        let (n, k) = (n as u64, k as u64);
        let nn = n + (k - 1);
        let kk = k.min(n - 1);
        // As in COMBIN, the running product is C(nn, i + 1) >= 2^(i + 1):
        // it leaves the f64 range within about 1,025 steps.
        let mut result = 1.0_f64;
        for i in 0..kk {
            result = result * (nn - i) as f64 / (i + 1) as f64;
            if !result.is_finite() {
                return Ok(CalcValue::Scalar(
                    LiteralValue::Error(ExcelError::new_num()),
                ));
            }
        }
        Ok(CalcValue::Scalar(LiteralValue::Number(result.round())))
    }
}

pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(FactFn));
    crate::function_registry::register_builtin(Arc::new(FactDoubleFn));
    crate::function_registry::register_builtin(Arc::new(GcdFn));
    crate::function_registry::register_builtin(Arc::new(LcmFn));
    crate::function_registry::register_builtin(Arc::new(CombinFn));
    crate::function_registry::register_builtin(Arc::new(CombinaFn));
    crate::function_registry::register_builtin(Arc::new(PermutFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_parse::parser::{ASTNode, ASTNodeType};

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }
    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    #[test]
    fn integer_reductions_visit_all_range_and_scalar_arguments() {
        use crate::engine::{Engine, EvalConfig};
        use formualizer_parse::parser::parse;

        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        for (row, number) in [(1, 24), (2, 36), (3, 48)] {
            engine
                .set_cell_value("Sheet1", row, 1, LiteralValue::Int(number))
                .unwrap();
        }
        let cases = [
            (1, "=GCD(24,36,48)", 12.0),
            (2, "=GCD(A1:A3,72)", 12.0),
            (3, "=LCM(3,4,5)", 60.0),
            (4, "=LCM(A1:A3,5)", 720.0),
        ];
        for (row, formula, _) in cases {
            engine
                .set_cell_formula("Sheet1", row, 2, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (row, _, expected) in cases {
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 2),
                Some(LiteralValue::Number(expected))
            );
        }
    }

    #[test]
    fn fact_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(FactFn));
        let ctx = interp(&wb);
        let n = lit(LiteralValue::Number(5.0));
        let f = ctx.context.get_function("", "FACT").unwrap();
        assert_eq!(
            f.dispatch(
                &[ArgumentHandle::new(&n, &ctx)],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Number(120.0)
        );
    }

    #[test]
    fn fact_zero() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(FactFn));
        let ctx = interp(&wb);
        let n = lit(LiteralValue::Number(0.0));
        let f = ctx.context.get_function("", "FACT").unwrap();
        assert_eq!(
            f.dispatch(
                &[ArgumentHandle::new(&n, &ctx)],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Number(1.0)
        );
    }

    #[test]
    fn gcd_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(GcdFn));
        let ctx = interp(&wb);
        let a = lit(LiteralValue::Number(12.0));
        let b = lit(LiteralValue::Number(18.0));
        let f = ctx.context.get_function("", "GCD").unwrap();
        assert_eq!(
            f.dispatch(
                &[ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Number(6.0)
        );
    }

    #[test]
    fn lcm_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(LcmFn));
        let ctx = interp(&wb);
        let a = lit(LiteralValue::Number(4.0));
        let b = lit(LiteralValue::Number(6.0));
        let f = ctx.context.get_function("", "LCM").unwrap();
        assert_eq!(
            f.dispatch(
                &[ArgumentHandle::new(&a, &ctx), ArgumentHandle::new(&b, &ctx)],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Number(12.0)
        );
    }

    #[test]
    fn combin_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(CombinFn));
        let ctx = interp(&wb);
        let n = lit(LiteralValue::Number(5.0));
        let k = lit(LiteralValue::Number(2.0));
        let f = ctx.context.get_function("", "COMBIN").unwrap();
        assert_eq!(
            f.dispatch(
                &[ArgumentHandle::new(&n, &ctx), ArgumentHandle::new(&k, &ctx)],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Number(10.0)
        );
    }

    #[test]
    fn permut_basic() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(PermutFn));
        let ctx = interp(&wb);
        let n = lit(LiteralValue::Number(5.0));
        let k = lit(LiteralValue::Number(2.0));
        let f = ctx.context.get_function("", "PERMUT").unwrap();
        assert_eq!(
            f.dispatch(
                &[ArgumentHandle::new(&n, &ctx), ArgumentHandle::new(&k, &ctx)],
                &ctx.function_context(None)
            )
            .unwrap()
            .into_literal(),
            LiteralValue::Number(20.0)
        );
    }
}
