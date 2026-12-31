//! Excel numeric comparison, `-0.0` canonicalization, and top-level
//! cancellation snap-to-zero rules.
//!
//! Empirically verified against Microsoft Excel Web (`D01b`, `D01c`, `D01d`):
//! - Binary comparison operators (`=`, `<>`, `<`, `<=`, `>`, `>=`) and criteria
//!   functions (`COUNTIF(S)`, `SUMIF(S)`, `AVERAGEIF(S)`, `MAXIFS`, `MINIFS`)
//!   compare finite numbers after rounding each operand to **15 significant
//!   decimal digits** (half away from zero). Zero equals only zero (`-0.0 ==
//!   +0.0`, `0.0 != 2.2e-308`).
//! - Lookup, sort, rank, and deduplication functions (`MATCH`, `VLOOKUP`,
//!   `HLOOKUP`, `XLOOKUP`, `XMATCH`, `UNIQUE`, `SORT`, `SORTBY`, `RANK`,
//!   `RANK.EQ`, `RANK.AVG`) compare bit-exact IEEE-754 doubles (with `-0.0`
//!   canonicalized to `+0.0`).
//! - Top-level unparenthesized addition, subtraction, and `SUM` snap
//!   cancellation results strictly below `8 * ULP(max(|lhs|, |rhs|))` to
//!   `+0.0`. Parenthesizing the expression or embedding it inside a larger
//!   expression disables the snap.

use std::cmp::Ordering;

use arrow_array::{Array as _, BooleanArray, Float64Array};
use arrow_buffer::BooleanBuffer;
use formualizer_common::{ExcelError, LiteralValue};

use crate::args::CriteriaPredicate;
use crate::builtins::math::numeric::fifteen_digit_view;
use crate::traits::CalcValue;

/// Canonicalize IEEE-754 negative zero (`-0.0`) to positive zero (`+0.0`).
#[inline]
pub(crate) fn canonicalize_zero(n: f64) -> f64 {
    if n == 0.0 { 0.0 } else { n }
}

/// [`canonicalize_zero`] for a function's result. A range result may be a view
/// of stored cells and is left as it is; a range published to the grid is
/// canonicalized with the formula result.
#[inline]
pub(crate) fn canonicalize_zero_result(value: CalcValue<'_>) -> CalcValue<'_> {
    map_result(value, |value| {
        if let LiteralValue::Number(n) = value {
            *n = canonicalize_zero(*n);
        }
    })
}

/// [`canonicalize_zero_result`] for a builtin, where a number that is too
/// large or undefined is `#NUM!`, as in Excel.
#[inline]
pub(crate) fn canonicalize_result(value: CalcValue<'_>) -> CalcValue<'_> {
    map_result(value, canonicalize_number)
}

/// [`canonicalize_result`] for a literal, including the elements of an array.
#[inline]
pub(crate) fn canonicalize_result_literal(value: LiteralValue) -> LiteralValue {
    map_literal(value, canonicalize_number)
}

#[inline]
fn canonicalize_number(value: &mut LiteralValue) {
    if let LiteralValue::Number(n) = value {
        if n.is_finite() {
            *n = canonicalize_zero(*n);
        } else {
            *value = LiteralValue::Error(ExcelError::new_num());
        }
    }
}

#[inline]
fn map_result(value: CalcValue<'_>, f: impl Fn(&mut LiteralValue)) -> CalcValue<'_> {
    match value {
        CalcValue::Scalar(v) => CalcValue::Scalar(map_literal(v, f)),
        CalcValue::AnnotatedScalar(v, format) => {
            CalcValue::AnnotatedScalar(map_literal(v, f), format)
        }
        other => other,
    }
}

#[inline]
fn map_literal(mut value: LiteralValue, f: impl Fn(&mut LiteralValue)) -> LiteralValue {
    match &mut value {
        LiteralValue::Array(rows) => rows.iter_mut().flatten().for_each(f),
        scalar => f(scalar),
    }
    value
}

/// Compare two `f64` values using Excel's 15-significant-digit decimal
/// rounding rule (round-half-away-from-zero, `-0.0 == +0.0`, `0.0` equal only
/// to zero).
///
/// Fast paths avoid decimal conversion for exact hits (including `-0.0 ==
/// +0.0`), zero vs non-zero, opposite signs, and pairs separated by more than
/// `1e-13 * max(|a|, |b|)`.
#[inline]
pub(crate) fn cmp_f64_excel_15(a: f64, b: f64) -> Ordering {
    // Fast path 1: exact IEEE-754 equality (handles -0.0 == +0.0 and infinities).
    if a == b {
        return Ordering::Equal;
    }
    // Non-finite fallback (Excel does not expose NaN/Inf in normal cells).
    if !a.is_finite() || !b.is_finite() {
        return a.total_cmp(&b);
    }
    // Fast path 2: zero only equals zero (0.0 != 2.2e-308).
    if a == 0.0 {
        return if b > 0.0 {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    if b == 0.0 {
        return if a > 0.0 {
            Ordering::Greater
        } else {
            Ordering::Less
        };
    }
    // Fast path 3: opposite signs are never equal.
    let neg = a.is_sign_negative();
    if neg != b.is_sign_negative() {
        return if neg {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    // Fast path 4: same-sign numbers separated by > 1e-13 * max(|a|, |b|)
    // cannot round to the same 15-significant-digit decimal (adjacent 15-digit
    // decimals differ by at most 1e-14 * max). Guard max_ab >= 1e-290 so
    // `max_ab * 1e-13` cannot underflow into subnormals.
    let abs_a = a.abs();
    let abs_b = b.abs();
    let max_ab = abs_a.max(abs_b);
    if max_ab >= 1e-290 && (abs_a - abs_b).abs() > max_ab * 1e-13 {
        return if a < b {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    cmp_f64_excel_15_slow(abs_a, abs_b, neg)
}

#[cold]
#[inline(never)]
fn cmp_f64_excel_15_slow(abs_a: f64, abs_b: f64, neg: bool) -> Ordering {
    // Round half away from zero (`tie_toward_zero = false`), empirically proved
    // by live Excel on 2^50 (1125899906842624) vs 2^50 + 1 (1125899906842625).
    let (ca, ea) = fifteen_digit_view(abs_a, false);
    let (cb, eb) = fifteen_digit_view(abs_b, false);
    // Both coefficients are normalized in [10^14, 10^15), so lexicographic
    // comparison on (exponent, coefficient) is exact mathematical order.
    let mag_ord = (ea, ca).cmp(&(eb, cb));
    if neg { mag_ord.reverse() } else { mag_ord }
}

/// Numeric comparison operator used by criteria predicates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NumericCmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl NumericCmpOp {
    #[inline]
    pub(crate) fn from_predicate(pred: &CriteriaPredicate) -> Option<(Self, f64)> {
        match pred {
            CriteriaPredicate::Gt(n) => Some((Self::Gt, *n)),
            CriteriaPredicate::Ge(n) => Some((Self::Ge, *n)),
            CriteriaPredicate::Lt(n) => Some((Self::Lt, *n)),
            CriteriaPredicate::Le(n) => Some((Self::Le, *n)),
            CriteriaPredicate::Eq(LiteralValue::Number(n)) => Some((Self::Eq, *n)),
            CriteriaPredicate::Eq(LiteralValue::Int(i)) => Some((Self::Eq, *i as f64)),
            CriteriaPredicate::Ne(LiteralValue::Number(n)) => Some((Self::Ne, *n)),
            CriteriaPredicate::Ne(LiteralValue::Int(i)) => Some((Self::Ne, *i as f64)),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn eval(self, lhs: f64, rhs: f64) -> bool {
        let ord = cmp_f64_excel_15(lhs, rhs);
        match self {
            Self::Eq => ord.is_eq(),
            Self::Ne => ord.is_ne(),
            Self::Lt => ord.is_lt(),
            Self::Le => ord.is_le(),
            Self::Gt => ord.is_gt(),
            Self::Ge => ord.is_ge(),
        }
    }
}

/// Evaluate a numeric `CriteriaPredicate` over an Arrow `Float64Array` using
/// Excel's 15-significant-digit comparator (with `-0.0 == +0.0`), preserving
/// the input null bitmap.
pub(crate) fn eval_numeric_criteria_array(
    chunk: &Float64Array,
    pred: &CriteriaPredicate,
) -> Option<BooleanArray> {
    let (op, rhs) = NumericCmpOp::from_predicate(pred)?;
    let values = chunk.values();
    let len = chunk.len();
    let bool_buf = if chunk.null_count() == 0 {
        BooleanBuffer::collect_bool(len, |i| op.eval(values[i], rhs))
    } else {
        BooleanBuffer::collect_bool(len, |i| chunk.is_valid(i) && op.eval(values[i], rhs))
    };
    Some(BooleanArray::new(bool_buf, chunk.nulls().cloned()))
}

/// Excel's top-level unparenthesized IEEE-754 cancellation snap-to-zero rule.
///
/// When adding two finite non-zero numbers of opposite sign (`lhs + signed_rhs`,
/// where `signed_rhs = -rhs` for subtraction), if the non-zero result satisfies
/// `|result| < 8 * ULP(max(|lhs|, |signed_rhs|))` (fewer than 3 remaining
/// mantissa bits), snap the result to `+0.0`.
#[inline]
pub(crate) fn snap_cancellation_to_zero(lhs: f64, signed_rhs: f64, result: f64) -> f64 {
    if result == 0.0 {
        return 0.0;
    }
    if !lhs.is_finite() || !signed_rhs.is_finite() || !result.is_finite() {
        return result;
    }
    if lhs == 0.0 || signed_rhs == 0.0 || lhs.is_sign_negative() == signed_rhs.is_sign_negative() {
        return result;
    }
    let max_mag = lhs.abs().max(signed_rhs.abs());
    let bits = max_mag.to_bits();
    let exp = ((bits >> 52) & 0x7ff) as i32;
    let threshold = if exp > 49 {
        // Exact 8 * ULP(max_mag) = 2^(unbiased_exp - 49) without overflow.
        f64::from_bits(((exp - 49) as u64) << 52)
    } else {
        8.0 * (f64::from_bits(bits + 1) - max_mag)
    };
    if result.abs() < threshold {
        0.0
    } else {
        result
    }
}
