//! Legacy worksheet approximations for small-argument Bessel functions.
//! The general-purpose kernels also cover the extreme arguments and orders
//! where these recurrences can overflow or lose significant digits.

use super::{bessel_i, bessel_j, bessel_k, bessel_y};

fn polynomial(x: f64, coefficients: &[f64]) -> f64 {
    coefficients
        .iter()
        .rev()
        .fold(0.0, |value, &coefficient| value * x + coefficient)
}

fn i0(x: f64) -> f64 {
    let y = (x / 3.75).powi(2);
    polynomial(
        y,
        &[
            1.0, 3.5156229, 3.0899424, 1.2067492, 0.2659732, 0.0360768, 0.0045813,
        ],
    )
}

fn i1(x: f64) -> f64 {
    let y = (x / 3.75).powi(2);
    x * polynomial(
        y,
        &[
            0.5, 0.87890594, 0.51498869, 0.15084934, 0.02658733, 0.00301532, 0.00032411,
        ],
    )
}

pub(crate) fn worksheet_i(n: i32, x: f64) -> f64 {
    if x.abs() < 3.75 {
        match n {
            0 => return i0(x),
            1 => return i1(x),
            _ => {}
        }
    }
    bessel_i(n, x)
}

pub(crate) fn worksheet_k(n: i32, x: f64) -> f64 {
    if !(f64::MIN_POSITIVE..=2.0).contains(&x) || !(0..=128).contains(&n) {
        return bessel_k(n, x);
    }
    let y = x * x / 4.0;
    let log = (x / 2.0).ln();
    #[allow(clippy::approx_constant)]
    let k0 = polynomial(
        y,
        &[
            -0.57721566,
            0.42278420,
            0.23069756,
            0.03488590,
            0.00262698,
            0.00010750,
            0.0000074,
        ],
    ) - log * i0(x);
    if n == 0 {
        return k0;
    }
    let k1 = polynomial(
        y,
        &[
            1.0,
            0.15443144,
            -0.67278579,
            -0.18156897,
            -0.01919402,
            -0.00110404,
            -0.00004686,
        ],
    ) / x
        + log * i1(x);
    let result = forward_recurrence(n, x, k0, k1, 1.0);
    if result.abs() <= f64::MAX.sqrt() {
        result
    } else {
        bessel_k(n, x)
    }
}

fn j0(x: f64) -> f64 {
    let y = x * x;
    polynomial(
        y,
        &[
            57568490574.0,
            -13362590354.0,
            651619640.7,
            -11214424.18,
            77392.33017,
            -184.9052456,
        ],
    ) / polynomial(
        y,
        &[
            57568490411.0,
            1029532985.0,
            9494680.718,
            59272.64853,
            267.8532712,
            1.0,
        ],
    )
}

fn j1(x: f64) -> f64 {
    let y = x * x;
    x * polynomial(
        y,
        &[
            72362614232.0,
            -7895059235.0,
            242396853.1,
            -2972611.439,
            15704.48260,
            -30.16036606,
        ],
    ) / polynomial(
        y,
        &[
            144725228442.0,
            2300535178.0,
            18583304.74,
            99447.43394,
            376.9991397,
            1.0,
        ],
    )
}

fn forward_recurrence(n: i32, x: f64, mut previous: f64, mut current: f64, sign: f64) -> f64 {
    let scale = 2.0 / x;
    for order in 1..n {
        let next = f64::from(order) * scale * current + sign * previous;
        (previous, current) = (current, next);
    }
    current
}

pub(crate) fn worksheet_j(n: i32, x: f64) -> f64 {
    let magnitude = x.abs();
    if magnitude >= 8.0 || !(0..=128).contains(&n) {
        return bessel_j(n, x);
    }
    if n == 0 {
        return j0(x);
    }
    if n == 1 {
        return j1(x);
    }
    if magnitude <= 1e-8 {
        return bessel_j(n, x);
    }
    if magnitude > f64::from(n) {
        return forward_recurrence(n, x, j0(x), j1(x), -1.0);
    }

    // Miller backward recurrence, normalized by J0 + 2(J2 + J4 + ...) = 1.
    let start = 2 * ((n + f64::from(40 * n).sqrt() as i32) / 2);
    let scale = 2.0 / magnitude;
    let (mut next, mut current) = (0.0, 1.0);
    let mut sum = 0.0;
    let mut result = 0.0;
    for order in (1..=start).rev() {
        let previous = f64::from(order) * scale * current - next;
        (next, current) = (current, previous);
        if current.abs() > 1e10 {
            next *= 1e-10;
            current *= 1e-10;
            sum *= 1e-10;
            result *= 1e-10;
        }
        if order % 2 != 0 {
            sum += current;
        }
        if order == n {
            result = next;
        }
    }
    let result = result / (2.0 * sum - current);
    if x < 0.0 && n % 2 != 0 {
        -result
    } else {
        result
    }
}

pub(crate) fn worksheet_y(n: i32, x: f64) -> f64 {
    if !(0.0 < x && x < 8.0 && (0..=128).contains(&n)) {
        return bessel_y(n, x);
    }
    #[allow(clippy::approx_constant)]
    const TWO_OVER_PI: f64 = 0.636619772;
    let log = x.ln();
    let y = x * x;
    let y0 = polynomial(
        y,
        &[
            -2957821389.0,
            7062834065.0,
            -512359803.6,
            10879881.29,
            -86327.92757,
            228.4622733,
        ],
    ) / polynomial(
        y,
        &[
            40076544269.0,
            745249964.8,
            7189466.438,
            47447.26470,
            226.1030244,
            1.0,
        ],
    ) + TWO_OVER_PI * j0(x) * log;
    if n == 0 {
        return y0;
    }
    let y1 = x * polynomial(
        y,
        &[
            -0.4900604943e13,
            0.1275274390e13,
            -0.5153438139e11,
            0.7349264551e9,
            -0.4237922726e7,
            0.8511937935e4,
        ],
    ) / polynomial(
        y,
        &[
            0.2499580570e14,
            0.4244419664e12,
            0.3733650367e10,
            0.2245904002e8,
            0.1020426050e6,
            0.3549632885e3,
            1.0,
        ],
    ) + TWO_OVER_PI * (j1(x) * log - 1.0 / x);
    let result = forward_recurrence(n, x, y0, y1, -1.0);
    // Use the high-precision kernel for extreme magnitudes where rounded
    // seed values can move a result across the overflow boundary.
    if result.abs() <= f64::MAX.sqrt() {
        result
    } else {
        bessel_y(n, x)
    }
}
