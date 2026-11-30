use formualizer_common::{ExcelError, ExcelErrorKind};

pub type Shape2D = (usize, usize);

pub fn broadcast_shape(shapes: &[Shape2D]) -> Result<Shape2D, ExcelError> {
    if shapes.is_empty() {
        return Ok((1, 1));
    }
    let mut rows = 1usize;
    let mut cols = 1usize;
    for &(r, c) in shapes {
        rows = broadcast_dim(rows, r)?;
        cols = broadcast_dim(cols, c)?;
    }
    Ok((rows, cols))
}

fn broadcast_dim(a: usize, b: usize) -> Result<usize, ExcelError> {
    if a == b || a == 1 {
        return Ok(b.max(a));
    }
    if b == 1 {
        return Ok(a.max(b));
    }
    Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
        "Incompatible dimensions for broadcasting: {a} vs {b}"
    )))
}

#[inline]
pub fn project_index(idx: (usize, usize), shape: Shape2D) -> (usize, usize) {
    let (r, c) = shape;
    let rr = if r == 1 { 0 } else { idx.0 };
    let cc = if c == 1 { 0 } else { idx.1 };
    (rr, cc)
}

/// The shape of an elementwise operation over operands whose sizes differ:
/// Excel takes the larger extent on each axis, as long as no operand is empty.
pub fn padded_shape(shapes: &[Shape2D]) -> Shape2D {
    shapes
        .iter()
        .fold((1, 1), |(rows, cols), &(r, c)| (rows.max(r), cols.max(c)))
}

/// The operand position read for `idx` of a padded result: a single row or
/// column repeats, and a position past the operand's extent has no value
/// (Excel fills it with `#N/A`).
#[inline]
pub fn padded_index(idx: (usize, usize), shape: Shape2D) -> Option<(usize, usize)> {
    let (r, c) = project_index(idx, shape);
    (r < shape.0 && c < shape.1).then_some((r, c))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn padding_repeats_single_lines_and_leaves_the_rest_empty() {
        assert_eq!(padded_shape(&[(3, 1), (2, 1)]), (3, 1));
        assert_eq!(padded_shape(&[(3, 1), (1, 2)]), (3, 2));
        assert_eq!(padded_index((2, 0), (2, 1)), None);
        assert_eq!(padded_index((1, 0), (2, 1)), Some((1, 0)));
        assert_eq!(padded_index((2, 1), (1, 2)), Some((0, 1)));
    }
}
