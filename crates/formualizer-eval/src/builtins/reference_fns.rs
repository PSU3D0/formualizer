use crate::args::{ArgSchema, CoercionPolicy, ShapeKind};
use crate::function::{FnCaps, Function, FunctionResolution};
use crate::function_contract::{FunctionContextDependence, FunctionSemanticContract};
use crate::traits::{ArgumentHandle, FunctionContext};
use formualizer_common::{ArgKind, ExcelError, ExcelErrorKind, LiteralValue, PackedSheetCell};
use formualizer_parse::parser::ReferenceType;

fn position_scalar() -> ArgSchema {
    ArgSchema {
        kinds: smallvec::smallvec![ArgKind::Number],
        required: true,
        by_ref: false,
        shape: ShapeKind::Scalar,
        coercion: CoercionPolicy::NumberLenientText,
        max: None,
        repeating: None,
        default: None,
    }
}

/// Excel's sheet limits (1,048,576 rows, 16,384 columns), taken from the packed
/// cell layout.
const SHEET_MAX_ROWS: i64 = PackedSheetCell::MAX_ROW0 as i64 + 1;
const SHEET_MAX_COLS: i64 = PackedSheetCell::MAX_COL0 as i64 + 1;

/// Coerce an INDEX/OFFSET position or size argument as Excel does.
///
/// Numbers truncate toward zero, a blank is 0, `TRUE`/`FALSE` are 1/0 and
/// numeric text (`"2"`, `" 2 "`, `"1e0"`, `"50%"`) is parsed. Any other text,
/// including a non-finite spelling such as `"inf"`, is `#VALUE!`; an error
/// value passes through unchanged. Out-of-range magnitudes saturate, so the
/// callers' bounds checks turn them into `#REF!`.
fn position_argument(value: &LiteralValue) -> Result<i64, ExcelError> {
    let number = crate::coercion::to_number_lenient(value)?;
    if !number.is_finite() {
        return Err(ExcelError::new(ExcelErrorKind::Value));
    }
    Ok(number.trunc() as i64)
}

/// A non-negative position as a `usize`, if it is at most `len`.
///
/// Converts with `usize::try_from` rather than `as`, so a position of 2^32 or
/// more cannot truncate back into range on 32-bit targets (wasm32).
fn position_within(position: i64, len: usize) -> Option<usize> {
    usize::try_from(position).ok().filter(|&p| p <= len)
}

fn arg_byref_array() -> Vec<ArgSchema> {
    let optional_position = ArgSchema {
        required: false,
        ..position_scalar()
    };
    vec![
        // Accept both references and array literals
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Any],
            required: true,
            by_ref: false,
            shape: ShapeKind::Range,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        },
        position_scalar(),
        // Column is optional for 1D arrays
        optional_position.clone(),
        // Area defaults to the first region of a reference union.
        optional_position,
    ]
}

fn arg_byref_reference() -> Vec<ArgSchema> {
    vec![
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Range],
            required: true,
            by_ref: true,
            shape: ShapeKind::Range,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        },
        position_scalar(),
        position_scalar(),
        ArgSchema {
            // height optional
            kinds: smallvec::smallvec![ArgKind::Number],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: None,
        },
        ArgSchema {
            // width optional
            kinds: smallvec::smallvec![ArgKind::Number],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: None,
        },
    ]
}

/// Concrete 1-based inclusive bounds `(sheet, start_row, start_col, end_row, end_col)`.
type ReferenceBounds = (Option<String>, u32, u32, u32, u32);

/// Convert a resolved `RangeView` (absolute, 0-based) into 1-based bounds on
/// `sheet`. An empty view yields `#REF!`.
fn view_bounds(
    view: &crate::engine::range_view::RangeView<'_>,
    sheet: Option<String>,
) -> Result<ReferenceBounds, ExcelError> {
    if view.is_empty() {
        return Err(ExcelError::new(ExcelErrorKind::Ref));
    }
    Ok((
        sheet,
        view.start_row() as u32 + 1,
        view.start_col() as u32 + 1,
        view.end_row() as u32 + 1,
        view.end_col() as u32 + 1,
    ))
}

/// Resolve a reference's concrete 1-based inclusive bounds.
///
/// Fully bounded ranges use their declared bounds directly. Unbounded
/// whole-column/whole-row (or open-ended) ranges are clamped to the used
/// region via `ctx.resolve_range_view`, mirroring how MATCH/VLOOKUP resolve
/// the same references. A defined name or a structured table reference
/// resolves through the same call and takes the sheet and bounds of the
/// region it names. An empty resolved view
/// yields `#REF!`.
///
/// `Ok(None)` means the reference is a defined name that does not name a
/// sheet region: a constant (`=5`), an array constant, a formula, or a name
/// supplied by an external resolver. `resolve_range_view` materialises those
/// into an owned view on a temporary backing sheet, whose coordinates are not
/// cell addresses, so there are no bounds to return. Callers decide what that
/// means (INDEX indexes the name's value; OFFSET answers `#VALUE!`).
fn resolve_reference_bounds<'b>(
    ctx: &dyn FunctionContext<'b>,
    base: &ReferenceType,
) -> Result<Option<ReferenceBounds>, ExcelError> {
    match base {
        ReferenceType::Range {
            sheet,
            start_row,
            start_col,
            end_row,
            end_col,
            ..
        } => {
            if let (Some(sr), Some(sc), Some(er), Some(ec)) =
                (start_row, start_col, end_row, end_col)
            {
                return Ok(Some((sheet.clone(), *sr, *sc, *er, *ec)));
            }
            let rv = ctx.resolve_range_view(base, ctx.current_sheet())?;
            view_bounds(&rv, sheet.clone()).map(Some)
        }
        ReferenceType::Cell {
            sheet, row, col, ..
        } => Ok(Some((sheet.clone(), *row, *col, *row, *col))),
        // A structured reference selects a rectangle of its table's sheet
        // (`INDEX(Sales[Price],2)`, `OFFSET(Sales[Qty],1,0)`).
        ReferenceType::NamedRange(_) | ReferenceType::Table(_) => {
            let rv = ctx.resolve_range_view(base, ctx.current_sheet())?;
            if !rv.is_sheet_backed() {
                return Ok(None);
            }
            let sheet = Some(rv.sheet_name().to_string());
            view_bounds(&rv, sheet).map(Some)
        }
        _ => Err(ExcelError::new(ExcelErrorKind::Ref)),
    }
}

/// Returns the number of areas in a reference, counting each part of a union separately.
#[derive(Debug)]
struct AreasFn;

/// [formualizer-docgen:schema:start]
/// Name: AREAS
/// Type: AreasFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: AREAS(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for AreasFn {
    fn name(&self) -> &'static str {
        "AREAS"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &crate::builtins::utils::ARG_ANY_ONE
    }

    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        self.eval(args, ctx)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() != 1 {
            return Err(ExcelError::new_value());
        }
        let count = if let Some(areas) = args[0].operator_areas() {
            areas?.len()
        } else {
            args[0].as_reference_or_eval()?;
            1
        };
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(
            count as f64,
        )))
    }
}

#[derive(Debug)]
pub struct IndexFn;

impl IndexFn {
    fn index_argument<'a, 'b>(arg: &ArgumentHandle<'a, 'b>) -> Result<Option<i64>, ExcelError> {
        if arg.is_omitted() {
            return Ok(Some(0));
        }
        match arg.value()? {
            crate::traits::CalcValue::Range(_)
            | crate::traits::CalcValue::Scalar(LiteralValue::Array(_)) => Ok(None),
            value => position_argument(&value.into_literal()).map(Some),
        }
    }

    fn area_argument(args: &[ArgumentHandle<'_, '_>]) -> Result<usize, ExcelError> {
        if args.len() > 4 {
            return Err(ExcelError::new_value());
        }
        let Some(area) = args.get(3).filter(|area| !area.is_omitted()) else {
            return Ok(0);
        };
        let value = position_argument(&area.value()?.into_literal())?;
        value
            .checked_sub(1)
            .and_then(|index| usize::try_from(index).ok())
            .ok_or_else(|| ExcelError::new(ExcelErrorKind::Ref))
    }

    /// The cells of a row or column position argument that holds several values (a range, or an
    /// array), or `None` for a scalar position.
    fn position_cells<'a, 'b>(arg: &ArgumentHandle<'a, 'b>) -> Option<Vec<Vec<LiteralValue>>> {
        if arg.is_omitted() {
            return None;
        }
        let rows: Vec<Vec<LiteralValue>> = match arg.value().ok()? {
            crate::traits::CalcValue::Range(view) => {
                let (height, width) = view.dims();
                if height * width <= 1 || view.materialization_error().is_some() {
                    return None;
                }
                (0..height)
                    .map(|row| {
                        (0..width)
                            .map(|column| view.get_cell(row, column))
                            .collect()
                    })
                    .collect()
            }
            crate::traits::CalcValue::Scalar(LiteralValue::Array(rows)) => rows,
            _ => return None,
        };
        let cells: usize = rows.iter().map(Vec::len).sum();
        (cells > 1).then_some(rows)
    }

    /// `INDEX(range, positions)` and `INDEX(range, rows, columns)` with an array of positions give
    /// an array, one cell for each position, as in Excel 365. Row and column positions broadcast
    /// against each other. In an element, a negative position is `#VALUE!`, a position past the
    /// base is `#REF!`, a 0 gives the first cell of the row or column, and a table with only one
    /// position is `#REF!`.
    fn eval_array_positions<'a, 'b>(
        args: &[ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Option<Result<crate::traits::CalcValue<'b>, ExcelError>> {
        if !(2..=3).contains(&args.len()) {
            return None;
        }
        let row_cells = Self::position_cells(&args[1]);
        let column_cells = args.get(2).and_then(Self::position_cells);
        if row_cells.is_none() && column_cells.is_none() {
            return None;
        }
        let as_error = |error: ExcelError| {
            Some(Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                error,
            ))))
        };
        let view = match args[0].range_view_or_scalar_with_sheet_bounds() {
            Ok(view) => view,
            Err(error) => return as_error(error),
        };
        let (height, width) = view.dims();
        let scalar_position = |arg: &ArgumentHandle<'a, 'b>| -> Result<i64, ExcelError> {
            if arg.is_omitted() {
                Ok(0)
            } else {
                position_argument(&arg.value()?.into_literal())
            }
        };
        // Both position arguments broadcast against each other as in Excel: a dimension of 1 (or a
        // scalar) stretches, any other mismatch gives #N/A in the cells that have no partner.
        let dimensions = |cells: Option<&Vec<Vec<LiteralValue>>>| -> (usize, usize) {
            cells.map_or((1, 1), |rows| {
                (rows.len(), rows.first().map_or(0, Vec::len))
            })
        };
        let (rows, columns) = (row_cells.as_ref(), column_cells.as_ref());
        let (row_shape, column_shape) = (dimensions(rows), dimensions(columns));
        let out_height = row_shape.0.max(column_shape.0);
        let out_width = row_shape.1.max(column_shape.1);
        if let Some(error) = crate::builtins::utils::materialized_shape_too_large(
            (out_height, out_width),
            ctx.materialized_array_cells(),
        ) {
            return as_error(error);
        }
        let row_scalar = if rows.is_none() {
            match scalar_position(&args[1]) {
                Ok(value) => Some(value),
                Err(error) => return as_error(error),
            }
        } else {
            None
        };
        let column_scalar = if args.len() == 3 && columns.is_none() {
            match scalar_position(&args[2]) {
                Ok(value) => Some(value),
                Err(error) => return as_error(error),
            }
        } else {
            None
        };
        let pick = |cells: &Vec<Vec<LiteralValue>>, shape: (usize, usize), i: usize, j: usize| {
            let row = if shape.0 == 1 { 0 } else { i };
            let column = if shape.1 == 1 { 0 } else { j };
            cells
                .get(row)
                .and_then(|cells_row| cells_row.get(column))
                .cloned()
        };
        let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(out_height);
        for i in 0..out_height {
            let mut out_row = Vec::with_capacity(out_width);
            for j in 0..out_width {
                let element = (|| -> Result<LiteralValue, ExcelError> {
                    let first = match (rows, row_scalar) {
                        (Some(cells), _) => match pick(cells, row_shape, i, j) {
                            Some(cell) => position_argument(&cell)?,
                            None => return Err(ExcelError::new(ExcelErrorKind::Na)),
                        },
                        (None, Some(value)) => value,
                        (None, None) => 0,
                    };
                    let (row, column) = if args.len() == 3 {
                        let second = match (columns, column_scalar) {
                            (Some(cells), _) => match pick(cells, column_shape, i, j) {
                                Some(cell) => position_argument(&cell)?,
                                None => return Err(ExcelError::new(ExcelErrorKind::Na)),
                            },
                            (None, Some(value)) => value,
                            (None, None) => 0,
                        };
                        (first, second)
                    } else if height == 1 {
                        (1, first)
                    } else if width == 1 {
                        (first, 1)
                    } else {
                        // A table needs both positions.
                        return Err(ExcelError::new(ExcelErrorKind::Ref));
                    };
                    if row < 0 || column < 0 {
                        return Err(ExcelError::new_value());
                    }
                    // A 0 inside an array selects a whole row or column, whose first cell
                    // is the element, as in Excel.
                    let (row, column) = (row.max(1), column.max(1));
                    let (Some(r), Some(c)) =
                        (position_within(row, height), position_within(column, width))
                    else {
                        return Err(ExcelError::new(ExcelErrorKind::Ref));
                    };
                    Ok(view.get_cell(r - 1, c - 1))
                })();
                out_row.push(element.unwrap_or_else(LiteralValue::Error));
            }
            out.push(out_row);
        }
        Some(Ok(crate::traits::CalcValue::Range(
            crate::engine::range_view::RangeView::from_owned_rows(out, ctx.date_system()),
        )))
    }

    fn bounded_dimensions(base: &ReferenceType) -> Option<(u32, u32)> {
        match base {
            ReferenceType::Cell { .. } => Some((1, 1)),
            ReferenceType::Range {
                start_row: Some(start_row),
                start_col: Some(start_col),
                end_row: Some(end_row),
                end_col: Some(end_col),
                ..
            } => Some((
                end_row.checked_sub(*start_row)?.checked_add(1)?,
                end_col.checked_sub(*start_col)?.checked_add(1)?,
            )),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn precise_single_cell_selection(
        args: &[ArgumentHandle<'_, '_>],
        rows: u32,
        cols: u32,
    ) -> bool {
        Self::precise_offsets(args, rows, cols).is_some()
    }

    /// The zero-based offsets of a valid single-cell selection. Preserve the
    /// distinction between a written zero (a whole axis) and an omitted axis.
    fn precise_offsets(
        args: &[ArgumentHandle<'_, '_>],
        rows: u32,
        cols: u32,
    ) -> Option<(u32, u32)> {
        if !(2..=3).contains(&args.len()) {
            return None;
        }
        let position = Self::index_argument(&args[1]).ok()??;
        let (row, col) = if let Some(column) = args.get(2) {
            let col = Self::index_argument(column).ok()??;
            if args[1].is_omitted() {
                if rows != 1 {
                    return None;
                }
                (1, col)
            } else if column.is_omitted() {
                if cols != 1 {
                    return None;
                }
                (position, 1)
            } else {
                (position, col)
            }
        } else if rows == 1 {
            (1, position)
        } else if cols == 1 {
            (position, 1)
        } else {
            return None;
        };
        let row = u32::try_from(row).ok()?.checked_sub(1)?;
        let col = u32::try_from(col).ok()?.checked_sub(1)?;
        (row < rows && col < cols).then_some((row, col))
    }

    fn reference_from_base<'a, 'b>(
        args: &[ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
        base: ReferenceType,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        let position = match Self::index_argument(&args[1]) {
            Ok(Some(position)) => position,
            Ok(None) => return None,
            Err(error) => return Some(Err(error)),
        };
        let explicit_col = if args.len() >= 3 {
            match Self::index_argument(&args[2]) {
                Ok(Some(column)) => Some(column),
                Ok(None) => return None,
                Err(error) => return Some(Err(error)),
            }
        } else {
            None
        };

        let base = crate::reference::bounded_whole_axis(&base, None).unwrap_or(base);
        let (sheet, sr, sc, er, ec) = match resolve_reference_bounds(ctx, &base) {
            Ok(Some(bounds)) => bounds,
            // A name bound to a value rather than a sheet region: let `eval`
            // index its value (`INDEX(K,1)` with `K` defined as `=5` is `5`).
            Ok(None) => return None,
            Err(error) => return Some(Err(error)),
        };
        let (row, col) = match explicit_col {
            Some(col) => (position, col),
            None if sr == er => (1, position),
            None if sc == ec => (position, 1),
            // Excel needs both positions for a table of cells.
            None => return Some(Err(ExcelError::new(ExcelErrorKind::Ref))),
        };
        if row < 0 || col < 0 {
            return Some(Err(ExcelError::new(ExcelErrorKind::Ref)));
        }
        // Compare in i64 before narrowing, so a saturated or very large index
        // cannot wrap back into the range.
        if row > i64::from(er - sr) + 1 || col > i64::from(ec - sc) + 1 {
            return Some(Err(ExcelError::new(ExcelErrorKind::Ref)));
        }
        let range_ref = |sheet, sr, sc, er, ec| ReferenceType::Range {
            sheet,
            start_row: Some(sr),
            start_col: Some(sc),
            end_row: Some(er),
            end_col: Some(ec),
            start_row_abs: false,
            start_col_abs: false,
            end_row_abs: false,
            end_col_abs: false,
        };
        if col == 0 {
            if row == 0 {
                return Some(Ok(range_ref(sheet, sr, sc, er, ec)));
            }
            let r = sr + (row as u32) - 1;
            if r > er {
                return Some(Err(ExcelError::new(ExcelErrorKind::Ref)));
            }
            return Some(Ok(if sc == ec {
                ReferenceType::cell(sheet, r, sc)
            } else {
                range_ref(sheet, r, sc, r, ec)
            }));
        }
        if row == 0 {
            let c = sc + (col as u32) - 1;
            if c > ec {
                return Some(Err(ExcelError::new(ExcelErrorKind::Ref)));
            }
            return Some(Ok(if sr == er {
                ReferenceType::cell(sheet, sr, c)
            } else {
                range_ref(sheet, sr, c, er, c)
            }));
        }
        let r = sr + (row as u32) - 1;
        let c = sc + (col as u32) - 1;
        if r > er || c > ec {
            return Some(Err(ExcelError::new(ExcelErrorKind::Ref)));
        }
        Some(Ok(ReferenceType::cell(sheet, r, c)))
    }

    fn materialize_reference<'b>(
        ctx: &dyn FunctionContext<'b>,
        reference: &ReferenceType,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let view = ctx.resolve_range_view(reference, ctx.current_sheet())?;
        let (rows, cols) = view.dims();
        if rows == 1 && cols == 1 {
            Ok(crate::traits::CalcValue::Scalar(
                view.as_1x1().unwrap_or(LiteralValue::Empty),
            ))
        } else {
            Ok(crate::traits::CalcValue::Range(view))
        }
    }

    /// Attempt the precise single-cell fast path.
    ///
    /// Returns `None` when any gate declines, in which case the caller falls
    /// back to `validated_dispatch`. Factored out of `dispatch` (and
    /// parameterized over the dispatching function) so tests can assert which
    /// path a given argument shape takes and observe the format policy being
    /// applied to the precise result.
    pub(crate) fn precise_dispatch<'a, 'b, 'c>(
        function: &dyn Function,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Option<crate::traits::CalcValue<'b>> {
        let argument = args.first()?;
        if !argument.may_return_reference() {
            return None;
        }
        let Ok(FunctionResolution::Reference(base)) = argument.resolve_reference_or_value() else {
            return None;
        };
        // A whole column or row has its sheet bounds, so `INDEX(H:H,n)` reads only the cell
        // it selects, as `reference_from_base` does, and not the used region of the axis.
        let base = crate::reference::bounded_whole_axis(&base, None).unwrap_or(base);
        let (rows, cols) = Self::bounded_dimensions(&base)?;
        let (row_offset, col_offset) = Self::precise_offsets(args, rows, cols)?;
        let (sheet, row, col) = match base {
            ReferenceType::Cell {
                sheet, row, col, ..
            } => (sheet, row, col),
            ReferenceType::Range {
                sheet,
                start_row: Some(row),
                start_col: Some(col),
                ..
            } => (sheet, row, col),
            _ => return None,
        };
        let reference = ReferenceType::cell(sheet, row + row_offset, col + col_offset);
        let value = Self::materialize_reference(ctx, &reference).ok()?;
        Some(function.apply_format_propagation(value))
    }

    fn validated_dispatch<'a, 'b>(
        &self,
        args: &[ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        use crate::args::{ValidationOptions, validate_and_prepare};
        if let Err(error) = validate_and_prepare(
            args,
            self.arg_schema(),
            ValidationOptions {
                warn_only: false,
                min_args: self.min_args(),
            },
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
        }
        self.eval(args, ctx)
            .map(|result| self.apply_format_propagation(result))
    }
}

/// Returns the value or reference at a 1-based row and column within an array or range.
///
/// `INDEX` can operate on both references and array literals. When the first argument is
/// a reference, this implementation resolves a referenced cell and materializes its value in
/// value context.
///
/// # Remarks
/// - Indexing is 1-based for both `row_num` and `column_num`.
/// - If `column_num` is omitted for a single-row or single-column input, `row_num` selects the
///   position along that 1D vector.
/// - For a rectangular 2D range of cells, an omitted `column_num` returns `#REF!`, as in Excel.
///   For a 2D array it returns the whole row.
/// - For a reference union, optional `area_num` selects a 1-based area and defaults to 1.
///   An area number outside the union returns `#REF!`.
/// - A `row_num` or `column_num` of `0` selects the entire column or row respectively
///   (both `0` selects the whole range), matching Excel.
/// - Negative or out-of-bounds indexes return `#REF!`. Excel returns `#VALUE!` for a negative
///   index; this implementation does not match that yet.
/// - A row or column argument that is a range or an array of several values gives an array of the same
///   shape, one cell for each position, as in Excel 365 (a position of 0 inside such an array is `#VALUE!`).
/// - Index arguments coerce like Excel: a blank is `0`, `TRUE` is `1` and numeric text is
///   parsed; other text returns `#VALUE!`.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Pick a value from a 2D table"
/// grid:
///   A1: "Item"
///   B1: "Price"
///   A2: "Pen"
///   B2: 2.5
///   A3: "Book"
///   B3: 8
/// formula: '=INDEX(A1:B3,3,2)'
/// expected: 8
/// ```
///
/// ```yaml,sandbox
/// title: "Index into a 1D vector"
/// grid:
///   A1: "Q1"
///   A2: "Q2"
///   A3: "Q3"
/// formula: '=INDEX(A1:A3,2)'
/// expected: "Q2"
/// ```
///
/// ```yaml,docs
/// related:
///   - MATCH
///   - XLOOKUP
///   - OFFSET
/// faq:
///   - q: "How does INDEX behave when column_num is omitted?"
///     a: "For single-row or single-column inputs, row_num selects the position along that vector; for a 2D range of cells, an omitted column_num returns #REF!."
///   - q: "Which errors indicate bad indexes?"
///     a: "Text that is not a number returns #VALUE! (a blank index is 0, TRUE is 1, numeric text is parsed). A 0 row_num/column_num selects an entire column/row (Excel behavior); negative or out-of-bounds indexes return #REF!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: INDEX
/// Type: IndexFn
/// Min args: 2
/// Max args: 4
/// Variadic: false
/// Signature: INDEX(arg1: any@range, arg2: number@scalar, arg3?: number@scalar, arg4?: number@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, RETURNS_REFERENCE
/// [formualizer-docgen:schema:end]
impl Function for IndexFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::RETURNS_REFERENCE
    }
    fn name(&self) -> &'static str {
        "INDEX"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_byref_array);
        &SCHEMA
    }

    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.first().is_some_and(|arg| arg.has_reference_operator()) || args.len() == 4 {
            return self.eval(args, ctx);
        }
        if let Some(result) = Self::eval_array_positions(args, ctx) {
            return result.map(|value| self.apply_format_propagation(value));
        }
        if let Some(value) = Self::precise_dispatch(self, args, ctx) {
            return Ok(value);
        }
        self.validated_dispatch(args, ctx)
    }

    fn eval_reference<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        if args.len() < 2 {
            return Some(Err(ExcelError::new(ExcelErrorKind::Value)));
        }
        if let Some(areas) = args[0].operator_areas() {
            let base = (|| {
                let areas = areas?;
                let area = Self::area_argument(args)?;
                areas
                    .into_iter()
                    .nth(area)
                    .ok_or_else(|| ExcelError::new(ExcelErrorKind::Ref))
            })();
            return match base {
                Ok(base) => Self::reference_from_base(args, ctx, base),
                Err(error) => Some(Err(error)),
            };
        }
        if args.len() == 4 {
            match Self::area_argument(args) {
                Ok(0) => {}
                Ok(_) => return Some(Err(ExcelError::new(ExcelErrorKind::Ref))),
                Err(error) => return Some(Err(error)),
            }
        }
        let base = match args[0].resolve_reference_or_value() {
            Ok(FunctionResolution::Reference(reference)) => reference,
            Ok(FunctionResolution::ReferenceError(_) | FunctionResolution::Value(_)) | Err(_) => {
                return None;
            }
        };
        // An external range served from a source has no worksheet position:
        // index its values. An unbound one keeps the reference path.
        if matches!(base, ReferenceType::External(_)) && args[0].value().is_ok() {
            return None;
        }
        Self::reference_from_base(args, ctx, base)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if let Some(result) = Self::eval_array_positions(args, ctx) {
            return result;
        }
        // First try to handle as a reference
        if let Some(result) = self.eval_reference(args, ctx) {
            match result {
                Ok(reference) => Self::materialize_reference(ctx, &reference).or_else(|error| {
                    Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)))
                }),
                Err(e) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
            }
        } else {
            // Handle array literal
            if args.len() < 2 {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Value),
                )));
            }
            let v = args[0].value()?.into_literal();
            let table: Vec<Vec<LiteralValue>> = match v {
                LiteralValue::Array(rows) => rows,
                other => vec![vec![other]],
            };
            // Defensive: value() currently materializes omitted indexes as Number(0), so these
            // row/column checks are redundant while documenting whole-row/column intent.
            let index = if args[1].is_omitted() {
                0
            } else {
                match position_argument(&args[1].value()?.into_literal()) {
                    Ok(index) => index,
                    Err(error) => {
                        return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                    }
                }
            };

            // Optional explicit column_num (third argument).
            let explicit_col = if args.len() >= 3 {
                Some(if args[2].is_omitted() {
                    0
                } else {
                    match position_argument(&args[2].value()?.into_literal()) {
                        Ok(column) => column,
                        Err(error) => {
                            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                                error,
                            )));
                        }
                    }
                })
            } else {
                None
            };

            let nrows = table.len();
            let ncols = table.iter().map(|r| r.len()).max().unwrap_or(0);
            let single_row = nrows == 1;

            // Map (index, optional column) to (row, col):
            // for a single-row input the lone index selects the column, otherwise it
            // selects the row.
            let (row, col) = match explicit_col {
                Some(c) => (index, c),
                None if single_row => (1, index),
                None if ncols == 1 => (index, 1),
                // Excel gives the whole row of a two-dimensional array.
                None => (index, 0),
            };

            // Negative indices are #REF!. A 0 selects the entire row (column_num == 0)
            // or entire column (row_num == 0); 0 for both yields the whole array.
            // This mirrors the reference path so the two don't drift apart.
            let ref_err = || {
                crate::traits::CalcValue::Scalar(LiteralValue::Error(ExcelError::new(
                    ExcelErrorKind::Ref,
                )))
            };
            if row < 0 || col < 0 {
                return Ok(ref_err());
            }

            // Wrap a multi-cell array result in a RangeView so aggregations
            // (SUM, etc.) iterate it, matching how the reference path returns
            // CalcValue::Range. A literal LiteralValue::Array would otherwise be
            // strict-coerced as a single scalar by numeric callers.
            let as_range = |rows: Vec<Vec<LiteralValue>>| {
                crate::traits::CalcValue::Range(
                    crate::engine::range_view::RangeView::from_owned_rows(rows, ctx.date_system()),
                )
            };

            if col == 0 {
                if row == 0 {
                    // INDEX(array, 0, 0) -> the whole array.
                    return Ok(as_range(table));
                }
                // INDEX(array, r, 0) -> the entire row r (scalar for a single-column array).
                let Some(r) = position_within(row, nrows) else {
                    return Ok(ref_err());
                };
                let r = &table[r - 1];
                if ncols == 1 {
                    return Ok(crate::traits::CalcValue::Scalar(
                        r.first().cloned().unwrap_or(LiteralValue::Empty),
                    ));
                }
                return Ok(as_range(vec![r.clone()]));
            }
            if row == 0 {
                // INDEX(array, 0, c) -> the entire column c (scalar for a single-row array).
                let Some(c) = position_within(col, ncols) else {
                    return Ok(ref_err());
                };
                let cidx = c - 1;
                if single_row {
                    return Ok(crate::traits::CalcValue::Scalar(
                        table[0].get(cidx).cloned().unwrap_or(LiteralValue::Empty),
                    ));
                }
                let column: Vec<Vec<LiteralValue>> = table
                    .iter()
                    .map(|r| vec![r.get(cidx).cloned().unwrap_or(LiteralValue::Empty)])
                    .collect();
                return Ok(as_range(column));
            }

            // 1-based positive indexing.
            let (Some(r), Some(c)) = (position_within(row, nrows), position_within(col, ncols))
            else {
                return Ok(ref_err());
            };
            let val = table
                .get(r - 1)
                .and_then(|row| row.get(c - 1))
                .cloned()
                .unwrap_or_else(|| LiteralValue::Error(ExcelError::new(ExcelErrorKind::Ref)));
            Ok(crate::traits::CalcValue::Scalar(val))
        }
    }
}

/// Inclusive bounds for a signed dimension starting at the shifted anchor.
fn offset_axis(anchor: i64, size: i64, limit: i64) -> Option<(i64, i64)> {
    let (first, last) = match size.cmp(&0) {
        std::cmp::Ordering::Less => (anchor.saturating_add(size + 1), anchor),
        std::cmp::Ordering::Greater => (anchor, anchor.saturating_add(size - 1)),
        std::cmp::Ordering::Equal => return None,
    };
    (first >= 1 && last <= limit).then_some((first, last))
}

#[derive(Debug)]
pub struct OffsetFn;

/// Returns a reference shifted from a starting reference by rows and columns.
///
/// `OFFSET` is volatile and returns a reference that can point to a single cell or a resized
/// range, depending on the optional `height` and `width` arguments.
///
/// # Remarks
/// - `rows` and `cols` shift from the top-left of `reference`.
/// - If omitted, `height` and `width` default to the original reference size.
/// - Negative `height` or `width` extends upward or leftward from the shifted cell,
///   including that cell.
/// - A zero dimension or a range outside the sheet returns `#REF!`.
/// - Offset/size inputs coerce like Excel: a blank is `0`, `TRUE` is `1` and numeric text is
///   parsed; other text returns `#VALUE!`.
/// - In value context, a 1x1 result returns a scalar; larger results spill as an array.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Move one row down and one column right"
/// grid:
///   B2: 42
/// formula: '=OFFSET(A1,1,1)'
/// expected: 42
/// ```
///
/// ```yaml,sandbox
/// title: "Offset and resize a range"
/// grid:
///   A2: 2
///   A3: 3
///   B2: 5
///   B3: 6
/// formula: '=SUM(OFFSET(A1,1,0,2,2))'
/// expected: 16
/// ```
///
/// ```yaml,docs
/// related:
///   - INDEX
///   - INDIRECT
///   - ADDRESS
/// faq:
///   - q: "What defaults are used when height and width are omitted?"
///     a: "OFFSET keeps the source reference size, then applies the row/column shift to that same-sized block."
///   - q: "When does OFFSET return #REF!?"
///     a: "It returns #REF! when height or width is zero or when a result lies outside the sheet."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: OFFSET
/// Type: OffsetFn
/// Min args: 3
/// Max args: 5
/// Variadic: false
/// Signature: OFFSET(arg1: range@range, arg2: number@scalar, arg3: number@scalar, arg4?: number@scalar, arg5?: number@scalar)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=true,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg3{kinds=number,required=true,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg4{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}; arg5{kinds=number,required=false,shape=scalar,by_ref=false,coercion=NumberLenientText,max=None,repeating=None,default=false}
/// Caps: PURE, VOLATILE, RETURNS_REFERENCE, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for OffsetFn {
    fn caps(&self) -> FnCaps {
        // OFFSET is volatile in Excel semantics and has runtime-dynamic dependencies.
        FnCaps::PURE | FnCaps::RETURNS_REFERENCE | FnCaps::VOLATILE | FnCaps::DYNAMIC_DEPENDENCY
    }
    fn name(&self) -> &'static str {
        "OFFSET"
    }
    fn min_args(&self) -> usize {
        3
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_byref_reference);
        &SCHEMA
    }

    fn eval_reference<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        if args.len() < 3 {
            return Some(Err(ExcelError::new(ExcelErrorKind::Value)));
        }
        let base = match args[0].as_reference_or_eval() {
            Ok(r) => r,
            Err(e) => return Some(Err(e)),
        };
        let numeric_argument = |argument: &ArgumentHandle<'a, 'b>| {
            position_argument(&argument.value()?.into_literal())
        };
        let dr = match numeric_argument(&args[1]) {
            Ok(value) => value,
            Err(e) => return Some(Err(e)),
        };
        let dc = match numeric_argument(&args[2]) {
            Ok(value) => value,
            Err(e) => return Some(Err(e)),
        };

        // Unbounded ranges (e.g. B:B, 2:2) are clamped to the used region
        // instead of erroring.
        let (sheet, sr, sc, er, ec) = match resolve_reference_bounds(ctx, &base) {
            Ok(Some(bounds)) => bounds,
            // A name bound to a value rather than a sheet region has no cells
            // to offset from; Excel answers `#VALUE!`.
            Ok(None) => {
                return Some(Err(ExcelError::new(ExcelErrorKind::Value)
                    .with_message("OFFSET reference is a name bound to a value")));
            }
            Err(e) => return Some(Err(e)),
        };

        // Saturating: a huge offset lands past the sheet edge and is `#REF!`
        // below, instead of overflowing.
        let nsr = (sr as i64).saturating_add(dr);
        let nsc = (sc as i64).saturating_add(dc);
        let height = if args.len() >= 4 && !args[3].is_omitted() {
            match numeric_argument(&args[3]) {
                Ok(value) => value,
                Err(e) => return Some(Err(e)),
            }
        } else {
            (er as i64) - (sr as i64) + 1
        };
        let width = if args.len() >= 5 && !args[4].is_omitted() {
            match numeric_argument(&args[4]) {
                Ok(value) => value,
                Err(e) => return Some(Err(e)),
            }
        } else {
            (ec as i64) - (sc as i64) + 1
        };

        let Some((nsr, ner)) = offset_axis(nsr, height, SHEET_MAX_ROWS) else {
            return Some(Err(ExcelError::new_ref()));
        };
        let Some((nsc, nec)) = offset_axis(nsc, width, SHEET_MAX_COLS) else {
            return Some(Err(ExcelError::new_ref()));
        };

        if nsr == ner && nsc == nec {
            Some(Ok(ReferenceType::cell(sheet, nsr as u32, nsc as u32)))
        } else {
            Some(Ok(ReferenceType::range(
                sheet,
                Some(nsr as u32),
                Some(nsc as u32),
                Some(ner as u32),
                Some(nec as u32),
            )))
        }
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let r = match self.eval_reference(args, ctx) {
            Some(Ok(r)) => r,
            // Report the error the reference path found (an undefined name is
            // `#NAME?`, a name bound to a value `#VALUE!`), as the reference
            // callers of `eval_reference` already see it.
            Some(Err(e)) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
            None => {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Ref),
                )));
            }
        };
        match ctx.resolve_range_view(&r, ctx.current_sheet()) {
            Ok(rv) => {
                let (rows, cols) = rv.dims();
                if rows == 1 && cols == 1 {
                    Ok(crate::traits::CalcValue::Scalar(
                        rv.as_1x1().unwrap_or(LiteralValue::Empty),
                    ))
                } else {
                    Ok(crate::traits::CalcValue::Range(rv))
                }
            }
            Err(e) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        }
    }
}

fn arg_indirect() -> Vec<ArgSchema> {
    vec![
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Text],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        },
        ArgSchema {
            kinds: smallvec::smallvec![ArgKind::Logical, ArgKind::Number],
            required: false,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::Logical,
            max: None,
            repeating: None,
            default: Some(LiteralValue::Boolean(true)),
        },
    ]
}

#[derive(Debug)]
pub struct IndirectFn;

/// Consume an R1C1 axis and resolve its 1-based coordinate. A bare axis
/// marker is relative to the calling cell, just like a bracketed zero.
fn r1c1_axis(input: &mut &str, marker: char, origin: Option<u32>, limit: i64) -> Option<u32> {
    *input = input.strip_prefix(marker)?;
    let coordinate = if let Some(relative) = input.strip_prefix('[') {
        let (offset, rest) = relative.split_once(']')?;
        *input = rest;
        (i64::from(origin?) + 1).checked_add(offset.parse::<i64>().ok()?)?
    } else {
        let digits = input.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            i64::from(origin?) + 1
        } else {
            let (absolute, rest) = input.split_at(digits);
            *input = rest;
            absolute.parse().ok()?
        }
    };
    (1..=limit)
        .contains(&coordinate)
        .then_some(coordinate as u32)
}

fn r1c1_reference(
    text: &str,
    sheet: Option<String>,
    origin: Option<crate::CellRef>,
) -> Option<ReferenceType> {
    // Missing row or column coordinates represent the entire other axis.
    let endpoint = |mut input: &str| {
        let row = if input.starts_with('R') {
            Some(r1c1_axis(
                &mut input,
                'R',
                origin.map(|c| c.coord.row()),
                SHEET_MAX_ROWS,
            )?)
        } else {
            None
        };
        let col = if input.starts_with('C') {
            Some(r1c1_axis(
                &mut input,
                'C',
                origin.map(|c| c.coord.col()),
                SHEET_MAX_COLS,
            )?)
        } else {
            None
        };
        (input.is_empty() && (row.is_some() || col.is_some())).then_some((row, col))
    };
    let upper = text.to_ascii_uppercase();
    let (first, last) = match upper.split_once(':') {
        Some((first, last)) => (endpoint(first)?, Some(endpoint(last)?)),
        None => (endpoint(&upper)?, None),
    };
    if let ((Some(row), Some(col)), None) = (first, last) {
        return Some(ReferenceType::cell(sheet, row, col));
    }

    let (start_row, start_col) = first;
    let (end_row, end_col) = last.unwrap_or(first);
    if start_row.is_some() != end_row.is_some() || start_col.is_some() != end_col.is_some() {
        return None;
    }
    Some(ReferenceType::range(
        sheet,
        start_row.min(end_row),
        start_col.min(end_col),
        start_row.max(end_row),
        start_col.max(end_col),
    ))
}

/// Converts text into a reference and returns the referenced value or range.
///
/// `INDIRECT` lets formulas build references dynamically from strings such as `"A1"` or
/// `"Sheet2!B3:C5"`.
///
/// # Remarks
/// - `a1_style` defaults to `TRUE` for A1 notation. Use `FALSE` for R1C1 notation.
/// - Relative R1C1 coordinates use the calling cell's row and column.
/// - Invalid or unresolved references return `#REF!`.
/// - The function is volatile because target references can change without direct dependency links.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Resolve a direct cell reference"
/// grid:
///   A1: 99
/// formula: '=INDIRECT("A1")'
/// expected: 99
/// ```
///
/// ```yaml,sandbox
/// title: "Resolve a range and aggregate it"
/// grid:
///   A1: 5
///   A2: 7
///   A3: 9
/// formula: '=SUM(INDIRECT("A1:A3"))'
/// expected: 21
/// ```
///
/// ```yaml,docs
/// related:
///   - ADDRESS
///   - INDEX
///   - OFFSET
/// faq:
///   - q: "What happens if a1_style is FALSE?"
///     a: "INDIRECT parses R1C1 cell, range, row, and column references. Defined names and table references resolve with either flag."
///   - q: "How are bad reference strings reported?"
///     a: "If the text cannot be parsed or resolved to a valid reference, INDIRECT returns #REF!."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: INDIRECT
/// Type: IndirectFn
/// Min args: 1
/// Max args: 2
/// Variadic: false
/// Signature: INDIRECT(arg1: text@scalar, arg2?: logical|number@scalar)
/// Arg schema: arg1{kinds=text,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=logical|number,required=false,shape=scalar,by_ref=false,coercion=Logical,max=None,repeating=None,default=true}
/// Caps: PURE, VOLATILE, RETURNS_REFERENCE, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for IndirectFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::RETURNS_REFERENCE | FnCaps::VOLATILE | FnCaps::DYNAMIC_DEPENDENCY
    }
    fn name(&self) -> &'static str {
        "INDIRECT"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_indirect);
        &SCHEMA
    }

    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        // Resolve ref_text before the style argument so its error wins.
        self.eval(args, ctx)
            .map(|value| self.apply_format_propagation(value))
    }

    fn eval_reference<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        if !(1..=2).contains(&args.len()) {
            return Some(Err(ExcelError::new_value()));
        }

        let ref_text = match args[0].value().map(|value| value.into_literal()) {
            Ok(LiteralValue::Text(text)) => text,
            Ok(LiteralValue::Error(error)) | Err(error) => return Some(Err(error)),
            Ok(_) => return Some(Err(ExcelError::new_value())),
        };

        let a1_style = if let Some(style) = args.get(1) {
            match style.value().map(|value| value.into_literal()) {
                Ok(LiteralValue::Boolean(value)) => value,
                Ok(LiteralValue::Int(value)) => value != 0,
                Ok(LiteralValue::Number(value)) => value != 0.0,
                Ok(LiteralValue::Error(error)) | Err(error) => return Some(Err(error)),
                Ok(_) => return Some(Err(ExcelError::new_value())),
            }
        } else {
            true
        };

        if !a1_style {
            let (sheet, coordinates) = if let Some((qualifier, coordinates)) =
                ref_text.rsplit_once('!')
            {
                // Delegate sheet names (including quoting and escape rules) to the A1 parser.
                match ReferenceType::from_string(&format!("{qualifier}!A1")) {
                    Ok(ReferenceType::Cell {
                        sheet: Some(sheet), ..
                    }) if ctx.sheet_index_by_name(&sheet).is_some() => (Some(sheet), coordinates),
                    _ => return Some(Err(ExcelError::new_ref())),
                }
            } else {
                (None, ref_text.as_str())
            };
            let origin = ctx.current_cell().or_else(|| args[0].formula_cell());
            return Some(match r1c1_reference(coordinates, sheet, origin) {
                Some(reference) => Ok(reference),
                None => match ReferenceType::from_string(&ref_text) {
                    Ok(reference @ (ReferenceType::NamedRange(_) | ReferenceType::Table(_))) => {
                        Ok(reference)
                    }
                    _ => Err(ExcelError::new_ref()),
                },
            });
        }

        let parsed = formualizer_parse::parser::ReferenceType::parse_sheet_ref(&ref_text);

        match parsed {
            Ok(formualizer_common::SheetRef::Cell(cell)) => {
                let sheet = match cell.sheet {
                    formualizer_common::SheetLocator::Current => None,
                    formualizer_common::SheetLocator::Name(name) => Some(name.to_string()),
                    formualizer_common::SheetLocator::Id(_) => None,
                };
                Some(Ok(ReferenceType::Cell {
                    sheet,
                    row: cell.coord.row() + 1,
                    col: cell.coord.col() + 1,
                    row_abs: cell.coord.row_abs(),
                    col_abs: cell.coord.col_abs(),
                }))
            }
            Ok(formualizer_common::SheetRef::Range(range)) => {
                let sheet = match range.sheet {
                    formualizer_common::SheetLocator::Current => None,
                    formualizer_common::SheetLocator::Name(name) => Some(name.to_string()),
                    formualizer_common::SheetLocator::Id(_) => None,
                };
                Some(Ok(ReferenceType::Range {
                    sheet,
                    start_row: range.start_row.map(|b| b.index + 1),
                    start_col: range.start_col.map(|b| b.index + 1),
                    end_row: range.end_row.map(|b| b.index + 1),
                    end_col: range.end_col.map(|b| b.index + 1),
                    start_row_abs: range.start_row.map(|b| b.abs).unwrap_or(false),
                    start_col_abs: range.start_col.map(|b| b.abs).unwrap_or(false),
                    end_row_abs: range.end_row.map(|b| b.abs).unwrap_or(false),
                    end_col_abs: range.end_col.map(|b| b.abs).unwrap_or(false),
                }))
            }
            Err(_) => match formualizer_parse::parser::ReferenceType::from_string(&ref_text) {
                Ok(ReferenceType::NamedRange(name)) => Some(Ok(ReferenceType::NamedRange(name))),
                Ok(ReferenceType::Table(tref)) => Some(Ok(ReferenceType::Table(tref))),
                _ => Some(Err(ExcelError::new(ExcelErrorKind::Ref))),
            },
        }
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        match self.eval_reference(args, ctx) {
            Some(Ok(r)) => {
                let current_sheet = ctx.current_sheet();
                match ctx.resolve_range_view(&r, current_sheet) {
                    Ok(rv) => {
                        let (rows, cols) = rv.dims();
                        if rows == 1 && cols == 1 {
                            Ok(crate::traits::CalcValue::Scalar(
                                rv.as_1x1().unwrap_or(LiteralValue::Empty),
                            ))
                        } else {
                            Ok(crate::traits::CalcValue::Range(rv))
                        }
                    }
                    Err(e) => {
                        let mapped = if e.kind == ExcelErrorKind::Name {
                            ExcelError::new(ExcelErrorKind::Ref)
                        } else {
                            e
                        };
                        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                            mapped,
                        )))
                    }
                }
            }
            Some(Err(e)) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
            None => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Ref),
            ))),
        }
    }
}

fn arg_anchor_reference() -> Vec<ArgSchema> {
    vec![ArgSchema {
        kinds: smallvec::smallvec![ArgKind::Range],
        required: true,
        by_ref: true,
        shape: ShapeKind::Range,
        coercion: CoercionPolicy::None,
        max: None,
        repeating: None,
        default: None,
    }]
}

#[derive(Debug)]
pub struct AnchorArrayFn;

/// Returns the current spill range of a dynamic-array anchor cell.
///
/// `ANCHORARRAY(A1)` is the stored form of the spill-range operator `A1#`
/// (files written by Excel store `_xlfn.ANCHORARRAY(A1)`). Both evaluate to
/// the rectangle that the formula in the anchor cell currently spills into,
/// as a reference, so range consumers such as `SUM`, `ROWS` and `INDEX` read
/// it like any other range.
///
/// # Remarks
/// - The argument must be written as a single-cell reference (optionally on
///   another sheet) or a defined name that refers to one cell.
/// - Formualizer policy: `#REF!` when the argument is anything else, and when
///   the anchor has no current spill (a value, an empty cell, a scalar
///   result, or a blocked or oversized spill). A formula whose result is a
///   single value, including a 1x1 array such as `SEQUENCE(1)`, is stored as a
///   scalar and has no spill range.
///
/// ```yaml,docs
/// related:
///   - INDEX
///   - OFFSET
///   - SEQUENCE
/// faq:
///   - q: "How does ANCHORARRAY relate to the # operator?"
///     a: "They are the same reference: A1# is written as _xlfn.ANCHORARRAY(A1) in stored files, and both resolve to the anchor's current spill range."
///   - q: "When does ANCHORARRAY return #REF!?"
///     a: "When its argument is not a single-cell reference or single-cell name, or when the anchor cell has no current spill."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: ANCHORARRAY
/// Type: AnchorArrayFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: ANCHORARRAY(arg1: range@range)
/// Arg schema: arg1{kinds=range,required=true,shape=range,by_ref=true,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, RETURNS_REFERENCE
/// [formualizer-docgen:schema:end]
impl Function for AnchorArrayFn {
    fn caps(&self) -> FnCaps {
        // Not DYNAMIC_DEPENDENCY: the argument's static edge to the anchor
        // is the whole dependency (any change of the spill recomputes the
        // anchor first).
        FnCaps::PURE | FnCaps::RETURNS_REFERENCE
    }
    fn name(&self) -> &'static str {
        "ANCHORARRAY"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(arg_anchor_reference);
        &SCHEMA
    }

    fn eval_reference<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        if args.len() != 1 {
            return Some(Err(ExcelError::new(ExcelErrorKind::Value)
                .with_message("ANCHORARRAY takes exactly one argument")));
        }
        Some(args[0].spill_reference())
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let reference = match self.eval_reference(args, ctx) {
            Some(Ok(reference)) => reference,
            Some(Err(e)) => return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
            None => {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new(ExcelErrorKind::Ref),
                )));
            }
        };
        match ctx.resolve_range_view(&reference, ctx.current_sheet()) {
            Ok(view) => {
                let (rows, cols) = view.dims();
                if rows == 1 && cols == 1 {
                    Ok(crate::traits::CalcValue::Scalar(
                        view.as_1x1().unwrap_or(LiteralValue::Empty),
                    ))
                } else {
                    Ok(crate::traits::CalcValue::Range(view))
                }
            }
            Err(e) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
        }
    }
}

#[derive(Debug)]
pub struct SingleFn;

/// Returns a single value from its argument by implicit intersection.
///
/// `SINGLE(x)` is the stored form of the implicit-intersection operator `@x`
/// (files written by Excel store `_xlfn.SINGLE(x)`). Both evaluate the same
/// way: a reference, written or returned by a function such as `INDEX` or
/// `OFFSET`, selects the cell on the formula's row (for a column) or column
/// (for a row), and a computed array gives its top-left value.
///
/// # Remarks
/// - A multi-row, multi-column reference selects the cell at the formula's
///   row and column.
/// - `#VALUE!` when the formula cell is outside the reference's rows or
///   columns.
/// - The result never spills: an array constant or an array-returning
///   function such as `SEQUENCE` gives only its top-left value.
///
/// # Formula example
/// ```excel
/// # returns: 1
/// =SINGLE({1,2;3,4})
/// ```
///
/// ```yaml,docs
/// related:
///   - ANCHORARRAY
///   - INDEX
/// faq:
///   - q: "How does SINGLE relate to @?"
///     a: "They are the same operation: @A1:A10 is written as _xlfn.SINGLE(A1:A10) in stored files, and both return one value by implicit intersection."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: SINGLE
/// Type: SingleFn
/// Min args: 1
/// Max args: 1
/// Variadic: false
/// Signature: SINGLE(arg1: any@range)
/// Arg schema: arg1{kinds=any,required=true,shape=range,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for SingleFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE
    }
    fn name(&self) -> &'static str {
        "SINGLE"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn semantic_contract(&self, _arity: usize) -> Option<FunctionSemanticContract> {
        // The result depends on the formula cell, as for `@`.
        let mut contract = FunctionSemanticContract::trusted_builtin_default(None);
        contract.context = FunctionContextDependence::PlacementDependent;
        Some(contract)
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            vec![ArgSchema {
                kinds: smallvec::smallvec![ArgKind::Any],
                required: true,
                by_ref: false,
                shape: ShapeKind::Range,
                coercion: CoercionPolicy::None,
                max: None,
                repeating: None,
                default: None,
            }]
        });
        &SCHEMA
    }

    // Skip eager argument validation: it would resolve a reference-returning
    // operand through `eval_reference` before `eval` evaluates it again as a
    // value.
    fn dispatch<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        self.eval(args, ctx)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        if args.len() != 1 {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Value)
                    .with_message("SINGLE takes exactly one argument"),
            )));
        }
        Ok(crate::traits::CalcValue::Scalar(
            args[0].implicit_intersection()?,
        ))
    }
}

#[derive(Debug)]
pub struct HyperlinkFn;

/// Returns the friendly name of a hyperlink, or its link location when no name is given.
///
/// The returned value is `friendly_name` when the second argument is present,
/// otherwise `link_location`.
///
/// # Differences from Excel
/// Formualizer returns the friendly name as text. Excel passes numbers and booleans through
/// with their original type, so `=ISNUMBER(HYPERLINK("x",1))` is FALSE in Formualizer and TRUE in Excel.
///
/// ```yaml,sandbox
/// title: "Hyperlink with a friendly name"
/// formula: '=HYPERLINK("https://example.com","Example")'
/// expected: "Example"
/// ```
///
/// ```yaml,sandbox
/// title: "Hyperlink without a friendly name"
/// formula: '=HYPERLINK("https://example.com")'
/// expected: "https://example.com"
/// ```
///
/// ```yaml,docs
/// related:
///   - INDIRECT
/// faq:
///   - q: "What does HYPERLINK return?"
///     a: "The friendly name when provided, otherwise the link location, always as text."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: HYPERLINK
/// Type: HyperlinkFn
/// Min args: 1
/// Max args: 2
/// Variadic: false
/// Signature: HYPERLINK(arg1: any@scalar, arg2?: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}; arg2{kinds=any,required=false,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE
/// [formualizer-docgen:schema:end]
impl Function for HyperlinkFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE
    }
    fn name(&self) -> &'static str {
        "HYPERLINK"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| {
            let mut optional = ArgSchema::any();
            optional.required = false;
            vec![ArgSchema::any(), optional]
        });
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
        let link = hyperlink_text(&args[0])?;
        if args.len() < 2 {
            return Ok(link);
        }
        hyperlink_text(&args[1])
    }
}

/// Coerces a HYPERLINK argument to its display text.
///
/// Errors propagate as the argument's own error. Multi-cell references and
/// array constants cannot name a hyperlink target, so they surface `#VALUE!`
/// instead of leaking a debug-formatted array literal into the cell text.
/// A 1x1 array collapses to its single element.
fn hyperlink_text<'a, 'b>(
    arg: &ArgumentHandle<'a, 'b>,
) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
    let lit = match arg.value()? {
        crate::traits::CalcValue::Scalar(lit) => lit,
        crate::traits::CalcValue::AnnotatedScalar(lit, _) => lit,
        crate::traits::CalcValue::Range(view) => {
            let (rows, cols) = view.dims();
            if rows == 1 && cols == 1 {
                view.get_cell(0, 0)
            } else {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    ExcelError::new_value(),
                )));
            }
        }
        crate::traits::CalcValue::Callable(_) => {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
            )));
        }
    };
    Ok(crate::traits::CalcValue::Scalar(match lit {
        LiteralValue::Error(e) => LiteralValue::Error(e),
        LiteralValue::Array(arr) if arr.len() == 1 && arr[0].len() == 1 => {
            LiteralValue::Text(crate::coercion::to_text_invariant(&arr[0][0]))
        }
        LiteralValue::Array(_) => LiteralValue::Error(ExcelError::new_value()),
        other => LiteralValue::Text(crate::coercion::to_text_invariant(&other)),
    }))
}

pub fn register_builtins() {
    crate::function_registry::register_builtin(std::sync::Arc::new(AreasFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(IndexFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(OffsetFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(IndirectFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(HyperlinkFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(AnchorArrayFn));
    crate::function_registry::register_builtin(std::sync::Arc::new(SingleFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtins::lookup::MatchFn;
    use crate::test_workbook::TestWorkbook;
    use crate::traits::ArgumentHandle;
    use formualizer_common::error::{ExcelError, ExcelErrorKind};
    use formualizer_parse::parser::{ASTNode, ASTNodeType, Parser};

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    fn evaluate_formula(formula: &str, wb: &TestWorkbook) -> Result<LiteralValue, ExcelError> {
        let mut parser = Parser::new(formula).unwrap();
        let ast = parser
            .parse()
            .map_err(|e| ExcelError::new(ExcelErrorKind::Error).with_message(e.message.clone()))?;
        Ok(interp(wb).evaluate_ast(&ast)?.into_literal())
    }

    #[test]
    fn index_returns_reference_and_materializes_in_value_context() {
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(42))
            .with_function(std::sync::Arc::new(IndexFn));
        let ctx = interp(&wb);

        // Build INDEX(A1:C3,2,2) expecting B2
        let array_ref = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:C3".into(),
                reference: ReferenceType::Range {
                    sheet: None,
                    start_row: Some(1),
                    start_col: Some(1),
                    end_row: Some(3),
                    end_col: Some(3),
                    start_row_abs: false,
                    start_col_abs: false,
                    end_row_abs: false,
                    end_col_abs: false,
                },
            },
            None,
        );
        let row = ASTNode::new(ASTNodeType::Literal(LiteralValue::Int(2)), None);
        let col = ASTNode::new(ASTNodeType::Literal(LiteralValue::Int(2)), None);
        let call = ASTNode::new(
            ASTNodeType::Function {
                name: "INDEX".into(),
                args: vec![array_ref.clone(), row.clone(), col.clone()],
            },
            None,
        );

        // Reference context
        let r = ctx.evaluate_ast_as_reference(&call).expect("ref ok");
        match r {
            ReferenceType::Cell { row, col, .. } => {
                assert_eq!((row, col), (2, 2));
            }
            _ => panic!(),
        }

        // Value context (scalar materialization)
        let args = vec![
            ArgumentHandle::new(&array_ref, &ctx),
            ArgumentHandle::new(&row, &ctx),
            ArgumentHandle::new(&col, &ctx),
        ];
        let f = ctx.context.get_function("", "INDEX").unwrap();
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(42.0));
    }

    #[test]
    fn index_single_row_reference_uses_omitted_col_as_horizontal_position() {
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Int(30))
            .with_function(std::sync::Arc::new(IndexFn));
        let ctx = interp(&wb);

        let array_ref = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:C1".into(),
                reference: ReferenceType::Range {
                    sheet: None,
                    start_row: Some(1),
                    start_col: Some(1),
                    end_row: Some(1),
                    end_col: Some(3),
                    start_row_abs: false,
                    start_col_abs: false,
                    end_row_abs: false,
                    end_col_abs: false,
                },
            },
            None,
        );
        let index = ASTNode::new(ASTNodeType::Literal(LiteralValue::Int(2)), None);
        let call = ASTNode::new(
            ASTNodeType::Function {
                name: "INDEX".into(),
                args: vec![array_ref.clone(), index.clone()],
            },
            None,
        );

        let r = ctx.evaluate_ast_as_reference(&call).expect("ref ok");
        match r {
            ReferenceType::Cell { row, col, .. } => assert_eq!((row, col), (1, 2)),
            _ => panic!(),
        }

        let args = vec![
            ArgumentHandle::new(&array_ref, &ctx),
            ArgumentHandle::new(&index, &ctx),
        ];
        let f = ctx.context.get_function("", "INDEX").unwrap();
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(20.0));
    }

    #[test]
    fn index_single_column_reference_keeps_omitted_col_as_vertical_position() {
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(30))
            .with_function(std::sync::Arc::new(IndexFn));
        let ctx = interp(&wb);

        let array_ref = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1:A3".into(),
                reference: ReferenceType::Range {
                    sheet: None,
                    start_row: Some(1),
                    start_col: Some(1),
                    end_row: Some(3),
                    end_col: Some(1),
                    start_row_abs: false,
                    start_col_abs: false,
                    end_row_abs: false,
                    end_col_abs: false,
                },
            },
            None,
        );
        let index = ASTNode::new(ASTNodeType::Literal(LiteralValue::Int(2)), None);
        let args = vec![
            ArgumentHandle::new(&array_ref, &ctx),
            ArgumentHandle::new(&index, &ctx),
        ];
        let f = ctx.context.get_function("", "INDEX").unwrap();
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(20.0));
    }

    #[test]
    fn index_rectangular_reference_without_column_is_ref() {
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(200))
            .with_function(std::sync::Arc::new(IndexFn));

        let value = evaluate_formula("=INDEX(A1:B2,2)", &wb).unwrap();
        assert!(matches!(value, LiteralValue::Error(error) if error.kind == ExcelErrorKind::Ref));
    }

    #[test]
    fn index_single_row_reference_match_position_materializes_value() {
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Int(30))
            .with_function(std::sync::Arc::new(IndexFn))
            .with_function(std::sync::Arc::new(MatchFn));

        let value = evaluate_formula("=INDEX(A1:C1,MATCH(20,A1:C1,0))", &wb).unwrap();
        assert_eq!(value, LiteralValue::Number(20.0));
    }

    #[test]
    fn index_single_row_reference_out_of_bounds_is_ref() {
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Int(30))
            .with_function(std::sync::Arc::new(IndexFn));

        let value = evaluate_formula("=INDEX(A1:C1,4)", &wb).unwrap();
        match value {
            LiteralValue::Error(err) => assert_eq!(err.kind, ExcelErrorKind::Ref),
            other => panic!("expected #REF!, got {other:?}"),
        }
    }

    #[test]
    fn index_zero_column_degenerates_to_cell_in_single_column_range() {
        // INDEX(B1:B5, 2, 0) -> entire row 2 of a single-column range = B2.
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(30))
            .with_function(std::sync::Arc::new(IndexFn));

        let value = evaluate_formula("=INDEX(B1:B5,2,0)", &wb).unwrap();
        assert_eq!(value, LiteralValue::Number(20.0));
    }

    #[test]
    fn index_zero_row_degenerates_to_cell_in_single_row_range() {
        // INDEX(A1:C1, 0, 2) -> entire column 2 of a single-row range = B1.
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(20))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Int(30))
            .with_function(std::sync::Arc::new(IndexFn));

        let value = evaluate_formula("=INDEX(A1:C1,0,2)", &wb).unwrap();
        assert_eq!(value, LiteralValue::Number(20.0));
    }

    #[test]
    fn index_zero_column_returns_entire_row_range() {
        // INDEX(A1:C3, 2, 0) -> entire row 2 (A2:C2); SUM materializes it.
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(2))
            .with_cell_a1("Sheet1", "C2", LiteralValue::Int(3))
            .with_function(std::sync::Arc::new(IndexFn))
            .with_function(std::sync::Arc::new(crate::builtins::math::aggregate::SumFn));

        let value = evaluate_formula("=SUM(INDEX(A1:C3,2,0))", &wb).unwrap();
        assert_eq!(value, LiteralValue::Number(6.0));
    }

    #[test]
    fn index_zero_row_returns_entire_column_range() {
        // INDEX(A1:C3, 0, 2) -> entire column 2 (B1:B3); SUM materializes it.
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "B1", LiteralValue::Int(4))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(5))
            .with_cell_a1("Sheet1", "B3", LiteralValue::Int(6))
            .with_function(std::sync::Arc::new(IndexFn))
            .with_function(std::sync::Arc::new(crate::builtins::math::aggregate::SumFn));

        let value = evaluate_formula("=SUM(INDEX(A1:C3,0,2))", &wb).unwrap();
        assert_eq!(value, LiteralValue::Number(15.0));
    }

    #[test]
    fn index_negative_index_is_ref() {
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(10))
            .with_function(std::sync::Arc::new(IndexFn));

        let value = evaluate_formula("=INDEX(A1:C3,-1,2)", &wb).unwrap();
        match value {
            LiteralValue::Error(err) => assert_eq!(err.kind, ExcelErrorKind::Ref),
            other => panic!("expected #REF!, got {other:?}"),
        }
    }

    fn as_number(v: &LiteralValue) -> f64 {
        match v {
            LiteralValue::Number(n) => *n,
            LiteralValue::Int(i) => *i as f64,
            other => panic!("expected number, got {other:?}"),
        }
    }

    #[test]
    fn index_array_constant_zero_column_returns_entire_row() {
        // INDEX({1,2,3},0) over an array constant -> the whole row {1,2,3}.
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(IndexFn));

        let raw = evaluate_formula("=INDEX({1,2,3},0)", &wb).unwrap();
        let LiteralValue::Array(rows) = raw else {
            panic!("expected a 1x3 array, got {raw:?}");
        };
        assert_eq!(rows.len(), 1);
        let flat: Vec<f64> = rows[0].iter().map(as_number).collect();
        assert_eq!(flat, vec![1.0, 2.0, 3.0]);
    }

    #[test]
    fn index_array_constant_zero_row_returns_entire_column() {
        // INDEX({1,2;3,4},0,2) over an array constant -> the whole column {2;4}.
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(IndexFn));

        let raw = evaluate_formula("=INDEX({1,2;3,4},0,2)", &wb).unwrap();
        let LiteralValue::Array(rows) = raw else {
            panic!("expected a 2x1 array, got {raw:?}");
        };
        let flat: Vec<f64> = rows.iter().map(|r| as_number(&r[0])).collect();
        assert_eq!(flat, vec![2.0, 4.0]);
    }

    #[test]
    fn index_array_constant_zero_zero_returns_whole_array() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(IndexFn));

        let raw = evaluate_formula("=INDEX({1,2;3,4},0,0)", &wb).unwrap();
        let LiteralValue::Array(rows) = raw else {
            panic!("expected the whole 2x2 array, got {raw:?}");
        };
        let flat: Vec<f64> = rows.iter().flatten().map(as_number).collect();
        assert_eq!(flat, vec![1.0, 2.0, 3.0, 4.0]);
    }

    #[test]
    fn index_array_constant_row_zero_for_single_row_degenerates_to_scalar() {
        // INDEX({1,2,3},0,2): single-row array, entire column 2 -> scalar 2.
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(IndexFn));

        let value = evaluate_formula("=INDEX({1,2,3},0,2)", &wb).unwrap();
        assert_eq!(as_number(&value), 2.0);
    }

    #[test]
    fn index_array_constant_negative_is_ref() {
        let wb = TestWorkbook::new().with_function(std::sync::Arc::new(IndexFn));

        let value = evaluate_formula("=INDEX({1,2,3},-1)", &wb).unwrap();
        match value {
            LiteralValue::Error(err) => assert_eq!(err.kind, ExcelErrorKind::Ref),
            other => panic!("expected #REF!, got {other:?}"),
        }
    }

    #[test]
    fn offset_returns_reference_and_materializes() {
        let wb = TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(1))
            .with_cell_a1("Sheet1", "B2", LiteralValue::Int(5))
            .with_function(std::sync::Arc::new(OffsetFn));
        let ctx = interp(&wb);

        let base = ASTNode::new(
            ASTNodeType::Reference {
                original: "A1".into(),
                reference: ReferenceType::Cell {
                    sheet: None,
                    row: 1,
                    col: 1,
                    row_abs: false,
                    col_abs: false,
                },
            },
            None,
        );
        let dr = ASTNode::new(ASTNodeType::Literal(LiteralValue::Int(1)), None);
        let dc = ASTNode::new(ASTNodeType::Literal(LiteralValue::Int(1)), None);
        let call = ASTNode::new(
            ASTNodeType::Function {
                name: "OFFSET".into(),
                args: vec![base.clone(), dr.clone(), dc.clone()],
            },
            None,
        );

        let r = ctx.evaluate_ast_as_reference(&call).expect("ref ok");
        match r {
            ReferenceType::Cell { row, col, .. } => assert_eq!((row, col), (2, 2)),
            _ => panic!(),
        }

        let args = vec![
            ArgumentHandle::new(&base, &ctx),
            ArgumentHandle::new(&dr, &ctx),
            ArgumentHandle::new(&dc, &ctx),
        ];
        let f = ctx.context.get_function("", "OFFSET").unwrap();
        let v = f
            .dispatch(&args, &ctx.function_context(None))
            .unwrap()
            .into_literal();
        assert_eq!(v, LiteralValue::Number(5.0));
    }

    fn assert_error_kind(value: LiteralValue, expected: ExcelErrorKind) {
        match value {
            LiteralValue::Error(error) => assert_eq!(error.kind, expected),
            other => panic!("expected {expected:?}, got {other:?}"),
        }
    }

    fn position_workbook() -> TestWorkbook {
        TestWorkbook::new()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Int(7))
            .with_cell_a1("Sheet1", "A2", LiteralValue::Int(8))
            .with_cell_a1("Sheet1", "A3", LiteralValue::Int(9))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Empty)
            .with_cell_a1("Sheet1", "C1", LiteralValue::Text("1".into()))
            .with_cell_a1(
                "Sheet1",
                "D1",
                LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
            )
            .with_function(std::sync::Arc::new(IndexFn))
            .with_function(std::sync::Arc::new(OffsetFn))
            .with_function(std::sync::Arc::new(crate::builtins::math::aggregate::SumFn))
    }

    #[test]
    fn offset_blank_boolean_and_numeric_text_arguments_coerce() {
        let wb = position_workbook();
        for (formula, expected) in [
            ("=OFFSET(A1,0,B1)", 7.0),
            ("=OFFSET(A1,B1,0)", 7.0),
            ("=OFFSET(A1,TRUE,0)", 8.0),
            ("=OFFSET(A1,\"1\",0)", 8.0),
            ("=OFFSET(A1,C1,0)", 8.0),
            ("=OFFSET(A1,\" 1 \",0)", 8.0),
            ("=OFFSET(A1,\"50%\",0)", 7.0),
            ("=SUM(OFFSET(A1,0,0,\"2\",1))", 15.0),
            ("=OFFSET(A3,-1.5,0)", 8.0),
        ] {
            assert_eq!(
                evaluate_formula(formula, &wb).unwrap(),
                LiteralValue::Number(expected),
                "{formula}"
            );
        }
    }

    #[test]
    fn offset_non_numeric_text_is_value_and_errors_pass_through() {
        let wb = position_workbook();
        for formula in [
            "=OFFSET(A1,0,\"x\")",
            "=OFFSET(A1,\"TRUE\",0)",
            "=OFFSET(A1,\"inf\",0)",
            "=OFFSET(A1,0,0,\"x\",1)",
        ] {
            assert_error_kind(
                evaluate_formula(formula, &wb).unwrap(),
                ExcelErrorKind::Value,
            );
        }
        assert_error_kind(
            evaluate_formula("=OFFSET(A1,0,D1)", &wb).unwrap(),
            ExcelErrorKind::Div,
        );
    }

    #[test]
    fn offset_blank_size_and_results_past_the_sheet_edge_are_ref() {
        let wb = position_workbook();
        for formula in [
            "=OFFSET(A1,0,0,B1,1)",
            "=OFFSET(A1,0,0,1,B1)",
            "=OFFSET(A1,-1,0)",
            "=OFFSET(A1,2000000,0)",
            "=OFFSET(A1,0,20000)",
            "=OFFSET(A1,1E+300,0)",
            "=OFFSET(A1,1048575,0,2,1)",
        ] {
            assert_error_kind(evaluate_formula(formula, &wb).unwrap(), ExcelErrorKind::Ref);
        }
    }

    #[test]
    fn index_blank_boolean_and_numeric_text_positions_coerce() {
        let wb = position_workbook();
        for (formula, expected) in [
            ("=SUM(INDEX(A1:A3,B1))", 24.0),
            ("=INDEX(A1:A3,\"2\")", 8.0),
            ("=INDEX(A1:A3,TRUE)", 7.0),
            ("=INDEX(A1:A3,C1)", 7.0),
            ("=INDEX({7;8;9},\"2\")", 8.0),
            ("=SUM(INDEX({7;8;9},B1))", 24.0),
        ] {
            assert_eq!(
                evaluate_formula(formula, &wb).unwrap(),
                LiteralValue::Number(expected),
                "{formula}"
            );
        }
        assert_error_kind(
            evaluate_formula("=INDEX(A1:A3,\"x\")", &wb).unwrap(),
            ExcelErrorKind::Value,
        );
    }

    #[test]
    fn index_huge_position_is_ref_without_wrapping() {
        let wb = position_workbook();
        // 2^32 + 1 would narrow to 1 as a u32.
        for formula in [
            "=INDEX(A1:A3,4294967297)",
            "=INDEX(A1:A3,1E+300)",
            "=INDEX({7;8;9},4294967297)",
        ] {
            assert_error_kind(evaluate_formula(formula, &wb).unwrap(), ExcelErrorKind::Ref);
        }
    }
}
