//! Database functions (D-functions)
//!
//! Excel D-functions perform aggregate operations on a database (range with header row)
//! filtering rows that match specified criteria.
//!
//! Implementations:
//! - DSUM(database, field, criteria) - Sums values in field column matching criteria
//! - DAVERAGE(database, field, criteria) - Averages values in field column matching criteria
//! - DCOUNT(database, field, criteria) - Counts numeric cells in field column matching criteria
//! - DMAX(database, field, criteria) - Maximum value in field column matching criteria
//! - DMIN(database, field, criteria) - Minimum value in field column matching criteria
//!
//! Database structure:
//! - First row contains column headers (field names)
//! - Subsequent rows contain data records
//!
//! Field argument:
//! - String matching a column header (case-insensitive)
//! - Number representing 1-based column index
//!
//! Criteria structure:
//! - First row contains column headers (subset of database headers)
//! - Subsequent rows contain criteria values (OR relationship between rows)
//! - Multiple columns in same row have AND relationship
//! - Supports comparison operators (>, <, >=, <=, <>), wildcards (*, ?)

use super::utils::{ARG_ANY_ONE, WorkPoll, coerce_num, criteria_match_for};
use crate::args::{ArgSchema, CriteriaPredicate, parse_database_criteria};
use crate::function::Function;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ExcelError, LiteralValue};
use formualizer_macros::func_caps;
use formualizer_parse::{ASTNode, parse, parser::ReferenceType};
use std::collections::{HashMap, HashSet};

/// Aggregation operation type for database functions
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DAggregate {
    Sum,
    Average,
    Count,
    Max,
    Min,
    Product,
}

/// Resolve the field argument to a 0-based column index within the database.
/// Field can be:
/// - A string matching a column header (case-insensitive)
/// - A number representing 1-based column index
fn resolve_field_index(
    field: &LiteralValue,
    headers: &[LiteralValue],
) -> Result<usize, ExcelError> {
    match field {
        LiteralValue::Text(name) => {
            let name_lower = name.to_lowercase();
            for (i, h) in headers.iter().enumerate() {
                if let LiteralValue::Text(hdr) = h
                    && hdr.to_lowercase() == name_lower
                {
                    return Ok(i);
                }
            }
            Err(ExcelError::new_value()
                .with_message(format!("Field '{}' not found in database headers", name)))
        }
        LiteralValue::Number(n) => {
            let idx = *n as i64;
            if idx < 1 || idx as usize > headers.len() {
                return Err(ExcelError::new_value().with_message(format!(
                    "Field index {} out of range (1-{})",
                    idx,
                    headers.len()
                )));
            }
            Ok((idx - 1) as usize)
        }
        LiteralValue::Int(i) => {
            if *i < 1 || *i as usize > headers.len() {
                return Err(ExcelError::new_value().with_message(format!(
                    "Field index {} out of range (1-{})",
                    i,
                    headers.len()
                )));
            }
            Ok((*i - 1) as usize)
        }
        _ => Err(ExcelError::new_value().with_message("Field must be text or number")),
    }
}

fn resolve_count_field(
    arg: &ArgumentHandle<'_, '_>,
    headers: &[LiteralValue],
) -> Result<Option<usize>, ExcelError> {
    if arg.is_omitted_slot() {
        return Ok(None);
    }
    match arg.value()?.into_literal() {
        LiteralValue::Empty => Ok(None),
        value => resolve_field_index(&value, headers).map(Some),
    }
}

enum Criterion {
    Field {
        column: usize,
        predicate: CriteriaPredicate,
    },
    Formula {
        ast: ASTNode,
        cell: crate::CellRef,
    },
}

/// One AND group, or `None` when the group cannot match any record.
type CriteriaRow = Option<Vec<Criterion>>;

/// The database column each criteria label names: the first database header
/// equal to it ignoring case. `crit_names` holds the lowercased labels, `None`
/// for a blank or non-text header.
///
/// Linear in both widths: the database headers are read once, and only
/// until every label is found, as a scan per label would stop.
fn map_criteria_labels(
    crit_names: &[Option<String>],
    db_headers: &[LiteralValue],
    poll: &mut WorkPoll,
) -> Result<Vec<Option<usize>>, ExcelError> {
    let mut pending: HashSet<&str> = crit_names.iter().flatten().map(String::as_str).collect();
    let mut found: HashMap<&str, usize> = HashMap::with_capacity(pending.len());
    for (i, h) in db_headers.iter().enumerate() {
        if pending.is_empty() {
            break;
        }
        poll.tick()?;
        if let LiteralValue::Text(hdr) = h
            && let Some(name) = pending.take(hdr.to_lowercase().as_str())
        {
            found.insert(name, i);
        }
    }
    Ok(crit_names
        .iter()
        .map(|name| name.as_deref().and_then(|name| found.get(name).copied()))
        .collect())
}

/// Parse criteria range into a list of criteria rows.
/// Multiple rows have OR relationship; columns within a row have AND relationship.
///
/// A formula in a column without a matching database header is evaluated
/// for each record with relative rows shifted from the first record.
fn parse_criteria_range(
    criteria_view: &crate::engine::range_view::RangeView<'_>,
    db_headers: &[LiteralValue],
    ctx: &dyn FunctionContext<'_>,
    poll: &mut WorkPoll,
) -> Result<Vec<CriteriaRow>, ExcelError> {
    let (crit_rows, crit_cols) = criteria_view.dims();
    if crit_rows < 1 || crit_cols < 1 {
        return Ok(vec![]);
    }

    // First row is criteria headers - map to database column indices.
    // A blank or non-text header is not a database label.
    let mut crit_names: Vec<Option<String>> = Vec::with_capacity(crit_cols);
    for c in 0..crit_cols {
        poll.tick()?;
        crit_names.push(match criteria_view.get_cell(0, c) {
            LiteralValue::Text(name) => Some(name.to_lowercase()),
            _ => None,
        });
    }
    let crit_col_map = map_criteria_labels(&crit_names, db_headers, poll)?;

    let origin = if criteria_view.is_sheet_backed() && crit_col_map.contains(&None) {
        let reference = ReferenceType::cell(
            Some(criteria_view.sheet_name().to_owned()),
            criteria_view.start_row() as u32 + 1,
            criteria_view.start_col() as u32 + 1,
        );
        ctx.inspect_reference(&reference)?
            .and_then(|info| info.first_cell)
    } else {
        None
    };

    // Parse criteria rows (starting from row 1)
    let mut criteria_rows = Vec::new();
    for r in 1..crit_rows {
        let mut row_criteria = Vec::new();
        let mut has_any_criteria = false;
        let mut never = false;

        for (c, db_col) in crit_col_map.iter().enumerate() {
            poll.tick()?;
            if db_col.is_none()
                && let Some(origin) = origin
            {
                let coord = crate::Coord::new(
                    origin.coord.row() + r as u32,
                    origin.coord.col() + c as u32,
                    false,
                    false,
                );
                let cell = crate::CellRef::new(origin.sheet_id, coord);
                if let Some(formula) = ctx.formula_text_at_cell(cell)? {
                    has_any_criteria = true;
                    match parse(&formula) {
                        Ok(ast) => row_criteria.push(Criterion::Formula { ast, cell }),
                        Err(_) => never = true,
                    }
                    continue;
                }
            }

            let crit_val = criteria_view.get_cell(r, c);
            if matches!(crit_val, LiteralValue::Empty) {
                continue;
            }

            has_any_criteria = true;
            if let Some(column) = db_col {
                let predicate =
                    parse_database_criteria(&crit_val, criteria_view.sheet().date_system)?;
                row_criteria.push(Criterion::Field {
                    column: *column,
                    predicate,
                });
            } else if !matches!(crit_val, LiteralValue::Boolean(true)) {
                never = true;
            }
        }

        if has_any_criteria {
            criteria_rows.push(if never { None } else { Some(row_criteria) });
        }
    }

    Ok(criteria_rows)
}

/// Test OR groups in order, evaluating each group as an AND of its criteria.
fn row_matches_criteria(
    db_view: &crate::engine::range_view::RangeView<'_>,
    row: usize,
    criteria_rows: &[CriteriaRow],
    criteria_arg: &ArgumentHandle<'_, '_>,
    criteria_sheet: &str,
    poll: &mut WorkPoll,
) -> Result<bool, ExcelError> {
    poll.tick()?;
    if criteria_rows.is_empty() {
        return Ok(true);
    }
    'groups: for group in criteria_rows.iter().flatten() {
        for criterion in group {
            let matches = match criterion {
                Criterion::Field { column, predicate } => {
                    poll.tick()?;
                    criteria_match_for(
                        predicate,
                        &db_view.get_cell(row, *column),
                        db_view.sheet().date_system,
                    )
                }
                Criterion::Formula { ast, cell } => {
                    // One evaluation can cost anything, so the limits are
                    // checked before each one, as for a LAMBDA call.
                    poll.tick_and_poll()?;
                    match criteria_arg.evaluate_cell_formula_with_row_offset(
                        ast,
                        criteria_sheet,
                        *cell,
                        row - 1,
                    ) {
                        Ok(LiteralValue::Boolean(true)) => true,
                        Err(error) | Ok(LiteralValue::Error(error))
                            if super::logical_ext::is_live_fault(&error) =>
                        {
                            return Err(error);
                        }
                        _ => false,
                    }
                }
            };
            if !matches {
                continue 'groups;
            }
        }
        return Ok(true);
    }
    Ok(false)
}

/// Resolve a database or criteria argument to a range. An error argument
/// (for example a defined name whose formula is `#REF!`) is returned as that
/// error; any other non-range value is `#VALUE!`.
fn resolve_table_arg<'a, 'b>(
    arg: &ArgumentHandle<'a, 'b>,
    database: bool,
) -> Result<crate::engine::range_view::RangeView<'b>, ExcelError> {
    let view = if database {
        arg.range_view_or_scalar()
    } else {
        arg.range_view()
    };
    match view {
        // A name or expression that evaluates to an error arrives as a 1x1
        // view of that error.
        Ok(v) => match v.as_1x1() {
            Some(LiteralValue::Error(e)) => Err(e),
            _ => Ok(v),
        },
        Err(_) => match arg.value()?.into_literal() {
            // Dates in the array are read in the workbook's date system, as
            // the criteria compare them in it.
            LiteralValue::Array(arr) => Ok(crate::engine::range_view::RangeView::from_owned_rows(
                arr,
                arg.date_system(),
            )),
            LiteralValue::Error(e) => Err(e),
            _ => Err(ExcelError::new_value().with_message(if database {
                "Database must be a range or array"
            } else {
                "Criteria must be a range or array"
            })),
        },
    }
}

/// Core evaluation function for all D-functions.
fn eval_d_function<'a, 'b>(
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
    agg_type: DAggregate,
) -> Result<CalcValue<'b>, ExcelError> {
    if args.len() != 3 {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value().with_message(format!(
                "D-function expects 3 arguments, got {}",
                args.len()
            )),
        )));
    }

    // Get database range
    let db_view = match resolve_table_arg(&args[0], true) {
        Ok(v) => v,
        Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
    };

    let (db_rows, db_cols) = db_view.dims();
    if db_rows < 2 || db_cols < 1 {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value()
                .with_message("Database must have headers and at least one data row"),
        )));
    }

    // Get database headers (first row)
    let headers: Vec<LiteralValue> = (0..db_cols).map(|c| db_view.get_cell(0, c)).collect();

    // Get field argument and resolve to column index
    let field_idx = if agg_type == DAggregate::Count {
        resolve_count_field(&args[1], &headers)?
    } else {
        Some(resolve_field_index(
            &args[1].value()?.into_literal(),
            &headers,
        )?)
    };

    // Get criteria range
    let crit_view = match resolve_table_arg(&args[2], false) {
        Ok(v) => v,
        Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
    };

    // Parse criteria
    let mut poll = WorkPoll::new(ctx.cancellation_token());
    let criteria_rows = parse_criteria_range(&crit_view, &headers, ctx, &mut poll)?;

    // Collect matching values from the field column
    let mut values: Vec<f64> = Vec::new();
    let mut matching_records = 0;

    // Iterate over data rows (starting from row 1, skipping header)
    for row in 1..db_rows {
        if row_matches_criteria(
            &db_view,
            row,
            &criteria_rows,
            &args[2],
            crit_view.sheet_name(),
            &mut poll,
        )? {
            let Some(field_idx) = field_idx else {
                matching_records += 1;
                continue;
            };
            let cell_val = db_view.get_cell(row, field_idx);

            // For DCOUNT, only count numeric cells
            // For other functions, try to coerce to number
            match &cell_val {
                LiteralValue::Number(n) => values.push(*n),
                LiteralValue::Int(i) => values.push(*i as f64),
                LiteralValue::Boolean(b) => {
                    // Include booleans for DCOUNT only when explicitly numeric context
                    if agg_type != DAggregate::Count {
                        values.push(if *b { 1.0 } else { 0.0 });
                    }
                }
                LiteralValue::Empty => {
                    // Empty cells are skipped for all D-functions
                }
                LiteralValue::Text(s) => {
                    // Try numeric coercion for text
                    if let Ok(n) = coerce_num(&cell_val) {
                        values.push(n);
                    }
                    // Non-numeric text is skipped
                }
                LiteralValue::Error(e) => {
                    // Propagate errors
                    return Ok(CalcValue::Scalar(LiteralValue::Error(e.clone())));
                }
                _ => {}
            }
        }
    }

    // Compute aggregate result
    let result = match agg_type {
        DAggregate::Sum => {
            // `Iterator::sum` of no f64 values is -0.0; Excel has no negative zero.
            let sum = values.iter().fold(0.0, |acc, v| acc + v);
            LiteralValue::Number(sum)
        }
        DAggregate::Average => {
            if values.is_empty() {
                LiteralValue::Error(ExcelError::new_div())
            } else {
                let sum: f64 = values.iter().sum();
                LiteralValue::Number(sum / values.len() as f64)
            }
        }
        DAggregate::Count => {
            // DCOUNT counts only numeric cells
            LiteralValue::Number((values.len() + matching_records) as f64)
        }
        DAggregate::Max => {
            if values.is_empty() {
                LiteralValue::Number(0.0)
            } else {
                let max = values.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
                LiteralValue::Number(max)
            }
        }
        DAggregate::Min => {
            if values.is_empty() {
                LiteralValue::Number(0.0)
            } else {
                let min = values.iter().cloned().fold(f64::INFINITY, f64::min);
                LiteralValue::Number(min)
            }
        }
        DAggregate::Product => {
            if values.is_empty() {
                LiteralValue::Number(0.0)
            } else {
                let product: f64 = values.iter().product();
                LiteralValue::Number(product)
            }
        }
    };

    Ok(CalcValue::Scalar(result))
}

/// Statistical operation type for database variance/stdev functions
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DStatOp {
    VarSample,   // DVAR - sample variance (n-1 denominator)
    VarPop,      // DVARP - population variance (n denominator)
    StdevSample, // DSTDEV - sample standard deviation (n-1 denominator)
    StdevPop,    // DSTDEVP - population standard deviation (n denominator)
}

/// Core evaluation function for database statistical functions (DVAR, DVARP, DSTDEV, DSTDEVP).
fn eval_d_stat_function<'a, 'b>(
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
    stat_op: DStatOp,
) -> Result<CalcValue<'b>, ExcelError> {
    if args.len() != 3 {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value().with_message(format!(
                "D-function expects 3 arguments, got {}",
                args.len()
            )),
        )));
    }

    // Get database range
    let db_view = match resolve_table_arg(&args[0], true) {
        Ok(v) => v,
        Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
    };

    let (db_rows, db_cols) = db_view.dims();
    if db_rows < 2 || db_cols < 1 {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value()
                .with_message("Database must have headers and at least one data row"),
        )));
    }

    // Get database headers (first row)
    let headers: Vec<LiteralValue> = (0..db_cols).map(|c| db_view.get_cell(0, c)).collect();

    // Get field argument and resolve to column index
    let field_val = args[1].value()?.into_literal();
    let field_idx = resolve_field_index(&field_val, &headers)?;

    // Get criteria range
    let crit_view = match resolve_table_arg(&args[2], false) {
        Ok(v) => v,
        Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
    };

    // Parse criteria
    let mut poll = WorkPoll::new(ctx.cancellation_token());
    let criteria_rows = parse_criteria_range(&crit_view, &headers, ctx, &mut poll)?;

    // Collect matching numeric values from the field column
    let mut values: Vec<f64> = Vec::new();

    for row in 1..db_rows {
        if row_matches_criteria(
            &db_view,
            row,
            &criteria_rows,
            &args[2],
            crit_view.sheet_name(),
            &mut poll,
        )? {
            let cell_val = db_view.get_cell(row, field_idx);

            match &cell_val {
                LiteralValue::Number(n) => values.push(*n),
                LiteralValue::Int(i) => values.push(*i as f64),
                LiteralValue::Boolean(b) => {
                    values.push(if *b { 1.0 } else { 0.0 });
                }
                LiteralValue::Text(s) => {
                    if let Ok(n) = coerce_num(&cell_val) {
                        values.push(n);
                    }
                }
                LiteralValue::Error(e) => {
                    return Ok(CalcValue::Scalar(LiteralValue::Error(e.clone())));
                }
                _ => {}
            }
        }
    }

    // Compute statistical result
    let result = match stat_op {
        DStatOp::VarSample | DStatOp::StdevSample => {
            // Sample variance/stdev requires at least 2 values
            if values.len() < 2 {
                LiteralValue::Error(ExcelError::new_div())
            } else {
                let n = values.len() as f64;
                let mean = values.iter().sum::<f64>() / n;
                let variance = values.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0);
                if matches!(stat_op, DStatOp::VarSample) {
                    LiteralValue::Number(variance)
                } else {
                    LiteralValue::Number(variance.sqrt())
                }
            }
        }
        DStatOp::VarPop | DStatOp::StdevPop => {
            // Population variance/stdev requires at least 1 value
            if values.is_empty() {
                LiteralValue::Error(ExcelError::new_div())
            } else {
                let n = values.len() as f64;
                let mean = values.iter().sum::<f64>() / n;
                let variance = values.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n;
                if matches!(stat_op, DStatOp::VarPop) {
                    LiteralValue::Number(variance)
                } else {
                    LiteralValue::Number(variance.sqrt())
                }
            }
        }
    };

    Ok(CalcValue::Scalar(result))
}

/// Core evaluation function for DGET - returns single value matching criteria.
fn eval_dget<'a, 'b>(
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Result<CalcValue<'b>, ExcelError> {
    if args.len() != 3 {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value()
                .with_message(format!("DGET expects 3 arguments, got {}", args.len())),
        )));
    }

    // Get database range
    let db_view = match resolve_table_arg(&args[0], true) {
        Ok(v) => v,
        Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
    };

    let (db_rows, db_cols) = db_view.dims();
    if db_rows < 2 || db_cols < 1 {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value()
                .with_message("Database must have headers and at least one data row"),
        )));
    }

    // Get database headers (first row)
    let headers: Vec<LiteralValue> = (0..db_cols).map(|c| db_view.get_cell(0, c)).collect();

    // Get field argument and resolve to column index
    let field_val = args[1].value()?.into_literal();
    let field_idx = resolve_field_index(&field_val, &headers)?;

    // Get criteria range
    let crit_view = match resolve_table_arg(&args[2], false) {
        Ok(v) => v,
        Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
    };

    // Parse criteria
    let mut poll = WorkPoll::new(ctx.cancellation_token());
    let criteria_rows = parse_criteria_range(&crit_view, &headers, ctx, &mut poll)?;

    // Find matching values
    let mut matching_values: Vec<LiteralValue> = Vec::new();

    for row in 1..db_rows {
        if row_matches_criteria(
            &db_view,
            row,
            &criteria_rows,
            &args[2],
            crit_view.sheet_name(),
            &mut poll,
        )? {
            let field_value = db_view.get_cell(row, field_idx);
            // DGET ignores records whose selected field is genuinely blank.
            // An explicit empty string is still a value and must be retained.
            if !matches!(field_value, LiteralValue::Empty) {
                matching_values.push(field_value);
            }
        }
    }

    // DGET returns:
    // - #VALUE! if no match
    // - #NUM! if more than one match
    // - The single value if exactly one match
    let result = if matching_values.is_empty() {
        LiteralValue::Error(ExcelError::new_value().with_message("No record matches criteria"))
    } else if matching_values.len() > 1 {
        LiteralValue::Error(
            ExcelError::new_num().with_message("More than one record matches criteria"),
        )
    } else {
        matching_values.into_iter().next().unwrap()
    };

    Ok(CalcValue::Scalar(result))
}

/// Core evaluation function for DCOUNTA - counts non-blank cells matching criteria.
fn eval_dcounta<'a, 'b>(
    args: &[ArgumentHandle<'a, 'b>],
    ctx: &dyn FunctionContext<'b>,
) -> Result<CalcValue<'b>, ExcelError> {
    if args.len() != 3 {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value()
                .with_message(format!("DCOUNTA expects 3 arguments, got {}", args.len())),
        )));
    }

    // Get database range
    let db_view = match resolve_table_arg(&args[0], true) {
        Ok(v) => v,
        Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
    };

    let (db_rows, db_cols) = db_view.dims();
    if db_rows < 2 || db_cols < 1 {
        return Ok(CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new_value()
                .with_message("Database must have headers and at least one data row"),
        )));
    }

    // Get database headers (first row)
    let headers: Vec<LiteralValue> = (0..db_cols).map(|c| db_view.get_cell(0, c)).collect();

    // Get field argument and resolve to column index
    let field_idx = resolve_count_field(&args[1], &headers)?;

    // Get criteria range
    let crit_view = match resolve_table_arg(&args[2], false) {
        Ok(v) => v,
        Err(e) => return Ok(CalcValue::Scalar(LiteralValue::Error(e))),
    };

    // Parse criteria
    let mut poll = WorkPoll::new(ctx.cancellation_token());
    let criteria_rows = parse_criteria_range(&crit_view, &headers, ctx, &mut poll)?;

    // Count non-blank cells in matching rows
    let mut count = 0;

    for row in 1..db_rows {
        if row_matches_criteria(
            &db_view,
            row,
            &criteria_rows,
            &args[2],
            crit_view.sheet_name(),
            &mut poll,
        )? {
            let Some(field_idx) = field_idx else {
                count += 1;
                continue;
            };
            let cell_val = db_view.get_cell(row, field_idx);

            // DCOUNTA counts all non-blank cells (unlike DCOUNT which only counts numbers)
            match &cell_val {
                LiteralValue::Empty => {
                    // Empty cells are NOT counted
                }
                LiteralValue::Error(e) => {
                    // Propagate errors
                    return Ok(CalcValue::Scalar(LiteralValue::Error(e.clone())));
                }
                _ => {
                    // All other values (numbers, non-empty text, booleans) are counted
                    count += 1;
                }
            }
        }
    }

    Ok(CalcValue::Scalar(LiteralValue::Number(count as f64)))
}

/* ─────────────────────────── DSUM ──────────────────────────── */
#[derive(Debug)]
pub struct DSumFn;

/// Sums values in a database field for records that match criteria.
///
/// `DSUM` filters database rows using a criteria range, then adds the selected field values.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are evaluated with OR semantics; populated criteria columns within one row are ANDed.
/// - `field` resolves by case-insensitive header text or 1-based column index; unknown headers and out-of-range indexes return `#VALUE!`.
/// - Non-numeric values in the target field are ignored unless they coerce to numbers.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Sum revenue for East or West regions"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "West"
///   G3: "East"
/// formula: "=DSUM(A1:E7, \"Revenue\", G1:G3)"
/// expected: 415500
/// ```
///
/// ```yaml,sandbox
/// title: "Sum revenue by field index with numeric criteria"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Units"
///   G2: ">20"
/// formula: "=DSUM(A1:E7, 5, G1:G2)"
/// expected: 488500
/// ```
///
/// ```yaml,docs
/// related:
///   - DAVERAGE
///   - DCOUNT
///   - SUMIFS
/// faq:
///   - q: "How are multiple criteria rows interpreted in DSUM?"
///     a: "Each criteria row is an OR branch, while multiple populated criteria columns in one row are combined with AND."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DSUM
/// Type: DSumFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DSUM(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DSumFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DSUM"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_function(args, ctx, DAggregate::Sum)
    }
}

/* ─────────────────────────── DAVERAGE ──────────────────────────── */
#[derive(Debug)]
pub struct DAverageFn;

/// Returns the arithmetic mean of values in a database field for matching records.
///
/// `DAVERAGE` applies criteria filtering first, then averages the numeric values in `field`.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are OR conditions, while criteria columns in the same row are AND conditions.
/// - `field` can be a case-insensitive header name or a 1-based column index; invalid field resolution returns `#VALUE!`.
/// - If no numeric values match, the function returns `#DIV/0!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Average units for Gadget sales"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Product"
///   G2: "Gadget"
/// formula: "=DAVERAGE(A1:E7, \"Units\", G1:G2)"
/// expected: 29
/// ```
///
/// ```yaml,sandbox
/// title: "Average revenue for West or South regions"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "West"
///   G3: "South"
/// formula: "=DAVERAGE(A1:E7, 5, G1:G3)"
/// expected: 97000
/// ```
///
/// ```yaml,docs
/// related:
///   - DSUM
///   - DCOUNT
///   - AVERAGEIFS
/// faq:
///   - q: "What happens if criteria match rows but field values are non-numeric?"
///     a: "DAVERAGE skips non-numeric values and returns #DIV/0! if no numeric values remain after filtering."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DAVERAGE
/// Type: DAverageFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DAVERAGE(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DAverageFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DAVERAGE"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_function(args, ctx, DAggregate::Average)
    }
}

/* ─────────────────────────── DCOUNT ──────────────────────────── */
#[derive(Debug)]
pub struct DCountFn;

/// Counts numeric cells in a database field for records matching criteria.
///
/// `DCOUNT` ignores non-numeric values in the selected field even when the row itself matches.
///
/// # Remarks
/// - An omitted or blank field counts matching records.
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are ORed, and criteria columns inside a single row are ANDed.
/// - `field` header lookup is case-insensitive, and numeric `field` uses 1-based indexing; unresolved headers or invalid indexes return `#VALUE!`.
/// - Only numeric field values contribute to the count.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Count numeric revenue entries in East region"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "East"
/// formula: "=DCOUNT(A1:E7, \"Revenue\", G1:G2)"
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Count numeric units for Widget or Service products"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Product"
///   G2: "Widget"
///   G3: "Service"
/// formula: "=DCOUNT(A1:E7, 4, G1:G3)"
/// expected: 4
/// ```
///
/// ```yaml,docs
/// related:
///   - DCOUNTA
///   - DSUM
///   - COUNTIFS
/// faq:
///   - q: "Does DCOUNT count text values that look like numbers?"
///     a: "Only values resolved as numeric in the target field are counted; true non-numeric text is ignored."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DCOUNT
/// Type: DCountFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DCOUNT(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DCountFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DCOUNT"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_function(args, ctx, DAggregate::Count)
    }
}

/* ─────────────────────────── DMAX ──────────────────────────── */
#[derive(Debug)]
pub struct DMaxFn;

/// Returns the largest value in a database field for records matching criteria.
///
/// `DMAX` scans the filtered records and returns the maximum numeric value found in `field`.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are OR conditions; multiple non-empty criteria columns in one row are AND conditions.
/// - `field` can be a case-insensitive header string or a 1-based column index; failed resolution returns `#VALUE!`.
/// - If no numeric values are matched, this implementation returns `0`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Maximum revenue for West or South"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "West"
///   G3: "South"
/// formula: "=DMAX(A1:E7, \"Revenue\", G1:G3)"
/// expected: 126000
/// ```
///
/// ```yaml,sandbox
/// title: "Maximum units for Widget deals"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Product"
///   G2: "Widget"
/// formula: "=DMAX(A1:E7, 4, G1:G2)"
/// expected: 24
/// ```
///
/// ```yaml,docs
/// related:
///   - DMIN
///   - DGET
///   - MAXIFS
/// faq:
///   - q: "What does DMAX return when no numeric field values match criteria?"
///     a: "This implementation returns 0 when the filtered set has no numeric values."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DMAX
/// Type: DMaxFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DMAX(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DMaxFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DMAX"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_function(args, ctx, DAggregate::Max)
    }
}

/* ─────────────────────────── DMIN ──────────────────────────── */
#[derive(Debug)]
pub struct DMinFn;

/// Returns the smallest value in a database field for records matching criteria.
///
/// `DMIN` applies criteria filtering and then evaluates the minimum numeric value from `field`.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are ORed together; criteria columns on the same row are ANDed.
/// - `field` resolves from a case-insensitive header label or 1-based index, and invalid resolution yields `#VALUE!`.
/// - If no numeric values are matched, this implementation returns `0`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Minimum revenue for East or West"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "East"
///   G3: "West"
/// formula: "=DMIN(A1:E7, \"Revenue\", G1:G3)"
/// expected: 46000
/// ```
///
/// ```yaml,sandbox
/// title: "Minimum units where revenue exceeds 100000"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Revenue"
///   G2: ">100000"
/// formula: "=DMIN(A1:E7, 4, G1:G2)"
/// expected: 22
/// ```
///
/// ```yaml,docs
/// related:
///   - DMAX
///   - DGET
///   - MINIFS
/// faq:
///   - q: "How are mixed criteria (text plus numeric operators) handled in DMIN?"
///     a: "Criteria are parsed per criteria cell, then applied as AND within row and OR across rows before the minimum is chosen."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DMIN
/// Type: DMinFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DMIN(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DMinFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DMIN"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_function(args, ctx, DAggregate::Min)
    }
}

/* ─────────────────────────── DPRODUCT ──────────────────────────── */
#[derive(Debug)]
pub struct DProductFn;

/// Multiplies values in a database field for records that satisfy criteria.
///
/// `DPRODUCT` filters the database first, then returns the product of numeric values in `field`.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are evaluated as OR alternatives; criteria columns in one row are AND constraints.
/// - `field` resolves via case-insensitive header text or 1-based column index; unresolved field references return `#VALUE!`.
/// - If no numeric values match, this implementation returns `0`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Product of units in North or South"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "North"
///   G3: "South"
/// formula: "=DPRODUCT(A1:E7, \"Units\", G1:G3)"
/// expected: 486
/// ```
///
/// ```yaml,sandbox
/// title: "Product of units for East or West by index field"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "East"
///   G3: "West"
/// formula: "=DPRODUCT(A1:E7, 4, G1:G3)"
/// expected: 196416
/// ```
///
/// ```yaml,docs
/// related:
///   - DSUM
///   - DCOUNT
///   - PRODUCT
/// faq:
///   - q: "What result does DPRODUCT return if no numeric records match?"
///     a: "This implementation returns 0 when no numeric field values remain after criteria filtering."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DPRODUCT
/// Type: DProductFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DPRODUCT(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DProductFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DPRODUCT"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_function(args, ctx, DAggregate::Product)
    }
}

/* ─────────────────────────── DSTDEV ──────────────────────────── */
#[derive(Debug)]
pub struct DStdevFn;

/// Returns the sample standard deviation of a database field for matching records.
///
/// `DSTDEV` computes standard deviation with the sample denominator (`n - 1`) after criteria filtering.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows represent OR branches; criteria columns in each row are combined with AND.
/// - `field` is resolved by case-insensitive header text or 1-based column index; invalid field resolution returns `#VALUE!`.
/// - At least two numeric values must match criteria, otherwise the result is `#DIV/0!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Sample stdev of units for East or West"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "East"
///   G3: "West"
/// formula: "=DSTDEV(A1:E7, \"Units\", G1:G3)"
/// expected: 7.847504911329036
/// ```
///
/// ```yaml,sandbox
/// title: "Sample stdev of widget revenue"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Product"
///   G2: "Widget"
/// formula: "=DSTDEV(A1:E7, 5, G1:G2)"
/// expected: 19756.85535031659
/// ```
///
/// ```yaml,docs
/// related:
///   - DSTDEVP
///   - DVAR
///   - STDEV.S
/// faq:
///   - q: "Why does DSTDEV return #DIV/0! with one matching row?"
///     a: "DSTDEV uses sample statistics and needs at least two numeric matches for an n-1 denominator."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DSTDEV
/// Type: DStdevFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DSTDEV(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DStdevFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DSTDEV"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_stat_function(args, ctx, DStatOp::StdevSample)
    }
}

/* ─────────────────────────── DSTDEVP ──────────────────────────── */
#[derive(Debug)]
pub struct DStdevPFn;

/// Returns the population standard deviation of a database field for matching records.
///
/// `DSTDEVP` computes standard deviation with the population denominator (`n`) after criteria filtering.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are OR branches, and each row's populated criteria columns are ANDed.
/// - `field` can be a case-insensitive header label or 1-based index; invalid lookup returns `#VALUE!`.
/// - At least one numeric value must match criteria, otherwise the result is `#DIV/0!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Population stdev of units for East or West"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "East"
///   G3: "West"
/// formula: "=DSTDEVP(A1:E7, \"Units\", G1:G3)"
/// expected: 6.796138609534093
/// ```
///
/// ```yaml,sandbox
/// title: "Population stdev of widget revenue"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Product"
///   G2: "Widget"
/// formula: "=DSTDEVP(A1:E7, 5, G1:G2)"
/// expected: 16131.404843417147
/// ```
///
/// ```yaml,docs
/// related:
///   - DSTDEV
///   - DVARP
///   - STDEV.P
/// faq:
///   - q: "When should I prefer DSTDEVP over DSTDEV?"
///     a: "Use DSTDEVP when matching rows represent the full population; DSTDEV is for samples."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DSTDEVP
/// Type: DStdevPFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DSTDEVP(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DStdevPFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DSTDEVP"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_stat_function(args, ctx, DStatOp::StdevPop)
    }
}

/* ─────────────────────────── DVAR ──────────────────────────── */
#[derive(Debug)]
pub struct DVarFn;

/// Returns the sample variance of a database field for records matching criteria.
///
/// `DVAR` filters records first, then computes variance using the sample denominator (`n - 1`).
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are OR alternatives; criteria columns within each row are AND constraints.
/// - `field` can be resolved by case-insensitive header text or 1-based index; unresolved fields return `#VALUE!`.
/// - At least two numeric values must match criteria, otherwise the function returns `#DIV/0!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Sample variance of units for East or West"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "East"
///   G3: "West"
/// formula: "=DVAR(A1:E7, \"Units\", G1:G3)"
/// expected: 61.583333333333336
/// ```
///
/// ```yaml,sandbox
/// title: "Sample variance of widget revenue"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Product"
///   G2: "Widget"
/// formula: "=DVAR(A1:E7, 5, G1:G2)"
/// expected: 390333333.3333333
/// ```
///
/// ```yaml,docs
/// related:
///   - DVARP
///   - DSTDEV
///   - VAR.S
/// faq:
///   - q: "Does DVAR use sample or population variance math?"
///     a: "DVAR uses sample variance with an n-1 denominator and returns #DIV/0! when fewer than two numeric rows match."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DVAR
/// Type: DVarFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DVAR(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DVarFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DVAR"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_stat_function(args, ctx, DStatOp::VarSample)
    }
}

/* ─────────────────────────── DVARP ──────────────────────────── */
#[derive(Debug)]
pub struct DVarPFn;

/// Returns the population variance of a database field for records matching criteria.
///
/// `DVARP` computes variance with the population denominator (`n`) over filtered records.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are OR branches; populated criteria cells in the same row are combined with AND.
/// - `field` accepts case-insensitive header text or 1-based index; bad field/header resolution returns `#VALUE!`.
/// - At least one numeric value must match criteria, otherwise the function returns `#DIV/0!`.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Population variance of units for East or West"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "East"
///   G3: "West"
/// formula: "=DVARP(A1:E7, \"Units\", G1:G3)"
/// expected: 46.1875
/// ```
///
/// ```yaml,sandbox
/// title: "Population variance of widget revenue"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Product"
///   G2: "Widget"
/// formula: "=DVARP(A1:E7, 5, G1:G2)"
/// expected: 260222222.2222222
/// ```
///
/// ```yaml,docs
/// related:
///   - DVAR
///   - DSTDEVP
///   - VAR.P
/// faq:
///   - q: "Why can DVARP return a value with only one matched row?"
///     a: "Population variance divides by n, so one numeric match yields a defined result instead of #DIV/0!."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DVARP
/// Type: DVarPFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DVARP(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DVarPFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DVARP"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_d_stat_function(args, ctx, DStatOp::VarPop)
    }
}

/* ─────────────────────────── DGET ──────────────────────────── */
#[derive(Debug)]
pub struct DGetFn;

/// Returns a single field value from the only record that matches criteria.
///
/// `DGET` is useful for keyed lookups where criteria are expected to identify exactly one record.
///
/// # Remarks
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - Criteria rows are OR alternatives; criteria columns inside one row are AND predicates.
/// - `field` resolves from a case-insensitive header name or 1-based index; unresolved field/header references return `#VALUE!`.
/// - Returns `#VALUE!` when no records match and `#NUM!` when multiple records match.
///
/// # Examples
///
/// ```yaml,sandbox
/// title: "Get salesperson for a unique North Widget record"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   H1: "Product"
///   G2: "North"
///   H2: "Widget"
/// formula: "=DGET(A1:E7, \"Salesperson\", G1:H2)"
/// expected: "Kim"
/// ```
///
/// ```yaml,sandbox
/// title: "Multiple matches return NUM error"
/// grid:
///   A1: "Region"
///   B1: "Salesperson"
///   C1: "Product"
///   D1: "Units"
///   E1: "Revenue"
///   A2: "West"
///   B2: "Diaz"
///   C2: "Widget"
///   D2: 24
///   E2: 126000
///   A3: "East"
///   B3: "Patel"
///   C3: "Gadget"
///   D3: 31
///   E3: 142500
///   A4: "North"
///   B4: "Kim"
///   C4: "Widget"
///   D4: 18
///   E4: 87000
///   A5: "West"
///   B5: "Ramos"
///   C5: "Service"
///   D5: 12
///   E5: 46000
///   A6: "South"
///   B6: "Lee"
///   C6: "Gadget"
///   D6: 27
///   E6: 119000
///   A7: "East"
///   B7: "Noor"
///   C7: "Widget"
///   D7: 22
///   E7: 101000
///   G1: "Region"
///   G2: "East"
/// formula: "=DGET(A1:E7, 5, G1:G2)"
/// expected: "#NUM!"
/// ```
///
/// ```yaml,docs
/// related:
///   - DSUM
///   - DCOUNT
///   - XLOOKUP
/// faq:
///   - q: "Why does DGET fail when criteria match two rows?"
///     a: "DGET requires exactly one matching record; multiple matches produce #NUM! and zero matches produce #VALUE!."
/// ```
///
/// [formualizer-docgen:schema:start]
/// Name: DGET
/// Type: DGetFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DGET(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DGetFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DGET"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_dget(args, ctx)
    }
}

/* ─────────────────────────── DCOUNTA ──────────────────────────── */
#[derive(Debug)]
pub struct DCountAFn;
/// Counts non-blank values in a database field for records matching criteria.
///
/// # Remarks
/// - An omitted or blank field counts matching records.
/// - An equality criterion for a date or number (`"10/26/1999"`, `"36459"`, `36459`) also
///   matches text cells holding that date; `<>` and ordering criteria do not read date text.
/// - `DCOUNTA` counts both text and numeric non-empty values.
/// - Criteria rows are OR-ed; criteria columns in the same row are AND-ed.
/// - Blank cells are excluded from the count.
///
/// # Examples
/// ```yaml,sandbox
/// title: "Count non-blank names where score > 80"
/// grid:
///   A1: "Name"
///   B1: "Score"
///   A2: "Ana"
///   B2: 92
///   A3: "Bo"
///   B3: 75
///   A4: "Cy"
///   B4: 88
///   D1: "Score"
///   D2: ">80"
/// formula: "=DCOUNTA(A1:B4,\"Name\",D1:D2)"
/// expected: 2
/// ```
///
/// ```yaml,sandbox
/// title: "Count X, Y and the stored empty string as three entries"
/// grid:
///   A1: "Item"
///   A2: "X"
///   A3: "Y"
///   A4: ""
///   C1: "Item"
/// formula: "=DCOUNTA(A1:A4,\"Item\",C1:C1)"
/// expected: 3
/// ```
///
/// ```yaml,docs
/// related:
///   - DCOUNT
///   - DGET
///   - COUNTA
/// faq:
///   - q: "What is treated as blank in DCOUNTA?"
///     a: "Empty cells and empty strings are treated as blank; other value types are counted when their row matches criteria."
/// ```
/// [formualizer-docgen:schema:start]
/// Name: DCOUNTA
/// Type: DCountAFn
/// Min args: 3
/// Max args: 1
/// Variadic: false
/// Signature: DCOUNTA(arg1: any@scalar)
/// Arg schema: arg1{kinds=any,required=true,shape=scalar,by_ref=false,coercion=None,max=None,repeating=None,default=false}
/// Caps: PURE, REDUCTION, DYNAMIC_DEPENDENCY
/// [formualizer-docgen:schema:end]
impl Function for DCountAFn {
    func_caps!(PURE, REDUCTION, DYNAMIC_DEPENDENCY);

    fn name(&self) -> &'static str {
        "DCOUNTA"
    }

    fn min_args(&self) -> usize {
        3
    }

    fn variadic(&self) -> bool {
        false
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        &ARG_ANY_ONE[..]
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        eval_dcounta(args, ctx)
    }
}

/// Register all database functions.
pub fn register_builtins() {
    use std::sync::Arc;
    crate::function_registry::register_builtin(Arc::new(DSumFn));
    crate::function_registry::register_builtin(Arc::new(DAverageFn));
    crate::function_registry::register_builtin(Arc::new(DCountFn));
    crate::function_registry::register_builtin(Arc::new(DMaxFn));
    crate::function_registry::register_builtin(Arc::new(DMinFn));
    crate::function_registry::register_builtin(Arc::new(DProductFn));
    crate::function_registry::register_builtin(Arc::new(DStdevFn));
    crate::function_registry::register_builtin(Arc::new(DStdevPFn));
    crate::function_registry::register_builtin(Arc::new(DVarFn));
    crate::function_registry::register_builtin(Arc::new(DVarPFn));
    crate::function_registry::register_builtin(Arc::new(DGetFn));
    crate::function_registry::register_builtin(Arc::new(DCountAFn));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::{ASTNode, ASTNodeType};
    use std::sync::Arc;

    fn interp(wb: &TestWorkbook) -> crate::interpreter::Interpreter<'_> {
        wb.interpreter()
    }

    fn lit(v: LiteralValue) -> ASTNode {
        ASTNode::new(ASTNodeType::Literal(v), None)
    }

    fn make_database() -> LiteralValue {
        // Simple database with headers: Name, Age, Salary
        LiteralValue::Array(vec![
            vec![
                LiteralValue::Text("Name".into()),
                LiteralValue::Text("Age".into()),
                LiteralValue::Text("Salary".into()),
            ],
            vec![
                LiteralValue::Text("Alice".into()),
                LiteralValue::Int(30),
                LiteralValue::Int(50000),
            ],
            vec![
                LiteralValue::Text("Bob".into()),
                LiteralValue::Int(25),
                LiteralValue::Int(45000),
            ],
            vec![
                LiteralValue::Text("Carol".into()),
                LiteralValue::Int(35),
                LiteralValue::Int(60000),
            ],
            vec![
                LiteralValue::Text("Dave".into()),
                LiteralValue::Int(30),
                LiteralValue::Int(55000),
            ],
        ])
    }

    fn make_criteria_all() -> LiteralValue {
        // Criteria that matches all (just header, no criteria values)
        LiteralValue::Array(vec![vec![LiteralValue::Text("Name".into())]])
    }

    fn make_criteria_age_30() -> LiteralValue {
        // Criteria: Age = 30
        LiteralValue::Array(vec![
            vec![LiteralValue::Text("Age".into())],
            vec![LiteralValue::Int(30)],
        ])
    }

    fn make_criteria_age_gt_25() -> LiteralValue {
        // Criteria: Age > 25
        LiteralValue::Array(vec![
            vec![LiteralValue::Text("Age".into())],
            vec![LiteralValue::Text(">25".into())],
        ])
    }

    fn make_unicode_database() -> LiteralValue {
        LiteralValue::Array(vec![
            vec![
                LiteralValue::Text("Имя".into()),
                LiteralValue::Text("Статус".into()),
                LiteralValue::Text("Акт".into()),
            ],
            vec![
                LiteralValue::Text("Анна".into()),
                LiteralValue::Text("ГОТОВО".into()),
                LiteralValue::Int(10),
            ],
            vec![
                LiteralValue::Text("Борис".into()),
                LiteralValue::Text("готово".into()),
                LiteralValue::Int(20),
            ],
            vec![
                LiteralValue::Text("Вера".into()),
                LiteralValue::Text("Черновик".into()),
                LiteralValue::Int(30),
            ],
        ])
    }

    fn make_unicode_criteria_ready() -> LiteralValue {
        LiteralValue::Array(vec![
            vec![LiteralValue::Text("статус".into())],
            vec![LiteralValue::Text("готово".into())],
        ])
    }

    #[test]
    fn dsum_all_salaries() {
        let wb = TestWorkbook::new().with_function(Arc::new(DSumFn));
        let ctx = interp(&wb);

        let db = lit(make_database());
        let field = lit(LiteralValue::Text("Salary".into()));
        let criteria = lit(make_criteria_all());

        let args = vec![
            crate::traits::ArgumentHandle::new(&db, &ctx),
            crate::traits::ArgumentHandle::new(&field, &ctx),
            crate::traits::ArgumentHandle::new(&criteria, &ctx),
        ];

        let f = ctx.context.get_function("", "DSUM").unwrap();
        let result = f.dispatch(&args, &ctx.function_context(None)).unwrap();

        // Sum of all salaries: 50000 + 45000 + 60000 + 55000 = 210000
        assert_eq!(result.into_literal(), LiteralValue::Number(210000.0));
    }

    #[test]
    fn dsum_age_30() {
        let wb = TestWorkbook::new().with_function(Arc::new(DSumFn));
        let ctx = interp(&wb);

        let db = lit(make_database());
        let field = lit(LiteralValue::Text("Salary".into()));
        let criteria = lit(make_criteria_age_30());

        let args = vec![
            crate::traits::ArgumentHandle::new(&db, &ctx),
            crate::traits::ArgumentHandle::new(&field, &ctx),
            crate::traits::ArgumentHandle::new(&criteria, &ctx),
        ];

        let f = ctx.context.get_function("", "DSUM").unwrap();
        let result = f.dispatch(&args, &ctx.function_context(None)).unwrap();

        // Sum of salaries where Age = 30: 50000 + 55000 = 105000
        assert_eq!(result.into_literal(), LiteralValue::Number(105000.0));
    }

    #[test]
    fn daverage_age_gt_25() {
        let wb = TestWorkbook::new().with_function(Arc::new(DAverageFn));
        let ctx = interp(&wb);

        let db = lit(make_database());
        let field = lit(LiteralValue::Text("Salary".into()));
        let criteria = lit(make_criteria_age_gt_25());

        let args = vec![
            crate::traits::ArgumentHandle::new(&db, &ctx),
            crate::traits::ArgumentHandle::new(&field, &ctx),
            crate::traits::ArgumentHandle::new(&criteria, &ctx),
        ];

        let f = ctx.context.get_function("", "DAVERAGE").unwrap();
        let result = f.dispatch(&args, &ctx.function_context(None)).unwrap();

        // Average of salaries where Age > 25: (50000 + 60000 + 55000) / 3 = 55000
        assert_eq!(result.into_literal(), LiteralValue::Number(55000.0));
    }

    #[test]
    fn dcount_age_30() {
        let wb = TestWorkbook::new().with_function(Arc::new(DCountFn));
        let ctx = interp(&wb);

        let db = lit(make_database());
        let field = lit(LiteralValue::Text("Salary".into()));
        let criteria = lit(make_criteria_age_30());

        let args = vec![
            crate::traits::ArgumentHandle::new(&db, &ctx),
            crate::traits::ArgumentHandle::new(&field, &ctx),
            crate::traits::ArgumentHandle::new(&criteria, &ctx),
        ];

        let f = ctx.context.get_function("", "DCOUNT").unwrap();
        let result = f.dispatch(&args, &ctx.function_context(None)).unwrap();

        // Count of numeric cells in Salary where Age = 30: 2
        assert_eq!(result.into_literal(), LiteralValue::Number(2.0));
    }

    #[test]
    fn computed_criteria_follow_relative_rows_and_track_shifted_dependencies() {
        use crate::engine::{Engine, EvalConfig};

        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        for (row, col, value) in [
            (1, 1, LiteralValue::Text("Amount".into())),
            (2, 1, LiteralValue::Int(12)),
            (3, 1, LiteralValue::Int(7)),
            (4, 1, LiteralValue::Int(30)),
            (1, 3, LiteralValue::Text("Computed".into())),
            (2, 5, LiteralValue::Int(15)),
            (3, 5, LiteralValue::Int(5)),
            (4, 5, LiteralValue::Int(20)),
            (1, 6, LiteralValue::Int(2)),
        ] {
            engine.set_cell_value("Sheet1", row, col, value).unwrap();
        }
        for (row, col, formula) in [
            (2, 3, "=A2>E2+$F$1"),
            (1, 7, "=DSUM(A1:A4,1,C1:C2)"),
            (2, 7, "=DCOUNT(A1:A4,,C1:C2)"),
            (3, 7, "=DCOUNTA(A1:A4,,C1:C2)"),
        ] {
            engine
                .set_cell_formula("Sheet1", row, col, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (row, expected) in [(1, 30.0), (2, 1.0), (3, 1.0)] {
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 7).unwrap(),
                LiteralValue::Number(expected)
            );
        }

        engine
            .set_cell_value("Sheet1", 3, 5, LiteralValue::Int(4))
            .unwrap();
        engine.evaluate_all().unwrap();
        for (row, expected) in [(1, 37.0), (2, 2.0), (3, 2.0)] {
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 7).unwrap(),
                LiteralValue::Number(expected)
            );
        }
    }

    #[test]
    fn dmax_all() {
        let wb = TestWorkbook::new().with_function(Arc::new(DMaxFn));
        let ctx = interp(&wb);

        let db = lit(make_database());
        let field = lit(LiteralValue::Text("Salary".into()));
        let criteria = lit(make_criteria_all());

        let args = vec![
            crate::traits::ArgumentHandle::new(&db, &ctx),
            crate::traits::ArgumentHandle::new(&field, &ctx),
            crate::traits::ArgumentHandle::new(&criteria, &ctx),
        ];

        let f = ctx.context.get_function("", "DMAX").unwrap();
        let result = f.dispatch(&args, &ctx.function_context(None)).unwrap();

        // Max salary: 60000
        assert_eq!(result.into_literal(), LiteralValue::Number(60000.0));
    }

    #[test]
    fn dmin_all() {
        let wb = TestWorkbook::new().with_function(Arc::new(DMinFn));
        let ctx = interp(&wb);

        let db = lit(make_database());
        let field = lit(LiteralValue::Text("Salary".into()));
        let criteria = lit(make_criteria_all());

        let args = vec![
            crate::traits::ArgumentHandle::new(&db, &ctx),
            crate::traits::ArgumentHandle::new(&field, &ctx),
            crate::traits::ArgumentHandle::new(&criteria, &ctx),
        ];

        let f = ctx.context.get_function("", "DMIN").unwrap();
        let result = f.dispatch(&args, &ctx.function_context(None)).unwrap();

        // Min salary: 45000
        assert_eq!(result.into_literal(), LiteralValue::Number(45000.0));
    }

    #[test]
    fn dsum_field_by_index() {
        let wb = TestWorkbook::new().with_function(Arc::new(DSumFn));
        let ctx = interp(&wb);

        let db = lit(make_database());
        let field = lit(LiteralValue::Int(3)); // Column 3 = Salary
        let criteria = lit(make_criteria_all());

        let args = vec![
            crate::traits::ArgumentHandle::new(&db, &ctx),
            crate::traits::ArgumentHandle::new(&field, &ctx),
            crate::traits::ArgumentHandle::new(&criteria, &ctx),
        ];

        let f = ctx.context.get_function("", "DSUM").unwrap();
        let result = f.dispatch(&args, &ctx.function_context(None)).unwrap();

        // Sum of all salaries: 210000
        assert_eq!(result.into_literal(), LiteralValue::Number(210000.0));
    }

    #[test]
    fn dsum_unicode_headers_are_case_insensitive() {
        let wb = TestWorkbook::new().with_function(Arc::new(DSumFn));
        let ctx = interp(&wb);

        let db = lit(make_unicode_database());
        let field = lit(LiteralValue::Text("акт".into()));
        let criteria = lit(make_unicode_criteria_ready());

        let args = vec![
            crate::traits::ArgumentHandle::new(&db, &ctx),
            crate::traits::ArgumentHandle::new(&field, &ctx),
            crate::traits::ArgumentHandle::new(&criteria, &ctx),
        ];

        let f = ctx.context.get_function("", "DSUM").unwrap();
        let result = f.dispatch(&args, &ctx.function_context(None)).unwrap();

        assert_eq!(result.into_literal(), LiteralValue::Number(30.0));
    }
}
