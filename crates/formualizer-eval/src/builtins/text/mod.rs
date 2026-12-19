//! Core text functions (Phase 2)
//! Functions implemented (initial subset): LEN, LEFT, RIGHT, MID, TRIM, UPPER, LOWER, PROPER,
//! CONCAT, CONCATENATE, TEXTJOIN, SUBSTITUTE, REPLACE, FIND, SEARCH, EXACT, VALUE, TEXT (limited formats)
//! CHAR, CODE, REPT, CLEAN, UNICHAR, UNICODE, TEXTBEFORE, TEXTAFTER, DOLLAR, FIXED
//! TEXTSPLIT, VALUETOTEXT, ARRAYTOTEXT (array text functions)

use crate::traits::{ArgumentHandle, CalcValue};
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};

/// The single value a text parameter reads: the first cell of a range or an
/// array (an array of several cells is lifted before the function sees it).
fn scalar_text_value(arg: &ArgumentHandle<'_, '_>) -> Result<LiteralValue, ExcelError> {
    Ok(match arg.value_for_text()? {
        CalcValue::Scalar(LiteralValue::Array(rows))
        | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => first_element(rows),
        CalcValue::Scalar(value) | CalcValue::AnnotatedScalar(value, _) => value,
        CalcValue::Range(view) => view.get_cell(0, 0),
        CalcValue::Callable(_) => LiteralValue::Error(
            ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
        ),
    })
}

fn first_element(rows: Vec<Vec<LiteralValue>>) -> LiteralValue {
    rows.into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .unwrap_or(LiteralValue::Empty)
}

/// A value as text functions read it. An array reads as its first element;
/// no value reads as the engine's representation of an array.
fn value_text(value: &LiteralValue) -> String {
    match value {
        LiteralValue::Text(s) => s.clone(),
        LiteralValue::Empty => String::new(),
        LiteralValue::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        LiteralValue::Int(i) => i.to_string(),
        LiteralValue::Number(f) => crate::coercion::number_to_text(*f),
        LiteralValue::Array(rows) => rows
            .first()
            .and_then(|row| row.first())
            .map(value_text)
            .unwrap_or_default(),
        other => other.to_string(),
    }
}

/// Read delimiters in row order. TEXTJOIN cycles through empty entries too.
/// Count retained values directly, so even a whole-sheet range needs no
/// unchecked rows-times-columns calculation or up-front allocation.
fn delimiter_texts(
    arg: &ArgumentHandle<'_, '_>,
    ctx: &dyn crate::traits::FunctionContext<'_>,
    keep_empty: bool,
) -> Result<Vec<String>, ExcelError> {
    use crate::engine::resource_ledger::{ArrayTextMeter, materialized_cells_exceed};
    let mut poll = super::utils::WorkPoll::new(ctx.cancellation_token());
    let mut meter = ArrayTextMeter::new(ctx.materialized_array_text_bytes());
    let limit = ctx.materialized_array_cells();
    let mut texts = Vec::new();
    let mut visit = |value: &LiteralValue| {
        poll.tick()?;
        if let LiteralValue::Error(error) = value {
            return Err(error.clone());
        }
        let text = value_text(value);
        if keep_empty || !text.is_empty() {
            if let Some(error) = materialized_cells_exceed(texts.len().saturating_add(1), 1, limit)
            {
                return Err(error);
            }
            meter.charge_bytes(text.len() as u64, 1)?;
            poll.advance((text.len() / 16) as u64)?;
            texts.push(text);
        }
        Ok(())
    };
    match arg.value_for_text()? {
        CalcValue::Scalar(LiteralValue::Array(rows))
        | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
            rows.iter().flatten().try_for_each(&mut visit)?;
        }
        CalcValue::Scalar(value) | CalcValue::AnnotatedScalar(value, _) => visit(&value)?,
        CalcValue::Range(view) => {
            if keep_empty {
                let (rows, cols) = view.dims();
                if let Some(error) = materialized_cells_exceed(rows, cols, limit) {
                    return Err(error);
                }
            }
            view.for_each_cell(&mut visit)?;
        }
        CalcValue::Callable(_) => {
            return Err(
                ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked")
            );
        }
    }
    Ok(texts)
}

/// Snapshot a delimiter list once for a lifted call. An owned range shares
/// its backing across elements instead of cloning every string per call.
fn delimiters_value(
    arg: &ArgumentHandle<'_, '_>,
    ctx: &dyn crate::traits::FunctionContext<'_>,
) -> Result<CalcValue<'static>, ExcelError> {
    let mut texts = delimiter_texts(arg, ctx, false)?;
    if texts.len() <= 1 {
        return Ok(CalcValue::Scalar(LiteralValue::Text(
            texts.pop().unwrap_or_default(),
        )));
    }
    let mut poll = super::utils::WorkPoll::new(ctx.cancellation_token());
    let mut rows = Vec::with_capacity(texts.len());
    for text in texts {
        poll.tick()?;
        rows.push(vec![LiteralValue::Text(text)]);
    }
    Ok(CalcValue::Range(
        crate::engine::range_view::RangeView::try_from_owned_rows(
            rows,
            ctx.date_system(),
            ctx.cancellation_token(),
        )?,
    ))
}

mod array_text; // TEXTSPLIT, VALUETOTEXT, ARRAYTOTEXT
mod byte; // FINDB, LEFTB, LENB, MIDB, REPLACEB, RIGHTB, SEARCHB
mod char_code_rept; // CHAR, CODE, REPT
mod date_format; // Date and time format rendering for TEXT
mod extended; // CLEAN, UNICHAR, UNICODE, TEXTBEFORE, TEXTAFTER, DOLLAR, FIXED
mod find_search_exact; // FIND, SEARCH, EXACT
mod len_left_right; // LEN, LEFT, RIGHT
mod mid_sub_replace; // MID, SUBSTITUTE, REPLACE
mod number_format; // Number-format rendering for TEXT
pub(crate) mod regex_extract; // REGEXEXTRACT
mod trim_case_concat; // TRIM, UPPER, LOWER, PROPER, CONCAT, CONCATENATE, TEXTJOIN
mod units;
mod value_text; // VALUE, TEXT

#[cfg(test)]
mod text_tests; // Comprehensive test suite

#[cfg(test)]
pub use find_search_exact::*;
pub use len_left_right::*;
#[cfg(test)]
pub use mid_sub_replace::*;
#[cfg(test)]
pub use trim_case_concat::*;
#[cfg(test)]
pub use value_text::*;

pub fn register_builtins() {
    array_text::register_builtins();
    byte::register_builtins();
    char_code_rept::register_builtins();
    extended::register_builtins();
    len_left_right::register_builtins();
    mid_sub_replace::register_builtins();
    trim_case_concat::register_builtins();
    find_search_exact::register_builtins();
    regex_extract::register_builtins();
    value_text::register_builtins();
}
