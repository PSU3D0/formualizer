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

/// Visit every value of an argument that takes one or more delimiters: a
/// single value, the cells of a range or the elements of an array, in row
/// order. An error value among them is returned as the error.
fn for_each_delimiter(
    arg: &ArgumentHandle<'_, '_>,
    f: &mut dyn FnMut(&LiteralValue),
) -> Result<(), ExcelError> {
    let mut visit = |value: &LiteralValue| match value {
        LiteralValue::Error(error) => Err(error.clone()),
        value => {
            f(value);
            Ok(())
        }
    };
    match arg.value_for_text()? {
        CalcValue::Scalar(LiteralValue::Array(rows))
        | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
            rows.iter().flatten().try_for_each(&mut visit)
        }
        CalcValue::Scalar(value) | CalcValue::AnnotatedScalar(value, _) => visit(&value),
        CalcValue::Range(view) => view.for_each_cell(&mut visit),
        CalcValue::Callable(_) => {
            Err(ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"))
        }
    }
}

/// The non-empty delimiters an argument holds (see [`for_each_delimiter`]).
fn delimiter_texts(arg: &ArgumentHandle<'_, '_>) -> Result<Vec<String>, ExcelError> {
    let mut texts = Vec::new();
    for_each_delimiter(arg, &mut |value| {
        let text = value_text(value);
        if !text.is_empty() {
            texts.push(text);
        }
    })?;
    Ok(texts)
}

/// Delimiters as one argument value, for the calls a lifted call makes per
/// element: the delimiter argument is then read once, not once per element.
fn delimiters_value(texts: &[String]) -> CalcValue<'static> {
    CalcValue::Scalar(match texts {
        [] => LiteralValue::Text(String::new()),
        [text] => LiteralValue::Text(text.clone()),
        texts => LiteralValue::Array(vec![
            texts.iter().cloned().map(LiteralValue::Text).collect(),
        ]),
    })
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
mod trim_case_concat; // TRIM, UPPER, LOWER, PROPER, CONCAT, CONCATENATE, TEXTJOIN
mod value_text; // VALUE, TEXT

#[cfg(test)]
mod text_tests; // Comprehensive test suite

pub use find_search_exact::*;
pub use len_left_right::*;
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
    value_text::register_builtins();
}
