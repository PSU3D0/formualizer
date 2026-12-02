//! Excel's limit on the text one cell can hold, applied where text is built.
//!
//! A cell holds at most 32,767 characters, and a formula whose text result
//! would be longer is `#VALUE!`. Every operator and function that can make a
//! text longer than its inputs (`&`, `REPT`, `CONCAT`, `TEXTJOIN`,
//! `CONCATENATE`, `SUBSTITUTE`, `REPLACE`, `ARRAYTOTEXT`, `VALUETOTEXT`)
//! checks the result against it here, and does so before the result is
//! allocated: without the limit one `=A1&A1` per row doubles a string until
//! the process runs out of memory.
//!
//! Characters are Unicode scalar values (`str::chars`). `LEN`, like Excel,
//! counts UTF-16 code units, so a result of characters outside the Basic
//! Multilingual Plane (most emoji) passes here at up to 65,534 by `LEN`.

use formualizer_common::ExcelError;

/// Most characters a text result may have.
pub(crate) const MAX_CELL_TEXT_CHARS: usize = 32_767;

/// The error for a text result past [`MAX_CELL_TEXT_CHARS`].
#[cold]
#[inline(never)]
pub(crate) fn text_too_long() -> ExcelError {
    ExcelError::new_value()
}

/// Whether `text` is longer than a cell can hold. A character is at least one
/// byte, so text within the limit in bytes (nearly all of it) costs one
/// comparison.
#[inline]
pub(crate) fn exceeds_cell_text(text: &str) -> bool {
    text.len() > MAX_CELL_TEXT_CHARS && text.chars().count() > MAX_CELL_TEXT_CHARS
}

/// `text` as a result, or `#VALUE!` when it is longer than a cell can hold.
#[inline]
pub(crate) fn checked_text(text: String) -> Result<String, ExcelError> {
    if exceeds_cell_text(&text) {
        return Err(text_too_long());
    }
    Ok(text)
}

/// `left` followed by `right`, or `#VALUE!` when that is longer than a cell
/// can hold. The length is checked first: nothing is allocated for a refused
/// result.
#[inline]
pub(crate) fn concat(left: &str, right: &str) -> Result<String, ExcelError> {
    let bytes = left.len().saturating_add(right.len());
    if bytes > MAX_CELL_TEXT_CHARS
        && left.chars().count().saturating_add(right.chars().count()) > MAX_CELL_TEXT_CHARS
    {
        return Err(text_too_long());
    }
    let mut out = String::with_capacity(bytes);
    out.push_str(left);
    out.push_str(right);
    Ok(out)
}

/// A text assembled piece by piece under the limit: each piece is counted
/// before it is appended, so the text never grows past the limit by more than
/// the piece that is refused.
#[derive(Debug, Default)]
pub(crate) struct LimitedText {
    text: String,
    chars: usize,
}

impl LimitedText {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Appends `piece`, or returns `#VALUE!` when the text would be longer
    /// than a cell can hold.
    #[inline]
    pub(crate) fn push_str(&mut self, piece: &str) -> Result<(), ExcelError> {
        let next = self.chars.saturating_add(piece.chars().count());
        if next > MAX_CELL_TEXT_CHARS {
            return Err(text_too_long());
        }
        self.chars = next;
        self.text.push_str(piece);
        Ok(())
    }

    pub(crate) fn into_string(self) -> String {
        self.text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_limit_counts_characters_not_bytes() {
        let at_limit = "é".repeat(MAX_CELL_TEXT_CHARS);
        assert_eq!(at_limit.len(), 2 * MAX_CELL_TEXT_CHARS);
        assert!(!exceeds_cell_text(&at_limit));
        assert!(exceeds_cell_text(&format!("{at_limit}é")));
        assert_eq!(checked_text(at_limit.clone()).as_deref(), Ok(&*at_limit));
        assert_eq!(checked_text(format!("{at_limit}x")), Err(text_too_long()));
    }

    #[test]
    fn concat_refuses_only_results_past_the_limit() {
        let half = "é".repeat(MAX_CELL_TEXT_CHARS - 1);
        assert_eq!(concat(&half, "x").map(|t| t.chars().count()), Ok(32_767));
        assert_eq!(concat(&half, "xy"), Err(text_too_long()));
        assert_eq!(concat("", ""), Ok(String::new()));
        assert_eq!(concat("ab", "cd").as_deref(), Ok("abcd"));
    }

    #[test]
    fn limited_text_counts_each_piece_exactly() {
        let mut text = LimitedText::new();
        for _ in 0..MAX_CELL_TEXT_CHARS {
            text.push_str("é").unwrap();
        }
        assert_eq!(text.push_str("x"), Err(text_too_long()));
        // A refused piece leaves the text as it was.
        assert_eq!(text.push_str(""), Ok(()));
        assert_eq!(text.into_string().chars().count(), MAX_CELL_TEXT_CHARS);

        let mut text = LimitedText::new();
        text.push_str(&"a".repeat(MAX_CELL_TEXT_CHARS - 2)).unwrap();
        text.push_str("éé").unwrap();
        assert_eq!(text.push_str("é"), Err(text_too_long()));
    }
}
