//! Excel's limit on the text one cell can hold, applied where text is built.
//!
//! A cell holds at most 32,767 characters, counted as UTF-16 code units, and a formula whose text result
//! would be longer is `#VALUE!`. Every operator and function that can make a
//! text longer than its inputs (`&`, `REPT`, `CONCAT`, `TEXTJOIN`,
//! `CONCATENATE`, `SUBSTITUTE`, `REPLACE`, `ARRAYTOTEXT`, `VALUETOTEXT`)
//! checks the result against it here, and does so before the result is
//! allocated: without the limit one `=A1&A1` per row doubles a string until
//! the process runs out of memory.
//!
//! The limit counts UTF-16 code units, as Excel's cell text limit and `LENB`
//! do (while `LEN` counts code points): a character outside the Basic
//! Multilingual Plane (most emoji) counts as two.

use formualizer_common::ExcelError;

/// Most UTF-16 code units a text result may have.
pub(crate) const MAX_CELL_TEXT_CHARS: usize = 32_767;

/// The error for a text result past [`MAX_CELL_TEXT_CHARS`].
#[cold]
#[inline(never)]
pub(crate) fn text_too_long() -> ExcelError {
    ExcelError::new_value()
}

/// The length of `text` in UTF-16 code units, as Excel's cell text limit and `LENB` count it.
#[inline]
pub(crate) fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

/// Whether `text` is longer than a cell can hold. A UTF-16 code unit takes at
/// least one UTF-8 byte, so text within the limit in bytes (nearly all of it)
/// costs one comparison.
#[inline]
pub(crate) fn exceeds_cell_text(text: &str) -> bool {
    text.len() > MAX_CELL_TEXT_CHARS && utf16_len(text) > MAX_CELL_TEXT_CHARS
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
        && utf16_len(left).saturating_add(utf16_len(right)) > MAX_CELL_TEXT_CHARS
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
    units: usize,
}

impl LimitedText {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Appends `piece`, or returns `#VALUE!` when the text would be longer
    /// than a cell can hold.
    #[inline]
    pub(crate) fn push_str(&mut self, piece: &str) -> Result<(), ExcelError> {
        let next = self.units.saturating_add(utf16_len(piece));
        if next > MAX_CELL_TEXT_CHARS {
            return Err(text_too_long());
        }
        self.units = next;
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
    fn the_limit_counts_utf16_units_not_bytes() {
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
        assert_eq!(concat(&half, "x").map(|t| utf16_len(&t)), Ok(32_767));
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
        assert_eq!(utf16_len(&text.into_string()), MAX_CELL_TEXT_CHARS);

        let mut text = LimitedText::new();
        text.push_str(&"a".repeat(MAX_CELL_TEXT_CHARS - 2)).unwrap();
        text.push_str("éé").unwrap();
        assert_eq!(text.push_str("é"), Err(text_too_long()));
    }

    #[test]
    fn characters_outside_the_bmp_count_as_two_units() {
        // U+1F600 is one scalar value, two UTF-16 units and four bytes.
        assert_eq!(utf16_len("😀"), 2);
        for text in ["", "a", "é", "€", "😀a€é😀", "\u{FFFF}\u{10000}\u{10FFFF}"] {
            assert_eq!(utf16_len(text), text.encode_utf16().count(), "{text:?}");
        }
        let at_limit = format!("{}a", "😀".repeat(16_383));
        assert_eq!(utf16_len(&at_limit), MAX_CELL_TEXT_CHARS);
        assert!(!exceeds_cell_text(&at_limit));
        assert!(exceeds_cell_text(&"😀".repeat(16_384)));
        assert!(exceeds_cell_text(&format!("{at_limit}a")));
        assert_eq!(concat(&"😀".repeat(16_383), "ab"), Err(text_too_long()));
        assert!(concat(&"😀".repeat(16_383), "a").is_ok());
        let mut text = LimitedText::new();
        text.push_str(&"😀".repeat(16_383)).unwrap();
        assert_eq!(text.push_str("😀"), Err(text_too_long()));
        assert_eq!(text.push_str("a"), Ok(()));
        assert_eq!(text.push_str("a"), Err(text_too_long()));
    }
}
