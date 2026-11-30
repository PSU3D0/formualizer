use std::cmp::Ordering;
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

/// Invariant Excel text order: compare base letters, then accents, then hyphens.
/// Apostrophes do not participate in ordering. Exact lookup uses its own
/// equality comparison.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TextSortKey {
    base: String,
    accents: Vec<(usize, char)>,
    hyphens: Vec<usize>,
}

impl TextSortKey {
    pub(crate) fn new(text: &str) -> Self {
        let mut base = String::with_capacity(text.len());
        let mut accents = Vec::new();
        let mut hyphens = Vec::new();
        for ch in text.chars().flat_map(char::to_lowercase).nfd() {
            match ch {
                '\'' => {}
                '-' => hyphens.push(base.len()),
                _ if is_combining_mark(ch) => accents.push((base.len(), ch)),
                _ => base.push(ch),
            }
        }
        Self {
            base,
            accents,
            hyphens,
        }
    }
}

pub(crate) fn compare(a: &str, b: &str) -> Ordering {
    if a.is_ascii() && b.is_ascii() && !a.contains(['-', '\'']) && !b.contains(['-', '\'']) {
        return a
            .bytes()
            .map(|c| c.to_ascii_lowercase())
            .cmp(b.bytes().map(|c| c.to_ascii_lowercase()));
    }
    TextSortKey::new(a).cmp(&TextSortKey::new(b))
}
