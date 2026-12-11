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

/// Operator and exact lookup equality use Unicode lowercase mappings.
pub(crate) fn equal(a: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() {
        return a.is_empty() && b.is_empty();
    }
    if a.is_ascii() && b.is_ascii() {
        return a.eq_ignore_ascii_case(b);
    }
    a.to_lowercase() == b.to_lowercase()
}

pub(crate) fn compare(a: &str, b: &str) -> Ordering {
    if is_plain(a) && is_plain(b) {
        return compare_plain(a, b);
    }
    TextSortKey::new(a).cmp(&TextSortKey::new(b))
}

/// Text that `compare` orders byte by byte, ignoring ASCII case.
fn is_plain(text: &str) -> bool {
    text.is_ascii() && !text.contains(['-', '\''])
}

fn compare_plain(a: &str, b: &str) -> Ordering {
    a.bytes()
        .map(|c| c.to_ascii_lowercase())
        .cmp(b.bytes().map(|c| c.to_ascii_lowercase()))
}

/// `compare(text, operand)` for many texts against one operand, whose sort
/// key is built once instead of for every comparison.
#[derive(Debug, Clone)]
pub(crate) struct CompareTo<'b> {
    operand: &'b str,
    plain: bool,
    key: Option<TextSortKey>,
}

impl<'b> CompareTo<'b> {
    pub(crate) fn new(operand: &'b str) -> Self {
        let plain = is_plain(operand);
        Self {
            operand,
            plain,
            key: (!plain).then(|| TextSortKey::new(operand)),
        }
    }

    /// The same ordering as `compare(text, operand)`.
    pub(crate) fn compare(&self, text: &str) -> Ordering {
        match &self.key {
            None if is_plain(text) => compare_plain(text, self.operand),
            None => TextSortKey::new(text).cmp(&TextSortKey::new(self.operand)),
            Some(key) => TextSortKey::new(text).cmp(key),
        }
    }
}
