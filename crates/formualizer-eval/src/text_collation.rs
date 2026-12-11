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
        // Equivalent spellings must also sort on the same side of every
        // third value. Use the same key for direct, prepared and indexed order.
        let folded = wide_key(text);
        if is_plain(&folded) {
            return Self {
                base: folded,
                accents: Vec::new(),
                hyphens: Vec::new(),
            };
        }
        let mut base = String::with_capacity(folded.len());
        let mut accents = Vec::new();
        let mut hyphens = Vec::new();
        for ch in folded.nfd() {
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

/// Count non-ASCII input characters folded on this thread.
#[cfg(test)]
pub(crate) mod fold_test_hooks {
    use std::cell::Cell;
    thread_local! {
        static FOLDS: Cell<usize> = const { Cell::new(0) };
    }
    pub(super) fn inc() {
        FOLDS.with(|c| c.set(c.get() + 1));
    }
    pub(crate) fn reset() {
        FOLDS.with(|c| c.set(0));
    }
    pub(crate) fn folds() -> usize {
        FOLDS.with(Cell::get)
    }
}

/// ASCII without DEL, which the wide comparison ignores: such text needs no normalization.
pub(crate) fn plain_ascii(s: &str) -> bool {
    s.is_ascii() && !s.contains('\u{7f}')
}

/// Code points Excel's `=` ignores entirely (zero-width and joiner characters, soft hyphen, BOM, DEL).
fn is_ignorable(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}' | '\u{200B}'..='\u{200D}' | '\u{2060}' | '\u{FEFF}' | '\u{007F}'
    )
}

/// The "wide" comparison key of Excel's `=`, `<>`, ordering and COUNTIF criteria (observed in Excel for Mac 16.115):
/// ignorable code points are dropped, text is NFKC-normalized (multi-character compatibility forms such as
/// ligatures, `™` or `㎏` and canonical equivalents included), lowercased, then `ß` -> `ss` and `ς` -> `σ`.
pub(crate) fn wide_key(text: &str) -> String {
    if plain_ascii(text) {
        return text.to_ascii_lowercase();
    }
    #[cfg(test)]
    for _ in text.chars().filter(|ch| !ch.is_ascii()) {
        fold_test_hooks::inc();
    }
    let mut key = String::with_capacity(text.len());
    for c in text
        .chars()
        .filter(|&c| !is_ignorable(c))
        .nfkc()
        .flat_map(char::to_lowercase)
    {
        match c {
            'ß' => key.push_str("ss"),
            'ς' => key.push('σ'),
            _ => key.push(c),
        }
    }
    key
}

/// One code point of the "narrow" comparison used by exact MATCH/VLOOKUP/HLOOKUP and SEARCH: ASCII and BMP
/// code points only, mapped to a single code point by compatibility (`²` -> `2`, `Ａ` -> `A`, no-break space ->
/// space) and then simple lowercase (`ς` -> `σ`). Expansions to several code points (`ﬁ`, `™`, `㎏`), canonical
/// composition, ignorable code points, `ß` vs `ss` and astral code points are *not* folded. Always one char out
/// per char in, so positions are preserved.
pub(crate) fn narrow_char(c: char) -> char {
    if c.is_ascii() {
        return c.to_ascii_lowercase();
    }
    #[cfg(test)]
    fold_test_hooks::inc();
    if c.len_utf16() != 1 {
        return c;
    }
    let mut compat = std::iter::once(c).nfkc();
    let c = match (compat.next(), compat.next()) {
        // a fullwidth `*` must not turn into a wildcard
        (Some(m), None) if m.len_utf16() == 1 && !matches!(m, '*' | '?' | '~') => m,
        _ => c,
    };
    let mut lower = c.to_lowercase();
    match (lower.next(), lower.next()) {
        (Some('ς'), None) => 'σ',
        (Some(l), None) => l,
        _ => c, // `İ` lowercases to two code points: left alone
    }
}

/// The "narrow" folded form of `text`, see [`narrow_char`].
pub(crate) fn narrow_key(text: &str) -> String {
    if text.is_ascii() {
        return text.to_ascii_lowercase();
    }
    text.chars().map(narrow_char).collect()
}

/// Operator (`=`, `<>`) equality: Excel's wide comparison, see [`wide_key`].
pub(crate) fn equal(a: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() {
        return a.is_empty() && b.is_empty();
    }
    if plain_ascii(a) && plain_ascii(b) {
        return a.eq_ignore_ascii_case(b);
    }
    wide_key(a) == wide_key(b)
}

/// `equal(a, b)` with `a`'s wide key already built, for one `a` against many `b`.
pub(crate) fn equal_to_key(a: &str, a_key: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() {
        return a.is_empty() && b.is_empty();
    }
    if plain_ascii(a) && plain_ascii(b) {
        return a.eq_ignore_ascii_case(b);
    }
    a_key == wide_key(b)
}

/// `equal(a, b)` with both wide keys already built.
pub(crate) fn equal_keyed(a: &str, a_key: &str, b: &str, b_key: &str) -> bool {
    if a.is_empty() || b.is_empty() {
        return a.is_empty() && b.is_empty();
    }
    if plain_ascii(a) && plain_ascii(b) {
        return a.eq_ignore_ascii_case(b);
    }
    a_key == b_key
}

pub(crate) fn compare(a: &str, b: &str) -> Ordering {
    if is_plain(a) && is_plain(b) {
        return compare_plain(a, b);
    }
    TextSortKey::new(a).cmp(&TextSortKey::new(b))
}

/// Text that `compare` orders byte by byte, ignoring ASCII case.
fn is_plain(text: &str) -> bool {
    plain_ascii(text) && !text.contains(['-', '\''])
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
        if self.plain && is_plain(text) {
            return compare_plain(text, self.operand);
        }
        match &self.key {
            None => TextSortKey::new(text).cmp(&TextSortKey::new(self.operand)),
            Some(key) => TextSortKey::new(text).cmp(key),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// (a, b, `=` and COUNTIF, exact MATCH/VLOOKUP/SEARCH), observed in Excel for Mac 16.115 (en_DE).
    const CASES: &[(&str, &str, bool, bool)] = &[
        ("ä", "Ä", true, true),
        ("ß", "SS", true, false),
        ("ß", "ss", true, false),
        ("ß", "ẞ", true, true),
        ("ss", "ß", true, false),
        ("ı", "I", false, false),
        ("İ", "i", false, false),
        ("\u{212A}", "k", true, true), // kelvin sign
        ("ſ", "s", true, true),
        ("ς", "Σ", true, true),
        ("ς", "σ", true, true),
        ("ǆ", "ǅ", true, true),
        ("\u{2126}", "ω", true, true), // ohm sign
        ("\u{00B5}", "μ", true, true), // micro sign
        ("а", "a", false, false),      // cyrillic a
        ("ⅰ", "I", true, true),
        ("²", "2", true, true),
        ("¹", "1", true, true),
        ("₂", "2", true, true),
        ("①", "1", true, true),
        ("½", "1/2", false, false),
        ("Ａ", "A", true, true),
        ("１", "1", true, true),
        ("\u{3000}", " ", true, true),
        ("\u{00A0}", " ", true, true),
        ("\u{2009}", " ", true, true),
        ("\u{202F}", " ", true, true),
        ("ﬁ", "fi", true, false),
        ("™", "TM", true, false),
        ("…", "...", true, false),
        ("㎏", "kg", true, false),
        ("㎡", "m²", true, false),
        ("№", "No", true, false),
        ("㈱", "(株)", true, false),
        ("ℌ", "H", true, true),
        ("ℓ", "l", true, true),
        ("ｱ", "ア", true, true),
        ("ｶﾞ", "ガ", true, false),
        ("：", ":", true, true),
        ("m²", "M2", true, true),
        ("é", "e\u{0301}", true, false), // NFC vs NFD
        ("한", "\u{1112}\u{1161}\u{11AB}", true, false),
        ("e\u{0301}", "e\u{0300}", false, false),
        ("ab", "a\u{200B}b", true, false),
        ("ab", "a\u{00AD}b", true, false),
        ("ab", "a\u{200D}b", true, false),
        ("ab", "a\u{FEFF}b", true, false),
        ("ab", "a\u{007F}b", true, false),
        ("𝐀", "A", true, false), // astral: only the wide comparison folds it
        ("𝟏", "1", true, false),
        ("e", "é", false, false),
        ("ae", "æ", false, false),
        ("o", "ø", false, false),
        ("a b", "a\tb", false, false),
        ("a b", "a  b", false, false),
        ("a-b", "a\u{2013}b", false, false),
        ("a-b", "a\u{2212}b", false, false),
        ("a'b", "a\u{2019}b", false, false),
        ("a.b", "a\u{00B7}b", false, false),
        ("ab", "ab ", false, false),
        ("\u{FF0A}", "*", true, false), // fullwidth * is data, never a wildcard
    ];

    #[test]
    fn wide_comparison_matches_excel() {
        for &(a, b, wide, _) in CASES {
            assert_eq!(equal(a, b), wide, "= {a:?} vs {b:?}");
            assert_eq!(equal(b, a), wide, "= {b:?} vs {a:?}");
            assert_eq!(
                compare(a, b) == Ordering::Equal,
                wide,
                "order {a:?} vs {b:?}"
            );
        }
    }

    #[test]
    fn equivalent_text_has_the_same_order_against_other_values() {
        for (a, b, pivot) in [
            ("Ａ", "A", "B"),
            ("ß", "ss", "t"),
            ("a\u{200b}b", "ab", "ac"),
        ] {
            assert!(equal(a, b));
            assert_eq!(compare(a, pivot), compare(b, pivot), "{a} vs {pivot}");
            assert_eq!(CompareTo::new(a).compare(pivot), compare(pivot, b));
            assert_eq!(CompareTo::new(pivot).compare(a), compare(b, pivot));
            assert_eq!(TextSortKey::new(a), TextSortKey::new(b));
        }
    }

    #[test]
    fn narrow_comparison_matches_excel() {
        for &(a, b, wide, narrow) in CASES {
            if a == "\u{FF0A}" {
                assert_ne!(narrow_key(a), narrow_key(b), "{a:?} must stay data");
                continue;
            }
            assert_eq!(
                narrow_key(a) == narrow_key(b),
                narrow,
                "narrow {a:?} vs {b:?} (wide {wide})"
            );
        }
    }
}
