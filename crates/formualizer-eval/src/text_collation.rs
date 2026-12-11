use std::borrow::Cow;
use std::cmp::{Ordering, Reverse};
use unicode_normalization::{
    UnicodeNormalization,
    char::{canonical_combining_class, is_combining_mark},
};

// Primary order of printable ASCII in Excel for Mac 16.115.3 (en_DE).
// Keep controls below space. Uppercase and lowercase share a weight. The
// same table serves the allocation-free ASCII comparison and stored keys.
const ASCII_WEIGHTS: [u8; 128] = {
    let order = b" _-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$0123456789abcdefghijklmnopqrstuvwxyz";
    let mut weights = [0; 128];
    let mut i = 0;
    while i < 32 {
        weights[i] = i as u8;
        i += 1;
    }
    i = 0;
    while i < order.len() {
        let weight = 32 + i as u8;
        weights[order[i] as usize] = weight;
        weights[order[i].to_ascii_uppercase() as usize] = weight;
        i += 1;
    }
    weights
};

fn ascii_weight(byte: u8) -> u8 {
    ASCII_WEIGHTS[byte as usize]
}

// Excel groups several combining marks above, below and through a letter.
// These compare alike even in exact MATCH and SEARCH. Use one representative
// per group after Unicode normalization, preserving the number of characters.
fn equivalent_mark(ch: char) -> char {
    match ch as u32 {
        0x30e
        | 0x312
        | 0x315
        | 0x31a
        | 0x33d..=0x33f
        | 0x346
        | 0x34a..=0x34c
        | 0x350..=0x352
        | 0x357
        | 0x35b
        | 0x35d..=0x35e => '\u{30d}',
        0x317..=0x319
        | 0x31c..=0x320
        | 0x329..=0x32c
        | 0x32f
        | 0x333
        | 0x33a..=0x33c
        | 0x347..=0x349
        | 0x34d..=0x34e
        | 0x353..=0x356
        | 0x359..=0x35a
        | 0x35c
        | 0x35f
        | 0x362 => '\u{316}',
        0x337 => '\u{336}',
        _ => ch,
    }
}

// Secondary order of the Combining Diacritical Marks block (U+0300..036F).
// Ranked by comparing the same base letter with each mark in Excel 16.115.3.
// Canonical decompositions and equivalent_mark reduce the block to these
// representatives. Other blocks retain their relative code point order.
fn accent_weight(mark: char) -> u32 {
    const ACCENTS: &[u32] = &[
        0x34f, 0x332, 0x313, 0x314, 0x301, 0x300, 0x306, 0x302, 0x30c, 0x30a, 0x342, 0x308, 0x30b,
        0x303, 0x307, 0x338, 0x327, 0x328, 0x304, 0x30d, 0x316, 0x336, 0x335, 0x305, 0x309, 0x30f,
        0x310, 0x311, 0x31b, 0x321, 0x322, 0x323, 0x324, 0x325, 0x326, 0x32d, 0x32e, 0x330, 0x331,
        0x334, 0x339, 0x345, 0x358, 0x360, 0x361, 0x363, 0x368, 0x369, 0x364, 0x36a, 0x365, 0x36b,
        0x366, 0x36c, 0x36d, 0x367, 0x36e, 0x36f,
    ];
    ACCENTS
        .iter()
        .position(|&c| c == mark as u32)
        .map_or(mark as u32, |i| i as u32)
}

/// Compare the primary sequence first, then accents from left to right.
/// With equal bases the later first accent sorts first (aá < áa), since
/// an unaccented letter precedes its accented form.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TextSortKey {
    primary: Vec<u8>,
    accents: Vec<(Reverse<usize>, u32)>,
}

impl TextSortKey {
    pub(crate) fn new(text: &str) -> Self {
        if plain_ascii(text) {
            return Self {
                primary: text.bytes().map(ascii_weight).collect(),
                accents: Vec::new(),
            };
        }
        let mut primary = String::with_capacity(text.len());
        let mut accents = Vec::new();
        for ch in wide_key(text).chars() {
            match ch {
                _ if ch.is_ascii() => primary.push(ascii_weight(ch as u8) as char),
                _ if is_combining_mark(ch) => {
                    accents.push((Reverse(primary.len()), accent_weight(ch)));
                }
                _ => primary.push(ch),
            }
        }
        Self {
            primary: primary.into_bytes(),
            accents,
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
/// ignorable code points are dropped, text is NFKD-normalized (multi-character compatibility forms such as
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
        // Order marks before grouping them. A representative can have a
        // different combining class, so normalizing again would reorder it.
        .nfkd()
        .flat_map(char::to_lowercase)
    {
        match c {
            'ß' => key.push_str("ss"),
            'ς' => key.push('σ'),
            _ => key.push(equivalent_mark(c)),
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
        (Some(m), None) if m.len_utf16() == 1 => m,
        _ => c,
    };
    let mut lower = c.to_lowercase();
    match (lower.next(), lower.next()) {
        (Some('ς'), None) => 'σ',
        (Some(l), None) => equivalent_mark(l),
        _ => c, // `İ` lowercases to two code points: left alone
    }
}

// Narrow comparison orders adjacent combining marks without composing them
// with their base. Keep the original string unless a run is out of order.
fn ordered_marks(text: &str) -> Cow<'_, str> {
    let mut previous = 0;
    for ch in text.chars() {
        let class = canonical_combining_class(ch);
        if class != 0 && class < previous {
            let mut chars: Vec<_> = text.chars().collect();
            for marks in chars.split_mut(|&c| canonical_combining_class(c) == 0) {
                marks.sort_by_key(|&c| canonical_combining_class(c));
            }
            return Cow::Owned(chars.into_iter().collect());
        }
        previous = class;
    }
    Cow::Borrowed(text)
}

/// The narrow key for an entire lookup value.
pub(crate) fn narrow_key(text: &str) -> String {
    if text.is_ascii() {
        return text.to_ascii_lowercase();
    }
    ordered_marks(text).chars().map(narrow_char).collect()
}

/// SEARCH can address a single mark by its original position. Only a
/// sequence of marks in the needle calls for canonical ordering.
pub(crate) fn narrow_search_text(text: &str, needle: &str) -> String {
    if text.is_ascii() {
        return text.to_ascii_lowercase();
    }
    let mut previous_mark = false;
    for ch in needle.chars() {
        let mark = canonical_combining_class(ch) != 0;
        if previous_mark && mark {
            return narrow_key(text);
        }
        previous_mark = mark;
    }
    text.chars().map(narrow_char).collect()
}

/// Fold a wildcard pattern without introducing new wildcard syntax. For
/// example, fullwidth ＊ matches a literal asterisk, including after an
/// existing escape. Only an original ASCII tilde starts an escape.
pub(crate) fn narrow_pattern(pattern: &str) -> String {
    if pattern.is_ascii() {
        return pattern.to_ascii_lowercase();
    }
    let mut result = String::with_capacity(pattern.len());
    let mut escaped = false;
    for ch in ordered_marks(pattern).chars() {
        let folded = narrow_char(ch);
        if !escaped && ch != folded && matches!(folded, '*' | '?' | '~') {
            result.push('~');
        }
        result.push(folded);
        escaped = !escaped && ch == '~';
    }
    result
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
    if plain_ascii(a) && plain_ascii(b) {
        return compare_plain(a, b);
    }
    TextSortKey::new(a).cmp(&TextSortKey::new(b))
}

fn compare_plain(a: &str, b: &str) -> Ordering {
    a.bytes().map(ascii_weight).cmp(b.bytes().map(ascii_weight))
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
        let plain = plain_ascii(operand);
        Self {
            operand,
            plain,
            key: (!plain).then(|| TextSortKey::new(operand)),
        }
    }

    /// The same ordering as `compare(text, operand)`.
    pub(crate) fn compare(&self, text: &str) -> Ordering {
        if self.plain && plain_ascii(text) {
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
        ("e\u{30d}", "e\u{30e}", true, true),
        ("a\u{316}", "a\u{32c}", true, true),
        ("x\u{336}", "x\u{337}", true, true),
        ("a\u{30d}", "a\u{316}", false, false),
        ("a\u{305}\u{35c}", "a\u{305}\u{316}", false, false),
        ("a\u{301}\u{35c}", "a\u{301}\u{316}", false, false),
        ("a\u{315}\u{301}", "a\u{301}\u{30d}", true, true),
        ("a\u{305}\u{316}", "a\u{316}\u{305}", true, true),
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
        ("＊", "*", true, true),
        ("？", "?", true, true),
        ("～", "~", true, true),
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
    fn excel_order_is_consistent_for_direct_prepared_and_indexed_comparisons() {
        // Ascending sequences measured with < in Excel for Mac 16.115.3 (en_DE).
        for sequence in [
            &[
                "a ", "a_", "a-", "a,", "a?", "a.", "a'", "a~*", "a$", "a0", "a²", "abc",
            ][..],
            &[
                "e", "e\u{301}", "è", "ĕ", "ê", "ě", "ë", "ẽ", "ė", "ę", "ē", "f",
            ],
            &["aa", "aá", "aà", "áa", "áá", "áà", "àá", "aa-", "aa'"],
        ] {
            for (i, &left) in sequence.iter().enumerate() {
                for (j, &right) in sequence.iter().enumerate() {
                    let expected = i.cmp(&j);
                    assert_eq!(compare(left, right), expected, "{left:?} vs {right:?}");
                    assert_eq!(CompareTo::new(right).compare(left), expected);
                    assert_eq!(
                        TextSortKey::new(left).cmp(&TextSortKey::new(right)),
                        expected
                    );
                }
            }
        }
    }

    #[test]
    fn equivalent_text_has_the_same_order_against_other_values() {
        for (a, b, pivot) in [
            ("Ａ", "A", "B"),
            ("ß", "ss", "t"),
            ("a\u{200b}b", "ab", "ac"),
            ("a²", "A2", "a?"),
            ("é", "e\u{301}", "è"),
            ("e\u{30d}", "e\u{312}", "e\u{305}"),
            ("a？", "a?", "a0"),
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
            assert_eq!(
                narrow_key(a) == narrow_key(b),
                narrow,
                "narrow {a:?} vs {b:?} (wide {wide})"
            );
        }
    }
}
