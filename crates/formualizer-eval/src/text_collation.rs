//! Excel's text order (#592). It is the same in the comparison operators,
//! `SORT`, criteria and approximate lookups, and it ignores case. A probe
//! recalculated by Excel 16.0 on Windows (en-GB) ranks the characters. Where
//! a comment names Windows alone, the order comes from `CompareStringEx`
//! (invariant locale, ignoring case), which agrees with Excel on everything
//! in the probe, and Excel itself was not probed.
//!
//! Exact lookups do not use this order: they compare lowercased text.
//!
//! The order is not Excel's for every character. Kana and some symbols and
//! letters still differ. For example, `ª`, `µ` and `²` come after `z`
//! here, so `ª > æ`, but Excel says `ª < æ`.

use smallvec::SmallVec;
use std::cmp::Ordering;
use unicode_normalization::char::{
    canonical_combining_class, decompose_canonical, is_combining_mark,
};

/// Excel's order of the characters compared first, as its probe ranks them.
/// A character's weight is its position here, from 1. Any other character
/// keeps its UTF-8 bytes, which are larger than every weight. Tab to carriage
/// return are where Windows puts them.
const ORDER: &str = concat!(
    " \u{a0}\t\n\u{b}\u{c}\r!\"#$%&()*,./:;?@[\\]^_`{|}~",
    "¡¦¨¯´¸¿\u{2018}\u{2019}\u{201c}\u{201d}¢£¤¥€+<=>±«»×÷§©¬®°¶·…•",
    "0123456789abcdefghijklmnopqrstŧuvwxyz",
);

/// The weight of each ASCII byte, ignoring case. 0 stands for the ASCII
/// characters not in `ORDER`, which only break ties, and for the bytes of
/// other characters.
static WEIGHTS: [u8; 256] = {
    let order = ORDER.as_bytes();
    let mut weights = [0; 256];
    let mut weight = 0;
    let mut i = 0;
    while i < order.len() {
        // Every byte but a UTF-8 continuation byte starts a character.
        if order[i] & 0xC0 != 0x80 {
            weight += 1;
        }
        if order[i].is_ascii() {
            weights[order[i] as usize] = weight;
            weights[order[i].to_ascii_uppercase() as usize] = weight;
        }
        i += 1;
    }
    // A weight must stay below the first byte of any other character.
    assert!(weight < 0x80);
    weights
};

/// Accents in Excel's order. The probe does not compare the cedilla with the
/// ring, the ogonek or the double acute: its place among them is Windows'.
/// Other marks follow by code point.
const ACCENTS: [char; 13] = [
    '\u{301}', // acute
    '\u{300}', // grave
    '\u{307}', // dot above
    '\u{302}', // circumflex
    '\u{308}', // diaeresis
    '\u{30c}', // caron
    '\u{306}', // breve
    '\u{304}', // macron
    '\u{303}', // tilde
    '\u{30a}', // ring
    '\u{328}', // ogonek
    '\u{327}', // cedilla
    '\u{30b}', // double acute
];

/// Made-up accent weights, which no mark has: before and after all of them.
/// So `đ`, `ł` and `ħ` come after their base letter with U+0338. Windows
/// puts them before it; Excel was not probed.
const DOTLESS: u32 = 0;
const STROKE: u32 = char::MAX as u32 + 1;
const ETH: u32 = STROKE + 1;

fn accent_weight(mark: char) -> u32 {
    match ACCENTS.iter().position(|&accent| accent == mark) {
        Some(i) => i as u32 + 1,
        None => mark as u32,
    }
}

/// The base letters of a special letter, and its made-up accent if it has
/// one. Without one, the letter is equal to its base letters.
fn special_letter(ch: char) -> Option<(&'static str, Option<u32>)> {
    Some(match ch {
        'ß' => ("ss", None),
        'æ' => ("ae", None),
        'œ' => ("oe", None),
        'þ' => ("th", None),
        'ĳ' => ("ij", None),
        '\u{fb01}' => ("fi", None),
        '\u{fb02}' => ("fl", None),
        'ı' => ("i", Some(DOTLESS)),
        'ø' => ("o", Some(STROKE)),
        'đ' => ("d", Some(STROKE)),
        'ł' => ("l", Some(STROKE)),
        'ħ' => ("h", Some(STROKE)),
        'ð' => ("d", Some(ETH)),
        _ => return None,
    })
}

/// The weight of a character of `ORDER` that is not ASCII.
fn symbol_weight(ch: char) -> Option<u8> {
    // Skip the search for letters: all of those characters are in these ranges.
    if !matches!(ch, '\u{a0}'..='\u{f7}' | 'ŧ' | '\u{2010}'..='\u{20ff}') {
        return None;
    }
    let position = ORDER.chars().position(|c| c == ch)?;
    Some(position as u8 + 1)
}

/// Tie-breaks of one kind, 8 bytes each: position, then weight.
type Ties = SmallVec<[u8; 32]>;

/// Marks in a row: combining class, place in the row, and the mark.
type Marks = SmallVec<[(u8, usize, char); 4]>;

/// The buffers of [`write_sort_key`], besides the key's. When all of them are
/// reused, it allocates only if one has to grow, however many tie-breaks or
/// marks in a row the texts have.
#[derive(Default)]
pub(crate) struct KeyScratch {
    accents: Ties,
    hyphens: Ties,
    marks: Marks,
}

/// The largest position of a tie-break. Any later one is the same, so
/// different texts of more than 16 MiB can have the same key. Excel allows
/// 32,767 characters, but the engine has no such limit.
const MAX_POSITION: usize = 0x00FF_FFFF;

/// The position of a tie-break after `base_len` bytes of the first part. An
/// earlier one sorts later. The first byte is always 0xFF, never a separator.
fn tie_position(base_len: usize) -> u32 {
    u32::MAX - base_len.min(MAX_POSITION) as u32
}

fn push_tie(ties: &mut Ties, base_len: usize, weight: u32) {
    ties.extend_from_slice(&tie_position(base_len).to_be_bytes());
    ties.extend_from_slice(&weight.to_be_bytes());
}

trait KeyBuf {
    fn clear(&mut self);
    fn len(&self) -> usize;
    fn truncate(&mut self, len: usize);
    fn reserve(&mut self, additional: usize);
    fn push(&mut self, byte: u8);
    fn extend_from_slice(&mut self, bytes: &[u8]);
    fn extend_weights(&mut self, bytes: &[u8]);
    fn as_slice(&self) -> &[u8];
}

impl KeyBuf for Vec<u8> {
    #[inline]
    fn clear(&mut self) {
        Vec::clear(self);
    }
    #[inline]
    fn len(&self) -> usize {
        Vec::len(self)
    }
    #[inline]
    fn truncate(&mut self, len: usize) {
        Vec::truncate(self, len);
    }
    #[inline]
    fn reserve(&mut self, additional: usize) {
        Vec::reserve(self, additional);
    }
    #[inline]
    fn push(&mut self, byte: u8) {
        Vec::push(self, byte);
    }
    #[inline]
    fn extend_from_slice(&mut self, bytes: &[u8]) {
        Vec::extend_from_slice(self, bytes);
    }
    #[inline]
    fn extend_weights(&mut self, bytes: &[u8]) {
        self.extend(bytes.iter().map(|&b| WEIGHTS[b as usize]));
    }
    #[inline]
    fn as_slice(&self) -> &[u8] {
        Vec::as_slice(self)
    }
}

impl<A: smallvec::Array<Item = u8>> KeyBuf for SmallVec<A> {
    #[inline]
    fn clear(&mut self) {
        SmallVec::clear(self);
    }
    #[inline]
    fn len(&self) -> usize {
        SmallVec::len(self)
    }
    #[inline]
    fn truncate(&mut self, len: usize) {
        SmallVec::truncate(self, len);
    }
    #[inline]
    fn reserve(&mut self, additional: usize) {
        SmallVec::reserve(self, additional);
    }
    #[inline]
    fn push(&mut self, byte: u8) {
        SmallVec::push(self, byte);
    }
    #[inline]
    fn extend_from_slice(&mut self, bytes: &[u8]) {
        SmallVec::extend_from_slice(self, bytes);
    }
    #[inline]
    fn extend_weights(&mut self, bytes: &[u8]) {
        self.extend(bytes.iter().map(|&b| WEIGHTS[b as usize]));
    }
    #[inline]
    fn as_slice(&self) -> &[u8] {
        SmallVec::as_slice(self)
    }
}

#[inline]
fn push_ascii<B: KeyBuf>(byte: u8, key: &mut B, hyphens: &mut Ties) {
    match (WEIGHTS[byte as usize], byte) {
        // Windows puts DEL after the other control characters, before the
        // apostrophe. No tie-break has the weight of the space (0x20).
        (0, 0x7F) => push_tie(hyphens, key.len(), u32::from(b' ')),
        (0, _) => push_tie(hyphens, key.len(), u32::from(byte)),
        (weight, _) => key.push(weight),
    }
}

/// Calls `f` with each character that `nfd` gives for the lowercased text.
/// `nfd` is not used because it can allocate for each text with a few marks
/// in a row: its buffer cannot be reused, and its sort is stable. Places are
/// unique, so the unstable sort here, which never allocates, gives the same
/// order.
fn for_each_nfd(text: &str, marks: &mut Marks, mut f: impl FnMut(char)) {
    marks.clear();
    for ch in text.chars().flat_map(char::to_lowercase) {
        decompose_canonical(ch, |ch| {
            let class = canonical_combining_class(ch);
            if class != 0 {
                let place = marks.len();
                marks.push((class, place, ch));
            } else {
                marks.sort_unstable();
                marks.drain(..).for_each(|(.., mark)| f(mark));
                f(ch);
            }
        });
    }
    marks.sort_unstable();
    marks.drain(..).for_each(|(.., mark)| f(mark));
}

fn write_sort_key_buf<B: KeyBuf>(text: &str, key: &mut B, scratch: &mut KeyScratch) {
    key.clear();
    // Single-pass ASCII fast path: map every byte through `WEIGHTS` in one
    // tight loop (auto-vectorisable), then scan for 0 (a tie-break or non-ASCII
    // byte). Plain ASCII strings without tie-breaks finish right here.
    key.extend_weights(text.as_bytes());
    let Some(first_zero) = key.as_slice().iter().position(|&b| b == 0) else {
        return;
    };
    // Every byte before `first_zero` was a plain ASCII primary character (ccc 0,
    // 1-to-1 lowercase, no NFD decomposition, no ties), so its weights are
    // already in `key[..first_zero]` and `first_zero` is a UTF-8 char boundary.
    key.truncate(first_zero);

    let KeyScratch {
        accents,
        hyphens,
        marks,
    } = scratch;
    accents.clear();
    hyphens.clear();
    let rest = &text[first_zero..];
    if rest.is_ascii() {
        for &byte in rest.as_bytes() {
            push_ascii(byte, key, hyphens);
        }
    } else {
        for_each_nfd(rest, marks, |ch| match ch {
            '\0'..='\x7F' => push_ascii(ch as u8, key, hyphens),
            // The soft hyphen and zero-width no-break space add nothing to
            // the key. They are still there for `for_each_nfd`, so marks on
            // their two sides are not put in order together.
            '\u{ad}' | '\u{feff}' => {}
            '\u{2010}'..='\u{2014}' => push_tie(hyphens, key.len(), ch as u32),
            'ς' => key.extend_from_slice("σ".as_bytes()),
            _ if is_combining_mark(ch) => {
                push_tie(accents, key.len(), accent_weight(ch));
            }
            _ => {
                if let Some((letters, accent)) = special_letter(ch) {
                    key.extend_weights(letters.as_bytes());
                    if let Some(weight) = accent {
                        push_tie(accents, key.len(), weight);
                    }
                } else if let Some(weight) = symbol_weight(ch) {
                    key.push(weight);
                } else {
                    key.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
                }
            }
        });
    }
    // Grow the buffer once for the last two parts.
    key.reserve(match (accents.len(), hyphens.len()) {
        (0, 0) => return,
        (accents, 0) => 1 + accents,
        (accents, hyphens) => 2 + accents + hyphens,
    });
    key.push(0);
    key.extend_from_slice(accents);
    if !hyphens.is_empty() {
        key.push(0);
        key.extend_from_slice(hyphens);
    }
}

/// Write the key of `text` into `key`, reusing its buffer and `scratch`.
///
/// Keys compare as bytes. A key has up to three parts, with a 0 before the
/// second and the third; empty parts at the end are left out:
///
/// 1. the weights or UTF-8 bytes of the base letters, digits and symbols,
///    none of them 0
/// 2. the accents
/// 3. the apostrophes, hyphens, dashes and ASCII control characters not in
///    `ORDER`
pub(crate) fn write_sort_key(text: &str, key: &mut Vec<u8>, scratch: &mut KeyScratch) {
    write_sort_key_buf(text, key, scratch);
}

/// Build the sort key for `text` into stack-backed buffers and pass its bytes
/// to `f`.
///
/// Avoids heap allocation when `text.len() <= 128`, the resulting key fits in
/// 128 bytes, there are at most 4 accent ties, at most 4 hyphen/apostrophe/
/// control ties, and at most 4 consecutive combining marks; inputs exceeding
/// any of those inline limits spill the corresponding buffer to the heap.
#[inline]
pub(crate) fn with_sort_key<R>(text: &str, f: impl FnOnce(&[u8]) -> R) -> R {
    let mut key = SmallVec::<[u8; 128]>::new();
    let mut scratch = KeyScratch::default();
    write_sort_key_buf(text, &mut key, &mut scratch);
    f(&key)
}

/// The key of a text in Excel's order (see [`write_sort_key`]).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TextSortKey(Box<[u8]>);

impl TextSortKey {
    pub(crate) fn new(text: &str) -> Self {
        if text.len() <= 128 {
            return with_sort_key(text, Self::from_bytes);
        }
        let mut key = Vec::with_capacity(text.len());
        write_sort_key(text, &mut key, &mut KeyScratch::default());
        Self(key.into_boxed_slice())
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Self {
        Self(Box::from(bytes))
    }

    #[inline]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

#[inline]
fn ascii_tie_weight(byte: u8) -> u8 {
    if byte == 0x7F { b' ' } else { byte }
}

/// Fast-path comparison for ASCII bytes, including ASCII tie-breaks (`-`, `'`,
/// and control characters) without allocating or writing keys.
///
/// Also returns `Some(Ordering::Equal)` in a single pass for byte-identical
/// non-ASCII strings. Returns `None` if a non-ASCII byte (`>= 0x80`) is
/// encountered before the comparison can be decided, so the caller can fall
/// back to full sort-key collation on the whole strings.
#[inline]
pub(crate) fn compare_ascii_opt(a: &[u8], b: &[u8]) -> Option<Ordering> {
    // Skip identical prefix (8 bytes at a time, then byte-by-byte), tracking
    // whether any skipped byte was non-ASCII.
    let min_len = a.len().min(b.len());
    let mut prefix = 0usize;
    let mut non_ascii = 0u64;
    while prefix + 8 <= min_len {
        let wa = u64::from_ne_bytes(a[prefix..prefix + 8].try_into().unwrap());
        let wb = u64::from_ne_bytes(b[prefix..prefix + 8].try_into().unwrap());
        if wa != wb {
            break;
        }
        non_ascii |= wa & 0x8080_8080_8080_8080;
        prefix += 8;
    }
    while prefix < min_len {
        let ba = a[prefix];
        if ba != b[prefix] {
            break;
        }
        non_ascii |= u64::from(ba & 0x80);
        prefix += 1;
    }

    if prefix == a.len() && prefix == b.len() {
        return Some(Ordering::Equal);
    }
    if non_ascii != 0 {
        return None;
    }

    // Fast path for the common case where the first differing byte on both
    // sides is a primary ASCII character with distinct weights.
    if prefix < min_len {
        let wa = WEIGHTS[a[prefix] as usize];
        let wb = WEIGHTS[b[prefix] as usize];
        if wa != 0 && wb != 0 && wa != wb {
            return Some(wa.cmp(&wb));
        }
    }

    // Pass 1: compare primary weights from `prefix`, skipping ASCII tie-breaks
    // (WEIGHTS[byte] == 0 && byte < 0x80). Any byte >= 0x80 bails out.
    let mut i = prefix;
    let mut j = prefix;
    let mut saw_tie = false;
    loop {
        let wa = loop {
            if i == a.len() {
                break 0u8;
            }
            let byte = a[i];
            let w = WEIGHTS[byte as usize];
            if w != 0 {
                i += 1;
                break w;
            }
            if byte >= 0x80 {
                return None;
            }
            saw_tie = true;
            i += 1;
        };
        let wb = loop {
            if j == b.len() {
                break 0u8;
            }
            let byte = b[j];
            let w = WEIGHTS[byte as usize];
            if w != 0 {
                j += 1;
                break w;
            }
            if byte >= 0x80 {
                return None;
            }
            saw_tie = true;
            j += 1;
        };
        if wa != wb {
            // 0 represents end-of-string, which sorts strictly before every
            // primary weight (1..=127), matching `None < Some(w)`.
            return Some(wa.cmp(&wb));
        }
        if wa == 0 {
            break;
        }
    }

    if !saw_tie {
        return Some(Ordering::Equal);
    }

    // Pass 2: primary weights are equal and at least one suffix contained an
    // ASCII tie-break (and Pass 1 verified every byte in both strings is ASCII).
    // If both lengths are <= MAX_POSITION, ties in the identical ASCII prefix
    // are identical and cannot saturate, so we can start Pass 2 at `prefix`.
    // Otherwise start from 0 so saturation at MAX_POSITION matches `write_sort_key`.
    let start = if a.len() <= MAX_POSITION && b.len() <= MAX_POSITION {
        prefix
    } else {
        0
    };
    let mut ia = start;
    let mut ib = start;
    let mut base_a = 0usize;
    let mut base_b = 0usize;
    loop {
        let tie_a = loop {
            if ia == a.len() {
                break None;
            }
            let byte = a[ia];
            ia += 1;
            if WEIGHTS[byte as usize] != 0 {
                base_a += 1;
            } else {
                break Some((base_a.min(MAX_POSITION), ascii_tie_weight(byte)));
            }
        };
        let tie_b = loop {
            if ib == b.len() {
                break None;
            }
            let byte = b[ib];
            ib += 1;
            if WEIGHTS[byte as usize] != 0 {
                base_b += 1;
            } else {
                break Some((base_b.min(MAX_POSITION), ascii_tie_weight(byte)));
            }
        };
        match (tie_a, tie_b) {
            (None, None) => return Some(Ordering::Equal),
            (Some(_), None) => return Some(Ordering::Greater),
            (None, Some(_)) => return Some(Ordering::Less),
            (Some((pa, wa)), Some((pb, wb))) => {
                // Earlier tie-break (smaller `base_len`) has a larger negated
                // position, so it sorts greater.
                match pb.cmp(&pa).then_with(|| wa.cmp(&wb)) {
                    Ordering::Equal => {}
                    ord => return Some(ord),
                }
            }
        }
    }
}

/// `a` against `b` in Excel's order, as their keys compare.
pub(crate) fn compare(a: &str, b: &str) -> Ordering {
    if let Some(ord) = compare_ascii_opt(a.as_bytes(), b.as_bytes()) {
        return ord;
    }
    with_sort_key(a, |ka| with_sort_key(b, |kb| ka.cmp(kb)))
}

/// `compare(text, operand)` for many texts against one operand, whose sort
/// key is built once instead of for every comparison.
#[derive(Debug, Clone)]
pub(crate) struct CompareTo<'b> {
    operand: &'b str,
    key: TextSortKey,
}

impl<'b> CompareTo<'b> {
    pub(crate) fn new(operand: &'b str) -> Self {
        Self {
            operand,
            key: TextSortKey::new(operand),
        }
    }

    /// The same ordering as `compare(text, operand)`.
    pub(crate) fn compare(&self, text: &str) -> Ordering {
        if let Some(ord) = compare_ascii_opt(text.as_bytes(), self.operand.as_bytes()) {
            return ord;
        }
        with_sort_key(text, |k| k.cmp(self.key.as_bytes()))
    }
}

/// Whether [`compare`] finds `a` and `b` equal.
pub(crate) fn equal(a: &str, b: &str) -> bool {
    if a.as_bytes() == b.as_bytes() {
        return true;
    }
    if a.is_ascii() && b.is_ascii() {
        // Each ASCII byte adds one byte to the first part of the key or one
        // tie-break, whatever its position. So equal keys mean equal lengths.
        if a.len() != b.len() {
            return false;
        }
        // They also mean that the texts differ at most in case, unless the
        // texts are long enough for tie-breaks to reach `MAX_POSITION`.
        if a.len() <= MAX_POSITION {
            return a.eq_ignore_ascii_case(b);
        }
        return compare_ascii_opt(a.as_bytes(), b.as_bytes())
            .expect("both inputs are ASCII")
            .is_eq();
    }
    compare(a, b).is_eq()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::authority::tests::alloc::measure;
    use proptest::prelude::*;
    use std::cmp::Reverse;
    use unicode_normalization::UnicodeNormalization;

    /// `compare`, after checking that the keys, `CompareTo`, the opposite
    /// comparison and `equal` agree with it.
    fn order(a: &str, b: &str) -> Ordering {
        let ordering = compare(a, b);
        let keys = TextSortKey::new(a).cmp(&TextSortKey::new(b));
        assert_eq!(ordering, keys, "{a:?} {b:?}");
        assert_eq!(compare(b, a), ordering.reverse(), "{b:?} {a:?}");
        assert_eq!(CompareTo::new(b).compare(a), ordering, "{a:?} {b:?}");
        assert_eq!(
            CompareTo::new(a).compare(b),
            ordering.reverse(),
            "{b:?} {a:?}"
        );
        assert_eq!(equal(a, b), ordering.is_eq(), "{a:?} {b:?}");
        assert_eq!(equal(b, a), ordering.is_eq(), "{a:?} {b:?}");
        ordering
    }

    /// Sheet `Chars` of the probe, without the characters this key does not
    /// order as Excel does: the characters Excel ranks alike, in its order.
    /// All of ASCII, the Latin-1 letters, and the rest of `ORDER` and of the
    /// special letters that the sheet has.
    #[rustfmt::skip]
    const RANKS: &[&str] = &[
        " ", "\u{a0}", "!", "\"", "#", "$", "%", "&", "(", ")", "*", ",", ".", "/", ":", ";", "?",
        "@", "[", "\\", "]", "^", "_", "`", "{", "|", "}", "~", "¡", "¦", "¨", "¯", "´", "¸", "¿",
        "\u{2018}", "\u{2019}", "\u{201c}", "\u{201d}", "¢", "£", "¤", "¥", "€", "+", "<", "=",
        ">", "±", "«", "»", "×", "÷", "§", "©", "¬", "®", "°", "¶", "·", "…", "•",
        "0", "1", "2", "3", "4", "5", "6", "7", "8", "9",
        "Aa", "Áá", "Àà", "Ââ", "Ää", "Ãã", "Åå", "Ææ", "Bb", "Cc", "Çç", "Dd", "Đđ", "Ðð",
        "Ee", "Éé", "Èè", "Êê", "Ëë", "Ff", "Gg", "Hh", "Ħħ", "Ii", "ı", "Íí", "Ìì", "Îî", "Ïï",
        "Ĳĳ", "Jj", "Kk", "Ll", "Łł", "Mm", "Nn", "Ññ", "Oo", "Óó", "Òò", "Ôô", "Öö", "Õõ", "Øø",
        "Œœ", "Pp", "Qq", "Rr", "Ss", "ßẞ", "Tt", "Þþ", "Ŧŧ", "Uu", "Úú", "Ùù", "Ûû", "Üü", "Vv",
        "Ww", "Xx", "Yy", "Ýý", "ÿ", "Zz",
    ];

    /// The soft hyphen and the tie-breaks of sheet `Chars`, in Excel's order.
    /// Alone, they come before `RANKS`. Between `a` and `b`, they come after
    /// `æ`, since `"aæb"` is `"aaeb"`.
    const TIE_BREAK_RANKS: &[&str] = &[
        "\u{ad}", "'", "-", "\u{2010}", "\u{2011}", "\u{2012}", "\u{2013}", "\u{2014}",
    ];

    #[test]
    fn characters_are_in_excels_order() {
        let after_ae = RANKS.iter().position(|&c| c == "Ææ").unwrap() + 1;
        let alone = [TIE_BREAK_RANKS, RANKS].concat();
        let in_word = [&RANKS[..after_ae], TIE_BREAK_RANKS, &RANKS[after_ae..]].concat();
        for (ranks, before, after) in [(alone, "", ""), (in_word, "a", "b")] {
            let words: Vec<(usize, String)> = ranks
                .iter()
                .enumerate()
                .flat_map(|(rank, chars)| {
                    chars
                        .chars()
                        .map(move |c| (rank, format!("{before}{c}{after}")))
                })
                .collect();
            for (a_rank, a) in &words {
                for (b_rank, b) in &words {
                    assert_eq!(order(a, b), a_rank.cmp(b_rank), "{a:?} {b:?}");
                }
            }
        }
    }

    /// `ŧ` is a letter between `t` and `u`, not an accented `t`. Excel puts
    /// `aŧb` after `aþb`, which is `athb`. Only Windows was asked the rest.
    #[test]
    fn t_with_stroke_is_its_own_letter() {
        assert_eq!(order("aŧb", "aþb"), Ordering::Greater);
        assert_eq!(order("ŧa", "tz"), Ordering::Greater);
        assert_eq!(order("ŧ", "u"), Ordering::Less);
        // The other letters with a stroke, and ð and ı, are accented letters.
        for (special, letter) in [
            ("ø", "o"),
            ("đ", "d"),
            ("ł", "l"),
            ("ħ", "h"),
            ("ð", "d"),
            ("ı", "i"),
        ] {
            let (a, b) = (format!("{special}a"), format!("{letter}b"));
            assert_eq!(order(&a, &b), Ordering::Less, "{a} {b}");
        }
    }

    /// Windows' order; none of these were probed in Excel except DEL.
    #[test]
    fn whitespace_and_control_characters_are_in_windows_order() {
        for pair in [" ", "\u{a0}", "\t", "\n", "\u{b}", "\u{c}", "\r", "!"].windows(2) {
            let (a, b) = (format!("a{}b", pair[0]), format!("a{}b", pair[1]));
            assert_eq!(order(&a, &b), Ordering::Less, "{a:?} {b:?}");
        }
        let controls = (1..=8).chain(0xE..=0x1F).chain([0x7F]).map(char::from);
        let ties: Vec<char> = controls.chain(['\'', '-', '\u{2010}']).collect();
        for pair in ties.windows(2) {
            let (a, b) = (format!("a{}b", pair[0]), format!("a{}b", pair[1]));
            assert_eq!(order(&a, &b), Ordering::Less, "{a:?} {b:?}");
            assert_eq!(order(&a, "ab"), Ordering::Greater, "{a:?}");
        }
    }

    /// Excel: `UNICHAR(127)<"'"` is TRUE, `"a"&UNICHAR(127)&"b">"ab"` is TRUE,
    /// `="a"&UNICHAR(127)&"b"="a b"` is FALSE. DEL encodes as tie-break weight 0x20.
    #[test]
    fn del_is_tie_break_of_weight_0x20() {
        assert_eq!(order("\x7f", "'"), Ordering::Less);
        assert_eq!(order("a\x7fb", "ab"), Ordering::Greater);
        assert_ne!(order("a\x7fb", "a b"), Ordering::Equal);
        assert_eq!(order("a\x1fb", "a\x7fb"), Ordering::Less);
        assert_eq!(order("a\x7fb", "a'b"), Ordering::Less);
        let key = TextSortKey::new("\x7f");
        assert_eq!(
            &key.0[..],
            &[0, 0, 0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x20]
        );
    }

    /// Excel: `="a"&UNICHAR(65279)&"b"="ab"` and `="a"&UNICHAR(173)&"b"="ab"` are TRUE.
    #[test]
    fn soft_hyphen_and_bom_add_nothing() {
        for ignored in ['\u{ad}', '\u{feff}'] {
            assert_eq!(order(&format!("{ignored}"), ""), Ordering::Equal);
            assert_eq!(order(&format!("a{ignored}b"), "ab"), Ordering::Equal);
            assert_eq!(
                TextSortKey::new(&format!("a{ignored}b")),
                TextSortKey::new("ab")
            );
        }
    }

    /// Unlike Windows, the key does not ignore NUL.
    #[test]
    fn nul_breaks_ties() {
        assert_eq!(order("a\0b", "ab"), Ordering::Greater);
        assert_eq!(order("a\0b", "a\x01b"), Ordering::Less);
        assert_eq!(order("\0", ""), Ordering::Greater);
    }

    #[test]
    fn made_up_accents_are_not_real_marks() {
        for (special, letter) in [('ø', 'o'), ('đ', 'd'), ('ł', 'l'), ('ħ', 'h'), ('ð', 'd')] {
            for mark in ['\u{335}', '\u{337}', '\u{338}', '\u{e01ef}'] {
                let marked = format!("{letter}{mark}");
                assert_ne!(order(&special.to_string(), &marked), Ordering::Equal);
            }
        }
        assert_ne!(order("đ", "ð"), Ordering::Equal);
        for mark in ACCENTS {
            assert_ne!(order("ı", &format!("i{mark}")), Ordering::Equal);
        }
    }

    /// Pins what the key does where it is known to differ. Excel puts `ª`
    /// before `æ` (sheet `Chars`). Excel was not probed for the other two:
    /// Windows puts `đ` before `d` with U+0338, and ignores the soft hyphen
    /// even between two marks.
    #[test]
    fn known_differences_from_excel_and_windows() {
        assert_eq!(order("ª", "æ"), Ordering::Greater);
        assert_eq!(order("đ", "d\u{338}"), Ordering::Greater);
        let (with, without) = ("a\u{301}\u{ad}\u{327}", "a\u{301}\u{327}");
        assert_eq!(order(with, without), Ordering::Less);
        // Excel's pair 14: no marks around the soft hyphen.
        assert_eq!(order("a\u{ad}b", "ab"), Ordering::Equal);
    }

    #[test]
    fn symbol_weight_finds_every_character_of_the_order() {
        for (i, ch) in ORDER.chars().enumerate() {
            let weight = if ch.is_ascii() {
                Some(WEIGHTS[ch as usize])
            } else {
                symbol_weight(ch)
            };
            assert_eq!(weight, Some(i as u8 + 1), "{ch:?}");
        }
    }

    #[test]
    fn tie_positions_never_look_like_a_separator() {
        const LIMIT: usize = 0x00FF_FFFF;
        assert_eq!(tie_position(0), u32::MAX);
        assert!(tie_position(0) > tie_position(1));
        assert!(tie_position(LIMIT - 1) > tie_position(LIMIT));
        assert_eq!(tie_position(LIMIT), 0xFF00_0000);
        for past in [LIMIT + 1, u32::MAX as usize, usize::MAX] {
            assert_eq!(tie_position(past), tie_position(LIMIT));
        }
        for position in [0, 1, 32_767, LIMIT - 1, LIMIT, usize::MAX] {
            assert_eq!(tie_position(position).to_be_bytes()[0], 0xFF);
        }
    }

    /// Two ASCII texts that differ in where their hyphen is: after `start`
    /// letters, and after one more.
    fn hyphen_after(start: usize) -> [String; 2] {
        ["-aa", "a-a"].map(|end| {
            let mut text = String::with_capacity(start + end.len());
            text.extend(std::iter::repeat_n('a', start));
            text.push_str(end);
            text
        })
    }

    /// Real texts around the last position, not just the encoder. Each pair
    /// takes 32 MiB, and one is built at a time.
    #[test]
    fn equal_agrees_with_compare_past_the_last_position() {
        const LIMIT: usize = 0x00FF_FFFF;
        for (start, len, ordering) in [
            // Both hyphens have the last position.
            (LIMIT, LIMIT + 3, Ordering::Equal),
            // Too long for the shortcut, but their hyphens still have
            // different positions: LIMIT - 1 and LIMIT.
            (LIMIT - 1, LIMIT + 2, Ordering::Greater),
            // The longest texts that take the shortcut.
            (LIMIT - 3, LIMIT, Ordering::Greater),
        ] {
            let [a, b] = hyphen_after(start);
            assert_eq!((a.len(), b.len()), (len, len));
            // Not `assert_eq!` on the texts: it would print them.
            assert!(!a.eq_ignore_ascii_case(&b));
            let (got_cmp, cmp_used) = measure(None, || compare(&a, &b));
            assert_eq!(got_cmp, ordering, "{start}");
            assert_eq!(cmp_used.allocs, 0, "compare {start}");
            let (got_eq, used) = measure(None, || equal(&a, &b));
            assert_eq!(got_eq, ordering.is_eq(), "{start}");
            assert_eq!(used.allocs, 0, "equal {start}");
        }
    }

    /// Even when one or both of them are too long for the case shortcut. In
    /// the last pair, the base letters are the same and every hyphen has the
    /// last position: only the number of hyphens differs.
    #[test]
    fn equal_builds_no_keys_for_ascii_texts_of_different_lengths() {
        const LIMIT: usize = 0x00FF_FFFF;
        let hyphens = "-".repeat(LIMIT + 1);
        let mut letters = "a".repeat(LIMIT);
        letters.push_str("--");
        let one_hyphen = &letters[..=LIMIT];
        assert_eq!(compare(&letters, one_hyphen), Ordering::Greater);
        for (case, long, short) in [
            ("one hyphen", &hyphens[..], "-"),
            ("empty", &hyphens[..], ""),
            ("last position", &letters[..], one_hyphen),
        ] {
            for (a, b) in [(long, short), (short, long)] {
                let (equal, used) = measure(None, || equal(a, b));
                assert!(!equal, "{case}");
                assert_eq!(used.allocs, 0, "{case}");
            }
        }
    }

    /// The length says nothing about a text that is not ASCII. The last text
    /// is also longer than `MAX_POSITION`.
    #[test]
    fn texts_that_are_not_ascii_can_be_equal_with_different_lengths() {
        for (a, b) in [
            ("\u{ad}", ""),
            ("a\u{ad}b", "ab"),
            ("\u{feff}", ""),
            ("a\u{feff}b", "ab"),
            ("e\u{301}", "é"),
        ] {
            assert_ne!(a.len(), b.len());
            assert_eq!(order(a, b), Ordering::Equal, "{a:?} {b:?}");
        }
        let soft_hyphens = "\u{ad}".repeat(0x0080_0000);
        assert!(soft_hyphens.len() > MAX_POSITION);
        assert!(equal(&soft_hyphens, ""));
        assert!(equal("", &soft_hyphens));
    }

    #[test]
    fn equal_does_not_allocate_for_ascii_text() {
        for (a, b) in [
            ("AB-123", "ab-123"),
            ("AB-123", "AB1-23"),
            ("it's", "its"),
            ("a\0b", "A\0B"),
            ("", ""),
        ] {
            let (_, used) = measure(None, || equal(a, b));
            assert_eq!(used.allocs, 0, "{a:?} {b:?}");
        }
    }

    #[test]
    fn only_ties_make_a_key_longer_than_its_text() {
        let len = |text: &str| TextSortKey::new(text).0.len();
        let plain: String = (0..=0x7F_u8)
            .filter(|&byte| WEIGHTS[byte as usize] != 0)
            .map(char::from)
            .collect();
        assert_eq!(plain.len(), 98);
        assert_eq!(len(&plain), plain.len());
        assert_eq!(len(""), 0);
        assert_eq!(len("AB-123"), 5 + 2 + 8);
        assert_eq!(len("é"), 1 + 1 + 8);
        assert_eq!(len("é-"), 1 + 1 + 8 + 1 + 8);
    }

    /// What `for_each_nfd` gives, after checking that `nfd` gives the same.
    fn check_nfd(text: &str, marks: &mut Marks) -> String {
        let mut got = String::new();
        for_each_nfd(text, marks, |ch| got.push(ch));
        let want: String = text.chars().flat_map(char::to_lowercase).nfd().collect();
        assert_eq!(got, want, "{text:?}");
        got
    }

    /// Whether `ch` has a lowercase, or a decomposition or a combining class
    /// once lowercased.
    fn nfd_can_change(ch: char) -> bool {
        !ch.to_lowercase().eq([ch])
            || ch.to_lowercase().any(|ch| {
                let mut same = canonical_combining_class(ch) == 0;
                decompose_canonical(ch, |part| same &= part == ch);
                !same
            })
    }

    /// Characters alone and among marks of other classes on both sides.
    ///
    /// Checking all of Unicode this way is slow. After U+2FFFF, this checks
    /// only the characters that `nfd_can_change` finds, however many a later
    /// version of the tables adds. Up to there, it checks them all, and that
    /// `nfd_can_change` finds those, and only those, that `nfd` changes.
    #[test]
    fn every_character_is_decomposed_and_ordered_as_nfd_does() {
        let mut marks = Marks::new();
        for ch in '\0'..=char::MAX {
            let can_change = nfd_can_change(ch);
            if ch > '\u{2ffff}' && !can_change {
                continue;
            }
            check_nfd(ch.encode_utf8(&mut [0; 4]), &mut marks);
            let among_marks = check_nfd(
                &format!("a\u{301}\u{327}{ch}\u{316}\u{338}\u{300}"),
                &mut marks,
            );
            // The marks on each side in order, and `ch` still between them.
            let unchanged = format!("a\u{327}\u{301}{ch}\u{338}\u{316}\u{300}");
            assert_eq!(can_change, among_marks != unchanged, "{ch:?}");
        }
    }

    /// What a character adds to one of the three parts of the reference order.
    #[derive(Debug, Clone, Copy)]
    enum Part {
        Base(u32),
        /// A real mark, with its canonical combining class.
        Mark(u8, u32),
        /// The accent of a special letter.
        MadeUp(u32),
        Tie(u32),
    }
    use Part::{Base, MadeUp, Mark, Tie};

    const ACUTE: Part = Mark(230, 1);
    const CIRCUMFLEX: Part = Mark(230, 4);

    /// The reference order, written by hand and not from the tables above: a
    /// few characters of each kind. Only the order of the numbers of each
    /// part matters.
    const ALPHABET: &[(char, &[Part])] = &[
        (' ', &[Base(1)]),
        ('\u{a0}', &[Base(2)]),
        ('\t', &[Base(3)]),
        ('!', &[Base(4)]),
        ('_', &[Base(5)]),
        ('€', &[Base(6)]),
        ('+', &[Base(7)]),
        ('≠', &[Base(8), Mark(1, 8)]),
        ('=', &[Base(8)]),
        ('0', &[Base(9)]),
        ('a', &[Base(10)]),
        ('A', &[Base(10)]),
        ('d', &[Base(11)]),
        ('e', &[Base(12)]),
        ('f', &[Base(13)]),
        ('h', &[Base(14)]),
        ('i', &[Base(15)]),
        ('o', &[Base(16)]),
        ('s', &[Base(17)]),
        ('t', &[Base(18)]),
        ('ŧ', &[Base(19)]),
        ('Ŧ', &[Base(19)]),
        ('z', &[Base(20)]),
        ('σ', &[Base(21)]),
        ('ς', &[Base(21)]),
        ('Σ', &[Base(21)]),
        ('я', &[Base(22)]),
        ('日', &[Base(23)]),
        ('😀', &[Base(24)]),
        ('é', &[Base(12), ACUTE]),
        ('ế', &[Base(12), CIRCUMFLEX, ACUTE]),
        ('İ', &[Base(15), Mark(230, 3)]),
        ('ß', &[Base(17), Base(17)]),
        ('ẞ', &[Base(17), Base(17)]),
        ('æ', &[Base(10), Base(12)]),
        ('ǽ', &[Base(10), Base(12), ACUTE]),
        ('þ', &[Base(18), Base(14)]),
        ('\u{fb01}', &[Base(13), Base(15)]),
        ('ı', &[Base(15), MadeUp(0)]),
        ('ø', &[Base(16), MadeUp(9)]),
        ('Ǿ', &[Base(16), MadeUp(9), ACUTE]),
        ('đ', &[Base(11), MadeUp(9)]),
        ('Ð', &[Base(11), MadeUp(10)]),
        ('\u{301}', &[ACUTE]),
        ('\u{300}', &[Mark(230, 2)]),
        ('\u{302}', &[CIRCUMFLEX]),
        ('\u{328}', &[Mark(202, 5)]),
        ('\u{327}', &[Mark(202, 6)]),
        ('\u{316}', &[Mark(220, 7)]),
        ('\u{338}', &[Mark(1, 8)]),
        ('\u{ad}', &[]),
        ('\u{feff}', &[]),
        ('\0', &[Tie(0)]),
        ('\x01', &[Tie(1)]),
        ('\x1f', &[Tie(2)]),
        ('\x7f', &[Tie(3)]),
        ('\'', &[Tie(4)]),
        ('-', &[Tie(5)]),
        ('\u{2010}', &[Tie(6)]),
        ('\u{2014}', &[Tie(7)]),
    ];

    /// Where a tie-break is (an earlier one sorts later), and its number.
    type Place = (Reverse<usize>, u32);

    /// Moves `marks`, found in a row after `at` base letters, to `accents`,
    /// sorted by class as canonical equivalence asks.
    fn end_marks(marks: &mut Vec<(u8, u32)>, accents: &mut Vec<Place>, at: usize) {
        marks.sort_by_key(|&(class, _)| class);
        accents.extend(marks.drain(..).map(|(_, number)| (Reverse(at), number)));
    }

    /// The three parts of a text of `ALPHABET`, in the order they compare.
    /// Positions count base letters, not bytes.
    fn reference(text: &str) -> (Vec<u32>, Vec<Place>, Vec<Place>) {
        let (mut base, mut accents, mut ties) = (Vec::new(), Vec::new(), Vec::new());
        let mut marks = Vec::new();
        for ch in text.chars() {
            let (_, parts) = ALPHABET.iter().find(|(c, _)| *c == ch).unwrap();
            if parts.is_empty() {
                end_marks(&mut marks, &mut accents, base.len());
            }
            for &part in *parts {
                if let Mark(class, number) = part {
                    marks.push((class, number));
                    continue;
                }
                end_marks(&mut marks, &mut accents, base.len());
                match part {
                    Base(number) => base.push(number),
                    MadeUp(number) => accents.push((Reverse(base.len()), number)),
                    Tie(number) => ties.push((Reverse(base.len()), number)),
                    Mark(..) => unreachable!(),
                }
            }
        }
        end_marks(&mut marks, &mut accents, base.len());
        (base, accents, ties)
    }

    /// Two texts that share their start and their end, so that many are equal
    /// up to their tie-breaks, or one is the start of the other.
    fn similar_texts(
        text: impl Fn(usize) -> BoxedStrategy<String>,
    ) -> impl Strategy<Value = (String, String)> {
        (text(6), text(3), text(3), text(6))
            .prop_map(|(start, a, b, end)| (format!("{start}{a}{end}"), format!("{start}{b}{end}")))
    }

    /// Pairs sharing a plain ASCII prefix and ending in a tie char, non-ASCII
    /// char, expansion (`ß`, `æ`), or empty tail to exercise the fast-path bailout.
    fn fast_path_boundary_pairs() -> impl Strategy<Value = (String, String)> {
        let prefix = proptest::collection::vec(
            proptest::sample::select(vec!['a', 'A', 'b', 's', 'e', '0', '_', ' ']),
            0..=8,
        )
        .prop_map(String::from_iter);
        let tail = proptest::sample::select(vec![
            "", "-", "'", "\x7f", "\0", "\u{ad}", "\u{feff}", "é", "e\u{301}", "ß", "ss", "æ",
            "ae", "œ", "oe", "a", "b", "s", "-a", "'a",
        ]);
        (prefix, tail.clone(), tail).prop_map(|(p, a, b)| (format!("{p}{a}"), format!("{p}{b}")))
    }

    fn alphabet_text(max: usize) -> BoxedStrategy<String> {
        let chars: Vec<char> = ALPHABET.iter().map(|(ch, _)| *ch).collect();
        proptest::collection::vec(proptest::sample::select(chars), 0..=max)
            .prop_map(String::from_iter)
            .boxed()
    }

    fn any_text(max: usize) -> BoxedStrategy<String> {
        proptest::collection::vec(any::<char>(), 0..=max)
            .prop_map(String::from_iter)
            .boxed()
    }

    /// Long texts that are mostly tie-breaks: marks in a row, of several
    /// classes, accented letters, hyphens, apostrophes and control characters.
    fn tie_rich_text() -> BoxedStrategy<String> {
        let chars = vec![
            'a', 'é', 'ế', 'ø', '\u{ad}', '\u{feff}', '-', '\'', '\u{2014}', '\x01', '\u{301}',
            '\u{300}', '\u{302}', '\u{327}', '\u{328}', '\u{316}', '\u{338}', '\u{345}', '\u{5b0}',
            '\u{903}', '\u{20dd}',
        ];
        let any = proptest::collection::vec(proptest::sample::select(chars), 0..400);
        let marks = proptest::sample::select(vec!['\u{301}', '\u{327}', '\u{316}', '\u{338}']);
        let row = proptest::collection::vec(marks, 0..400);
        (any, row)
            .prop_map(|(any, row)| any.into_iter().chain(row).collect())
            .boxed()
    }

    fn ascii_text(max: usize) -> BoxedStrategy<String> {
        proptest::collection::vec(0..=0x7F_u8, 0..=max)
            .prop_map(|bytes| bytes.into_iter().map(char::from).collect())
            .boxed()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(4096))]

        #[test]
        fn order_matches_the_three_parts((a, b) in similar_texts(alphabet_text)) {
            prop_assert_eq!(order(&a, &b), reference(&a).cmp(&reference(&b)));
        }

        #[test]
        fn compare_matches_the_keys_on_any_text((a, b) in similar_texts(any_text)) {
            order(&a, &b);
        }

        #[test]
        fn fast_path_boundaries_match_keys((a, b) in fast_path_boundary_pairs()) {
            order(&a, &b);
        }

        /// What the shortcut of `equal` needs. It does not hold once positions
        /// tie: see `equal_agrees_with_compare_past_the_last_position`.
        #[test]
        fn ascii_texts_are_equal_when_only_case_differs((a, b) in similar_texts(ascii_text)) {
            prop_assert_eq!(order(&a, &b).is_eq(), a.eq_ignore_ascii_case(&b));
            prop_assert_eq!(order(&a, &a.to_ascii_uppercase()), Ordering::Equal);
        }

        /// `=` compared lowercased texts before it used this order. Texts
        /// that were equal then still are.
        #[test]
        fn texts_equal_once_lowercased_are_equal(
            a in alphabet_text(6),
            b in any_text(6),
            end in proptest::sample::select(vec!["", "Σ", "ΑΣ", "ΑΣ.", "\u{130}", "\u{212a}"]),
        ) {
            let text = format!("{a}{b}{end}");
            prop_assert_eq!(order(&text, &text.to_lowercase()), Ordering::Equal);
        }

        #[test]
        fn a_reused_buffer_keeps_nothing((a, b) in similar_texts(alphabet_text)) {
            let (mut key, mut scratch) = (Vec::new(), KeyScratch::default());
            write_sort_key(&a, &mut key, &mut scratch);
            write_sort_key(&b, &mut key, &mut scratch);
            prop_assert_eq!(&key[..], &TextSortKey::new(&b).0[..]);
        }

        #[test]
        fn any_text_is_decomposed_and_ordered_as_nfd_does(text in any_text(12)) {
            check_nfd(&text, &mut Marks::new());
        }

        #[test]
        fn ascii_with_ties_and_long_prefixes_match_keys(
            prefix in proptest::collection::vec(0..=0x7F_u8, 0..=24)
                .prop_map(|bytes| bytes.into_iter().map(char::from).collect::<String>()),
            a_tail in ascii_text(12),
            b_tail in ascii_text(12),
        ) {
            let a = format!("{prefix}{a_tail}");
            let b = format!("{prefix}{b_tail}");
            let fast = compare_ascii_opt(a.as_bytes(), b.as_bytes());
            let keys = TextSortKey::new(&a).cmp(&TextSortKey::new(&b));
            prop_assert_eq!(fast, Some(keys), "{:?} {:?}", a, b);
            prop_assert_eq!(order(&a, &b), keys);
        }
    }

    #[test]
    fn compare_does_not_allocate_for_ascii_with_ties() {
        for (a, b) in [
            ("Item 0000001 Bx", "Item 0000002 Bx"),
            ("AB-0000001", "AB-0000002"),
            ("AB-0000001", "ab-0000001"),
            ("a-bc", "ab-c"),
            ("its", "it's"),
            ("a--b", "a-b"),
            ("a\x7fb", "a'b"),
            ("a\0b", "a\x01b"),
            ("0123456789-abcdef", "0123456789-abcde-f"),
            ("n0000001 Émilie Lefèvre", "n0000001 Émilie Lefèvre"),
            ("n0000001 Émilie Lefèvre", "n0000002 Émilie Lefèvre"),
        ] {
            let want = TextSortKey::new(a).cmp(&TextSortKey::new(b));
            let (got, used) = measure(None, || compare(a, b));
            assert_eq!(got, want, "{a:?} {b:?}");
            assert_eq!(used.allocs, 0, "compare({a:?}, {b:?}) allocated");
            let cmp_to = CompareTo::new(b);
            let (got2, used2) = measure(None, || cmp_to.compare(a));
            assert_eq!(got2, want, "CompareTo {a:?} {b:?}");
            assert_eq!(
                used2.allocs, 0,
                "CompareTo::compare({a:?}, {b:?}) allocated"
            );
        }
    }

    #[test]
    fn with_sort_key_and_text_sort_key_avoid_extra_allocations() {
        for text in [
            "Item 0000001 Bx",
            "AB-0000001",
            "n0000001 Émilie Lefèvre",
            "straße",
        ] {
            let mut vec_key = Vec::new();
            write_sort_key(text, &mut vec_key, &mut KeyScratch::default());

            let (matched, used_stack) = measure(None, || with_sort_key(text, |k| k == vec_key));
            assert!(matched, "{text:?}");
            assert_eq!(used_stack.allocs, 0, "with_sort_key({text:?}) allocated");

            let (boxed, used_new) = measure(None, || TextSortKey::new(text));
            assert_eq!(boxed.as_bytes(), vec_key.as_slice(), "{text:?}");
            assert_eq!(
                used_new.allocs, 1,
                "TextSortKey::new({text:?}) should do exactly 1 allocation, got {}",
                used_new.allocs
            );
        }

        let (ord, used_cmp) = measure(None, || {
            compare("n0000001 Émilie Lefèvre", "n0000001 Emilie Lefèvre")
        });
        assert_eq!(ord, Ordering::Greater);
        assert_eq!(
            used_cmp.allocs, 0,
            "short non-ASCII compare should use stack key buffer"
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// However many tie-breaks or marks in a row the texts have, buffers
        /// that have held them do not allocate again.
        #[test]
        fn reused_buffers_do_not_allocate_for_each_text(
            texts in proptest::collection::vec(tie_rich_text(), 1..4)
        ) {
            let (mut key, mut scratch) = (Vec::new(), KeyScratch::default());
            for text in &texts {
                check_nfd(text, &mut scratch.marks);
                write_sort_key(text, &mut key, &mut scratch);
            }
            let ((), again) = measure(None, || {
                for text in &texts {
                    write_sort_key(text, &mut key, &mut scratch);
                }
            });
            prop_assert_eq!(again.allocs, 0);
            prop_assert_eq!(&key[..], &TextSortKey::new(texts.last().unwrap()).0[..]);
        }
    }
}
