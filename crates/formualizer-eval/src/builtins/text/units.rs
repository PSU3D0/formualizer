//! Indexing units for text functions: Unicode scalar values (`char`) for
//! character functions and UTF-16 code units (`u16`) for byte-oriented (`*B`)
//! functions in non-DBCS locales.

pub(crate) trait TextUnit: Copy + Eq {
    const STAR: Self;
    const QUESTION: Self;
    const TILDE: Self;

    fn count(s: &str) -> usize;
    fn split(s: &str) -> Vec<Self>;
    fn join(units: &[Self]) -> String;
    fn utf16_len(units: &[Self]) -> usize;
}

impl TextUnit for char {
    const STAR: Self = '*';
    const QUESTION: Self = '?';
    const TILDE: Self = '~';

    #[inline]
    fn count(s: &str) -> usize {
        s.chars().count()
    }

    #[inline]
    fn split(s: &str) -> Vec<Self> {
        s.chars().collect()
    }

    #[inline]
    fn join(units: &[Self]) -> String {
        units.iter().copied().collect()
    }

    #[inline]
    fn utf16_len(units: &[Self]) -> usize {
        units.iter().map(|c| c.len_utf16()).sum()
    }
}

impl TextUnit for u16 {
    const STAR: Self = b'*' as u16;
    const QUESTION: Self = b'?' as u16;
    const TILDE: Self = b'~' as u16;

    #[inline]
    fn count(s: &str) -> usize {
        s.encode_utf16().count()
    }

    #[inline]
    fn split(s: &str) -> Vec<Self> {
        s.encode_utf16().collect()
    }

    #[inline]
    fn join(units: &[Self]) -> String {
        String::from_utf16_lossy(units)
    }

    #[inline]
    fn utf16_len(units: &[Self]) -> usize {
        units.len()
    }
}

#[cfg(test)]
mod tests {
    use super::TextUnit;

    #[test]
    fn char_unit_operations() {
        assert_eq!(char::count(""), 0);
        assert_eq!(char::count("a😀b"), 3);
        assert_eq!(char::count("e\u{0301}"), 2);

        let units = char::split("a😀b");
        assert_eq!(units, vec!['a', '😀', 'b']);
        assert_eq!(char::join(&units), "a😀b");
        assert_eq!(char::utf16_len(&units), 4);
        assert_eq!(char::utf16_len(&units[1..2]), 2);
        assert_eq!(char::utf16_len(&[]), 0);
    }

    #[test]
    fn u16_unit_operations() {
        assert_eq!(u16::count(""), 0);
        assert_eq!(u16::count("a😀b"), 4);
        assert_eq!(u16::count("é"), 1);
        assert_eq!(u16::count("e\u{0301}"), 2);

        let units = u16::split("a😀b");
        assert_eq!(units, vec![0x0061, 0xD83D, 0xDE00, 0x0062]);
        assert_eq!(u16::utf16_len(&units), 4);
        assert_eq!(u16::join(&units), "a😀b");

        // Lone surrogate halves become U+FFFD.
        assert_eq!(u16::join(&units[1..2]), "\u{FFFD}");
        assert_eq!(u16::join(&units[2..3]), "\u{FFFD}");
        assert_eq!(u16::join(&[0xD83D, 0x0061]), "\u{FFFD}a");
        assert_eq!(u16::join(&[0x0061, 0xDE00]), "a\u{FFFD}");

        // Adjacent high + low halves rejoin into the emoji.
        assert_eq!(u16::join(&[0xD83D, 0xDE00]), "😀");
        assert_eq!(u16::join(&[0x0061, 0xD83D, 0xDE00, 0x0062]), "a😀b");
    }
}
