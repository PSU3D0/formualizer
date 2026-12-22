"""Fixture: how Excel compares text in `=`, EXACT, MATCH/VLOOKUP, COUNTIF and SEARCH.

The reference data below was observed in Excel for Mac 16.115 (en_DE locale).
Operator caches use the Windows / en-GB invariant ordering selected in #842;
explicit differences are listed separately below and Mac equality observations
remain visible in the workbook. The Mac reference uses three comparisons:

* wide, for `=` and COUNTIF: case-insensitive, NFKD compatibility forms (also multi-character
  ones such as ligatures), NFC = NFD, ignorable code points (ZWSP, soft hyphen, ...) dropped,
  sharp s = ss, final sigma = sigma;
* narrow, for exact MATCH/VLOOKUP and SEARCH: case-insensitive and only single-code-point
  compatibility forms (superscript two = 2, fullwidth, no-break space);
* exact, for EXACT: code point by code point.

Each wildcard question mark consumes one UTF-16 unit. Matching a whole emoji
therefore takes two. SEARCH reports the match position in Unicode characters.
"""
from xlsxmini import Err, Sheet

DESCRIPTION = "Text comparison: invariant operators, wide COUNTIF, narrow MATCH/SEARCH, exact EXACT"

NA, VALUE = Err("#N/A"), Err("#VALUE!")

# (region -> rule in Excel, [(left, right, wide, narrow)]): `wide` is the result of `=` and
# COUNTIF, `narrow` that of exact MATCH/VLOOKUP/SEARCH, both observed in Excel.
REGIONS = [
    ("Case: both comparisons ignore case, Unicode simple case mappings included", [
        ("ä", "Ä", True, True),
        ("ß", "ẞ", True, True),
        ("K", "k", True, True),  # kelvin sign
        ("ſ", "s", True, True),
        ("ǆ", "ǅ", True, True),
        ("Ω", "ω", True, True),  # ohm sign
        ("µ", "μ", True, True),  # micro sign
        ("ⅰ", "I", True, True),
        ("ℌ", "H", True, True),
    ]),
    ("No Turkish or cross-script folding: dotless/dotted i and Cyrillic a differ everywhere", [
        ("ı", "I", False, False),
        ("İ", "i", False, False),
        ("а", "a", False, False),  # Cyrillic a
    ]),
    ("Sigma: final and medial sigma are equal in both comparisons", [
        ("ς", "Σ", True, True),
        ("ς", "σ", True, True),
        ("ας", "ΑΣ", True, True),
        ("ασ", "ΑΣ", True, True),
    ]),
    ("Sharp s: equals ss for = and COUNTIF, not for MATCH/SEARCH", [
        ("ß", "SS", True, False),
        ("ß", "ss", True, False),
        ("ss", "ß", True, False),
        ("straße", "STRASSE", True, False),
    ]),
    ("Single-code-point compatibility forms (m-squared, fullwidth, no-break spaces) fold in both", [
        ("²", "2", True, True),
        ("¹", "1", True, True),
        ("₂", "2", True, True),
        ("①", "1", True, True),
        ("Ａ", "A", True, True),
        ("１", "1", True, True),
        ("　", " ", True, True),  # ideographic space
        (" ", " ", True, True),  # no-break space
        (" ", " ", True, True),  # thin space
        (" ", " ", True, True),  # narrow no-break space
        ("ℓ", "l", True, True),
        ("ｱ", "ア", True, True),
        ("：", ":", True, True),
        ("m²", "M2", True, True),
    ]),
    ("Multi-code-point expansions (ligatures, trade mark, kg) fold for = and COUNTIF only", [
        ("ﬁ", "fi", True, False),
        ("ﬁx", "FIX", True, False),
        ("™", "TM", True, False),
        ("…", "...", True, False),
        ("㎏", "kg", True, False),
        ("㎡", "m²", True, False),
        ("№", "No", True, False),
        ("㈱", "(株)", True, False),
        ("ｶﾞ", "ガ", True, False),
    ]),
    ("Canonical equivalence (NFC vs NFD) folds for = and COUNTIF only", [
        ("é", "é", True, False),
        ("한", "한", True, False),
        ("é", "è", False, False),
    ]),
    ("Combining marks compare by accent group in equality and lookups", [
        ("e\u030d", "e\u030e", True, True),
        ("D\u032c", "D\u0316", True, True),
        ("a\u0336", "a\u0337", True, True),
        ("a\u030d", "a\u0316", False, False),
    ]),
    ("Ignorable code points (ZWSP, soft hyphen, ZWJ, BOM, DEL) are dropped by = and COUNTIF only", [
        ("ab", "a​b", True, False),
        ("ab", "a­b", True, False),
        ("ab", "a‍b", True, False),
        ("ab", "a﻿b", True, False),
        ("ab", "a\u007fb", True, False),
    ]),
    ("Astral characters: only the wide comparison folds them", [
        ("\U0001d400", "A", True, False),  # mathematical bold A
        ("\U0001d7cf", "1", True, False),  # mathematical bold 1
    ]),
    ("Never equal: accents, letter ligatures, whitespace and punctuation variants", [
        ("e", "é", False, False),
        ("ae", "æ", False, False),
        ("o", "ø", False, False),
        ("½", "1/2", False, False),
        ("a b", "a\tb", False, False),
        ("a b", "a  b", False, False),
        ("a-b", "a–b", False, False),
        ("a-b", "a−b", False, False),
        ("a'b", "a’b", False, False),
        ("a.b", "a·b", False, False),
    ]),
    ("Leading and trailing spaces are significant (SEARCH still finds the substring)", [
        ("ab", "ab ", False, False),
    ]),
    ("Fullwidth wildcard symbols compare as their literal ASCII equivalents", [
        ("＊", "*", True, True),
        ("？", "?", True, True),
        ("～", "~", True, True),
        ("＊", "xyz", False, False),
        ("？", "x", False, False),
    ]),
]

# Operators retain #842's canonical decomposition and selected letter expansions,
# rather than the Mac criteria comparison's general compatibility decomposition.
# These are explicit expectations from that policy, not results from this engine.
# The original Mac `wide` observations in REGIONS are never rewritten.
OPERATOR_DISTINCT_PAIRS = {
    # Compatibility forms stay distinct in the invariant sort order.
    ("ſ", "s"), ("µ", "μ"), ("ⅰ", "I"), ("ℌ", "H"),
    ("²", "2"), ("¹", "1"), ("₂", "2"), ("①", "1"),
    ("Ａ", "A"), ("１", "1"), ("\u3000", " "), ("\u00a0", " "),
    ("\u2009", " "), ("\u202f", " "), ("ℓ", "l"), ("ｱ", "ア"),
    ("：", ":"), ("m²", "M2"), ("™", "TM"), ("…", "..."),
    ("㎏", "kg"), ("㎡", "m²"), ("№", "No"), ("㈱", "(株)"), ("ｶﾞ", "ガ"),
    ("𝐀", "A"), ("𝟏", "1"), ("＊", "*"), ("？", "?"), ("～", "~"),
    # Invariant accents keep each mark; Mac criteria group some marks together.
    ("e\u030d", "e\u030e"), ("D\u032c", "D\u0316"), ("a\u0336", "a\u0337"),
    # Only soft hyphen and BOM are ignored in the invariant sort key.
    ("ab", "a\u200bb"), ("ab", "a\u200db"), ("ab", "a\u007fb"),
}
OPERATOR_EQUAL_PAIRS = {("ae", "æ")}  # explicit expansion in #842's sort key

# Mac ordering observations stay in SCALARS. Invariant ordering treats hyphens
# and apostrophes as tie-breaks after the base letters, and U+0312 follows U+0305.
OPERATOR_SCALAR_DIFFERENCES = {
    '="e\u0312"<"e\u0305"': False,
    '="a-a"<"aa"': False,
    '="a\'a"<"aa"': False,
}

# SEARCH(left, right) where the narrow comparison is false but left occurs in right.
SEARCH_FOUND = {("ab", "ab "): 1}

# Wildcard patterns (left) against one cell (right): MATCH, COUNTIF and SEARCH all observed.
# (pattern, text, MATCH(pattern, text, 0), COUNTIF(text, pattern), SEARCH(pattern, text))
WILDCARDS = [
    ("?", "😀", NA, 0, None),  # `?` is one UTF-16 unit, an emoji is two
    ("??", "😀", 1, 1, 1),
    ("a*", "abc", 1, 1, 1),
    ("a?c", "abc", 1, 1, 1),
    ("a~*", "a*", 1, 1, 1),  # `~` escapes * ? ~
    ("a~*", "ab", NA, 0, VALUE),
    ("a~?", "a?", 1, 1, 1),
    ("a~?", "ab", NA, 0, VALUE),
    ("~*", "＊", 1, 1, 1),
    ("~?", "？", 1, 1, 1),
    ("a＊?", "a*x", 1, 1, 1),
    ("a＊?", "abx", NA, 0, VALUE),
    ("*＊", "xy", NA, 0, VALUE),
    ("*＊", "a*", 1, 1, 1),
    ("～*", "~xy", 1, 1, 1),
    # COUNTIF left out: the sources do not settle whether its criteria (no `*` or `?`)
    # treat `~~` as an escape.
    ("a~~", "a~", 1, None, 1),
]

# (formula, Excel result), including ordering and character counts verified on 16.115.3.
SCALARS = [
    ("Ordering compares punctuation before digits and letters, then accents", [
        ('="e\u0301"<"e\u0300"', True),
        ('="é"<"è"', True),
        ('="aá"<"áa"', True),
        ('="e\u0312"<"e\u0305"', True),
        ('="a~*"<"abc"', True),
        ('="a?"<"a²"', True),
        ('="a?"<"a2"', True),
        ('="a-a"<"aa"', True),
        ('="a\'a"<"aa"', True),
    ]),
    ("LEN counts supplementary characters once and LENB counts both UTF-16 units", [
        ('=LEN("😀")', 1),
        ('=LEN("x😀")', 2),
        ('=LEN("𝟏")', 1),
        ('=LEN("𝐀")', 1),
        ('=LEN("e\u0301")', 2),
        ('=LEN("❤️")', 2),
        ('=LENB("😀")', 2),
    ]),
    ("UPPER/LOWER are simple one-to-one mappings with Excel's exceptions", [
        ('=UPPER("ſ")', "ſ"),
        ('=UPPER("µ")', "µ"),
        ('=UPPER("ⅰ")', "ⅰ"),
        ('=LOWER("İ")', "i"),
        ('=UPPER("１")', "１"),
        ('=LOWER("１")', "１"),
        ('=UPPER("𝟏")', "𝟏"),
        ('=LOWER("𝟏")', "𝟏"),
        ('=UPPER("a１𝟏B")', "A１𝟏B"),
        ('=LOWER("a１𝟏B")', "a１𝟏b"),
    ]),
    ("SEARCH uses the narrow comparison; an empty find_text in empty text is an error", [
        ('=SEARCH("É","café")', 4),
        ('=SEARCH("m2","Resi space (m²)")', 13),
        ('=SEARCH("","")', VALUE),
        ('=SEARCH("x","😀x")', 2),
        ('=SEARCH("x","😀x",3)', VALUE),
        ('=SEARCH("?x","😀x")', VALUE),
        ('=SEARCH("??x","😀x")', 1),
        ('=SEARCH("*?x","😀x")', 1),
        ('=SEARCHB("x","😀x")', 3),
    ]),
]

# Distinct entries appended to the lookup column, and lookups over the whole column.
SPECIALS = ["😀", "Resi space (m²)", "café", "ﬁx", "straße", "ΑΣ"]
LOOKUPS = [
    # (formula with {H} for the column, special the result points at / literal result)
    ('=MATCH("Resi space (m2)",{H},0)', "Resi space (m²)"),
    ('=VLOOKUP("Resi space (m2)",{H},1,FALSE)', ("text", "Resi space (m²)")),
    ('=MATCH("RESI SPACE (M2)",{H},0)', "Resi space (m²)"),
    ('=MATCH("CAFÉ",{H},0)', "café"),
    ('=MATCH("cafe",{H},0)', NA),  # accents stay significant
    ('=MATCH("fix",{H},0)', NA),  # the ligature does not expand for MATCH
    ('=COUNTIF({H},"fix")', ("text", 1)),  # ... but does for COUNTIF
    ('=COUNTIF({H},"resi space (m2)")', ("text", 1)),
    ('=MATCH("strasse",{H},0)', NA),
    ('=COUNTIF({H},"STRASSE")', ("text", 1)),
    ('=MATCH("ας",{H},0)', "ΑΣ"),
    ('=MATCH("ασ",{H},0)', "ΑΣ"),
    ('=MATCH("??",{H},0)', "😀"),
    ('=MATCH("?",{H},0)', NA),
]


def pair_rows():
    for label, pairs in REGIONS:
        for a, b, wide, narrow in pairs:
            yield label, a, b, wide, narrow


def build(rows=None):
    """`rows` is the number of comparison pairs on `Pairs` (the pair table repeated and cut to
    length) and the number of filler entries in the `Haystack` lookup column. Default: one copy
    of the table."""
    table = list(pair_rows())
    rows = rows or len(table)

    # Pairs: one comparison per row against a one-cell range.
    ps = Sheet("Pairs")
    for c, h in enumerate(["left", "right", "=", "EXACT", "MATCH(l,r)", "MATCH(r,l)", "VLOOKUP",
                           "COUNTIF(r,l)", "SEARCH(l,r)", "region -> Mac rule",
                           "Mac = reference", "operator comparison policy"], 1):
        ps.value(1, c, h)
    r, last = 2, None
    for i in range(rows):
        label, a, b, wide, narrow = table[i % len(table)]
        if label != last:
            ps.value(r, 1, f"Region: {label}")
            r, last = r + 1, label
        ps.value(r, 1, a)
        ps.value(r, 2, b)
        operator_equal = False if (a, b) in OPERATOR_DISTINCT_PAIRS else (
            True if (a, b) in OPERATOR_EQUAL_PAIRS else wide
        )
        ps.formula(r, 3, f"=A{r}=B{r}", operator_equal)
        ps.formula(r, 4, f"=EXACT(A{r},B{r})", a == b)
        ps.formula(r, 5, f"=MATCH(A{r},B{r}:B{r},0)", 1 if narrow else NA)
        if not any(w in b for w in "*?~"):  # `right` as a MATCH pattern only when it is no wildcard
            ps.formula(r, 6, f"=MATCH(B{r},A{r}:A{r},0)", 1 if narrow else NA)
        ps.formula(r, 7, f"=VLOOKUP(A{r},B{r}:B{r},1,FALSE)", b if narrow else NA)
        ps.formula(r, 8, f"=COUNTIF(B{r}:B{r},A{r})", 1 if wide else 0)
        ps.formula(r, 9, f"=SEARCH(A{r},B{r})", 1 if narrow else SEARCH_FOUND.get((a, b), VALUE))
        ps.value(r, 10, label)
        ps.value(r, 11, wide)
        if operator_equal != wide:
            ps.value(r, 12, "Invariant operator order differs from Mac criteria; see generator")
        r += 1

    # Wildcards and scalar formulas.
    ex = Sheet("Patterns")
    for c, h in enumerate(["pattern", "text", "MATCH", "COUNTIF", "SEARCH"], 1):
        ex.value(1, c, h)
    ex.value(2, 1, "Region: Wildcards: `?` is one UTF-16 code unit, `~` escapes * ? ~")
    r = 3
    for pat, text, match, count, search in WILDCARDS:
        ex.value(r, 1, pat)
        ex.value(r, 2, text)
        ex.formula(r, 3, f"=MATCH(A{r},B{r}:B{r},0)", match)
        if count is not None:
            ex.formula(r, 4, f"=COUNTIF(B{r}:B{r},A{r})", count)
        if search is not None:
            ex.formula(r, 5, f"=SEARCH(A{r},B{r})", search)
        r += 1
    for label, formulas in SCALARS:
        ex.value(r, 1, f"Region: {label}")
        r += 1
        for text, want in formulas:
            ex.value(r, 1, text)
            ex.formula(r, 2, text, OPERATOR_SCALAR_DIFFERENCES.get(text, want))
            if text in OPERATOR_SCALAR_DIFFERENCES:
                ex.value(r, 3, want)
                ex.value(r, 4, "Mac reference; operator cache follows invariant order")
            r += 1

    # Haystack: `rows` distinct filler texts (non-ASCII, so lookups fold) then the specials.
    # Every entry finds itself with MATCH and counts once with COUNTIF over the whole column.
    hs = Sheet("Haystack")
    entries = [f"Fläche {i:06d} m²" for i in range(1, rows + 1)] + SPECIALS
    end = len(entries) + 1
    col = f"$A$2:$A${end}"
    hs.value(1, 1, "entry")
    hs.value(1, 2, "MATCH(entry)")
    hs.value(1, 3, "COUNTIF(entry)")
    for i, text in enumerate(entries, 2):
        hs.value(i, 1, text)
    hs.shared(2, 2, end, 2, f"=MATCH(A2,{col},0)", lambda rr, cc: rr - 1)
    hs.shared(2, 3, end, 3, f"=COUNTIF({col},A2)", lambda rr, cc: 1)

    lk = Sheet("Lookups")
    lk.value(1, 1, "Region: Lookups over a long column: exact MATCH/VLOOKUP narrow, COUNTIF wide")
    for i, (f, want) in enumerate(LOOKUPS, 2):
        formula = f.format(H=f"Haystack!{col}")
        if isinstance(want, tuple):
            want = want[1]
        elif not isinstance(want, Err):
            want = entries.index(want) + 1
        lk.value(i, 1, formula)
        lk.formula(i, 2, formula, want)
    return [ps, ex, hs, lk]
