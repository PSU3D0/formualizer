"""Fixture: how shared formulas, their followers and nearby formulas are loaded.

A small property model (units x months) laid out the way spreadsheet tools write
it: most formula cells are shared-formula followers (`<f t="shared" si=".."/>`,
no text), styled blanks fill the gaps, and a few cells break the pattern.

Every cached value is computed here from the formula text alone: followers get
their text by shifting the master's references in this file (`shift`), and a
small evaluator (`Book`) computes each formula from that text. Nothing comes
from the engine.

Region -> mechanism (rows below are 1-based; N = `rows` units, units on rows 2..N+1)

  Timeline D2:BQ2      horizontal shared row reading another sheet's fixed cell
                       (`Inputs!$B$2`): certified anchor, followers reused from
                       the template, horizontal projection (run >= 11 members)
  Timeline D3:BQ3      horizontal shared row whose fixed `$H$1` coincides with one
                       of its moving references: projection subtracts that edge
  Timeline D4:BQ4      ordinary (unshared) copies, `Inputs!B5` written relative but
                       left unshifted: reuse of the left neighbour's template
  Rent Roll E          vertical shared column, quoted cell-shaped sheet name
                       `'FY1'!$B$2`: translator keeps qualifiers as written
  Rent Roll F2:AC{N+1} one 2-D shared block (rows x 24 months), mixed `F$1/$C2/$B2`
                       and unquoted `Timeline!C$2`; one cell inside the block is an
                       ordinary formula, one a constant (overrides)
  Rent Roll AD:AF      styled blank cells after followers, then a cell with no `r`
                       (implicit column after the byte-level follower reader)
  Rent Roll AG         shared column reading the implicit cell
  Rent Roll AH         shared OFFSET family with a defined name (dynamic members)
  Rent Roll AI         fallback: certified template whose range turns inside out
                       below row 6 (`B2:B$6`), so `can_relocate` fails
  Rent Roll AJ         fallback: uncertified template (whole-column `$C:$C`)
  Rent Roll AK         fallback: uncertified template (array constant `{1,2,3}`)
  Rent Roll AL         fallback: uncertified template, range qualified at both
                       ends (`'Rent Roll'!$B$2:'Rent Roll'!B2`)
  Rent Roll AM         fallback: master is not the top-left cell of `ref`
                       (followers above it are written before it)
  Rent Roll AN         fallback: single-cell `ref`, every follower outside it
  Rent Roll AO         `ref` covers two cells, later followers fall outside it
  Rent Roll AP         the same `si` defined again halfway down the column
  Rent Roll AQ         ordinary copies with a mix of moving and fixed references;
                       every 5th row changes a constant or a `$` and needs a parse
  Cash Flow B:BO       66 vertical shared groups (one per month) open at once:
                       more than the 64 cached anchors, so some are evicted and
                       their followers are expanded instead; the sheet is large
                       enough (>= 512 KiB) for the background XML reader
  Summary B3, B4       single-cell CSE formulas next to family formulas
  Summary B5, B6       OFFSET driven by the saved CSE selector in B4
  Summary D2:D6, E2:G2 multi-cell CSE array formulas
  Summary H2:H6        shared formulas reading the CSE array output

`rows` scales the unit count; all row-oriented regions grow with it (the fallback
columns AI..AP stop at 24 units). See `build`.
"""
import re
import sys

from xlsxmini import Sheet, addr, col_letters

DESCRIPTION = "shared-formula loading: certified templates, fallbacks, overrides, CSE"
NAMES = [("Vacancy", "Inputs!$B$3"), ("Window", "Inputs!$B$4")]
MONTHS = 24  # Rent Roll block
CF_MONTHS = 66  # Cash Flow groups (> 64 cached anchors)
TL_MONTHS = 67  # Timeline columns C.. (covers Cash Flow + 1)
FALLBACK_ROWS = 24

# --- references -------------------------------------------------------------

_Q = r"(?:'(?:[^']|'')+'|[A-Za-z_][A-Za-z0-9_.]*)"
TOKEN = re.compile(
    r'(?P<str>"(?:[^"]|"")*")'
    rf"|(?<![A-Za-z0-9_.$])(?P<ref>(?:(?P<s1>{_Q})!)?(?P<a>\$?[A-Z]{{1,3}}\$?[0-9]+)"
    rf"(?::(?:(?P<s2>{_Q})!)?(?P<b>\$?[A-Z]{{1,3}}\$?[0-9]+))?)(?![A-Za-z0-9_(!])"
    rf"|(?<![A-Za-z0-9_.$])(?P<cols>(?:(?P<s3>{_Q})!)?(?P<c1>\$?[A-Z]{{1,3}}):(?P<c2>\$?[A-Z]{{1,3}}))(?![A-Za-z0-9_(])"
    r"|(?P<name>[A-Za-z_][A-Za-z0-9_.]*)"
    r"|(?P<num>[0-9]+(?:\.[0-9]+)?)"
    r"|(?P<op><>|<=|>=|[-+*/^=<>(),{}])"
    r"|(?P<ws>\s+)"
)
POINT = re.compile(r"(\$?)([A-Z]{1,3})(\$?)([0-9]+)")


def col_number(letters):
    n = 0
    for ch in letters:
        n = n * 26 + ord(ch) - 64
    return n


def tokens(text):
    pos = 0
    while pos < len(text):
        m = TOKEN.match(text, pos)
        if not m:
            raise ValueError(f"cannot tokenize {text!r} at {pos}")
        yield m
        pos = m.end()


def point(spelling):
    """'$B7' -> (row, col, row_abs, col_abs)."""
    ca, col, ra, row = POINT.fullmatch(spelling).groups()
    return int(row), col_number(col), bool(ra), bool(ca)


def spell(row, col, ra, ca):
    assert 1 <= row <= 1_048_576 and 1 <= col <= 16_384, "shift left the grid"
    return f"{'$' * ca}{col_letters(col)}{'$' * ra}{row}"


def shift(text, dr, dc):
    """Excel's shared-formula rule: relative axes move, `$` axes and every
    sheet qualifier stay exactly as written."""
    out = []
    for m in tokens(text):
        if m["ref"]:
            ends = []
            for key, sheet in (("a", "s1"), ("b", "s2")):
                if m[key]:
                    r, c, ra, ca = point(m[key])
                    q = f"{m[sheet]}!" if m[sheet] else ""
                    ends.append(q + spell(r if ra else r + dr, c if ca else c + dc, ra, ca))
            out.append(":".join(ends))
        elif m["cols"]:
            q = f"{m['s3']}!" if m["s3"] else ""
            cs = []
            for key in ("c1", "c2"):
                abs_, letters = m[key].startswith("$"), m[key].lstrip("$")
                cs.append(("$" if abs_ else "") + col_letters(col_number(letters) + (0 if abs_ else dc)))
            out.append(q + ":".join(cs))
        else:
            out.append(m.group())
    return "".join(out)


# --- a small evaluator for the formulas used here ---------------------------


class Val:
    def _op(self, other, f, flip=False):
        a, b = (other, self) if flip else (self, other)
        ga, gb = grid(a), grid(b)
        if ga is None and gb is None:
            return f(num(a), num(b))
        ga = ga or [[a]]
        gb = gb or [[b]]
        h, w = max(len(ga), len(gb)), max(len(ga[0]), len(gb[0]))
        pick = lambda g, i, j: g[0 if len(g) == 1 else i][0 if len(g[0]) == 1 else j]
        return Arr([[f(num(pick(ga, i, j)), num(pick(gb, i, j))) for j in range(w)] for i in range(h)])

    __add__ = lambda s, o: s._op(o, lambda a, b: a + b)
    __radd__ = lambda s, o: s._op(o, lambda a, b: a + b, True)
    __sub__ = lambda s, o: s._op(o, lambda a, b: a - b)
    __rsub__ = lambda s, o: s._op(o, lambda a, b: a - b, True)
    __mul__ = lambda s, o: s._op(o, lambda a, b: a * b)
    __rmul__ = lambda s, o: s._op(o, lambda a, b: a * b, True)
    __truediv__ = lambda s, o: s._op(o, lambda a, b: a / b)
    __rtruediv__ = lambda s, o: s._op(o, lambda a, b: a / b, True)
    __lt__ = lambda s, o: s._op(o, lambda a, b: a < b)
    __le__ = lambda s, o: s._op(o, lambda a, b: a <= b)
    __gt__ = lambda s, o: s._op(o, lambda a, b: a > b)
    __ge__ = lambda s, o: s._op(o, lambda a, b: a >= b)
    __eq__ = lambda s, o: s._op(o, lambda a, b: a == b)
    __ne__ = lambda s, o: s._op(o, lambda a, b: a != b)
    __neg__ = lambda s: s._op(0, lambda a, b: a - b, True)
    __hash__ = None


class Arr(Val):
    def __init__(self, rows):
        self.rows = rows


class Ref(Val):
    def __init__(self, book, sheet, r1, c1, r2, c2):
        self.book, self.sheet = book, sheet
        self.r1, self.r2 = min(r1, r2), max(r1, r2)  # Excel orders the corners
        self.c1, self.c2 = min(c1, c2), max(c1, c2)

    def key(self):
        return (self.sheet, self.r1, self.c1, self.r2, self.c2)

    def rows(self):
        return [[self.book.value(self.sheet, r, c) for c in range(self.c1, self.c2 + 1)]
                for r in range(self.r1, self.r2 + 1)]

    def scalar(self):
        assert (self.r1, self.c1) == (self.r2, self.c2), "range in scalar context"
        return self.book.value(self.sheet, self.r1, self.c1)


def grid(x):
    if isinstance(x, Ref):
        return x.rows() if x.key()[1:3] != x.key()[3:5] else None
    return x.rows if isinstance(x, Arr) else None


def num(x):
    if isinstance(x, Ref):
        x = x.scalar()
    if x is None:
        return 0
    assert isinstance(x, (int, float)), f"not a number: {x!r}"
    return x


def flat(args):
    for a in args:
        g = grid(a)
        if g is None:
            v = a.scalar() if isinstance(a, Ref) else a
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                yield v
        else:
            for row in g:
                yield from (v for v in row if isinstance(v, (int, float)) and not isinstance(v, bool))


def scalar(x):
    return x.scalar() if isinstance(x, Ref) else x


class Book:
    def __init__(self, names=()):
        self.cells = {}  # (sheet, r, c) -> ("v", value) | ("f", text) | ("a", text, r2, c2) | ("child", r, c)
        self.names = dict(names)
        self.memo = {}
        self.code = {}
        self.counts = {}
        self.last = {}

    def put(self, sheet, r, c, cell):
        self.cells[(sheet, r, c)] = cell

    def last_row(self, sheet):
        if sheet not in self.last:
            self.last[sheet] = max(r for (s, r, _) in self.cells if s == sheet)
        return self.last[sheet]

    def value(self, sheet, r, c):
        key = (sheet, r, c)
        if key not in self.memo:
            cell = self.cells.get(key)
            if cell is None:
                self.memo[key] = None
            elif cell[0] == "v":
                self.memo[key] = cell[1]
            elif cell[0] == "f":
                self.memo[key] = scalar(self.eval(sheet, r, c, cell[1]))
            elif cell[0] == "child":
                self.value(sheet, cell[1], cell[2])  # the anchor fills its children
            else:
                out = self.eval(sheet, r, c, cell[1])
                g = grid(out) or [[scalar(out)]]
                for i in range(cell[2] - r + 1):
                    for j in range(cell[3] - c + 1):
                        self.memo[(sheet, r + i, c + j)] = g[i][j]
        return self.memo[key]

    def eval(self, sheet, r, c, text):
        src = self.python(text.lstrip("="), r, c)
        code = self.code.get(src) or self.code.setdefault(src, compile(src, text, "eval"))
        return eval(code, self.functions(), {"_s": sheet, "_r": r, "_c": c})

    def python(self, text, r, c):
        """Formula text -> Python source; relative coordinates are written as
        offsets from the cell so copies of one formula share compiled code."""
        def coord(n, here, var, absolute):
            return str(n) if absolute else f"{var}+{n - here}"

        def sheet(q):
            return "_s" if not q else repr(q[1:-1].replace("''", "'") if q.startswith("'") else q)

        out = []
        for m in tokens(text):
            if m["str"]:
                out.append(repr(m["str"][1:-1].replace('""', '"')))
            elif m["ref"]:
                r1, c1, ra1, ca1 = point(m["a"])
                r2, c2, ra2, ca2 = point(m["b"]) if m["b"] else (r1, c1, ra1, ca1)
                out.append(f"R({sheet(m['s1'])},{coord(r1, r, '_r', ra1)},{coord(c1, c, '_c', ca1)},"
                           f"{coord(r2, r, '_r', ra2)},{coord(c2, c, '_c', ca2)})")
            elif m["cols"]:
                c1, c2 = (col_number(m[k].lstrip("$")) for k in ("c1", "c2"))
                out.append(f"COLS({sheet(m['s3'])},{c1},{c2})")
            elif m["name"]:
                n = m["name"]
                out.append(n if n.isupper() else f"NAME({n!r})")
            elif m["op"]:
                out.append({"=": "==", "<>": "!=", "^": "**", "{": "ARR((", "}": "))"}.get(m["op"], m["op"]))
            else:
                out.append(m.group())
        return "".join(out)

    def functions(self):
        book = self

        def countif(ref, crit):
            key = ref.key()
            if key not in book.counts:
                book.counts[key] = {}
                for v in flat([ref]):
                    book.counts[key][v] = book.counts[key].get(v, 0) + 1
            return book.counts[key].get(num(crit), 0)

        def index(a, i, j=None):
            g = grid(a) or [[scalar(a)]]
            i = int(num(i))
            if j is None:
                return g[0][i - 1] if len(g) == 1 else g[i - 1][0]
            return g[i - 1][int(num(j)) - 1]

        def offset(ref, dr, dc, h=None, w=None):
            dr, dc = int(num(dr)), int(num(dc))
            h = int(num(h)) if h is not None else ref.r2 - ref.r1 + 1
            w = int(num(w)) if w is not None else ref.c2 - ref.c1 + 1
            r, c = ref.r1 + dr, ref.c1 + dc
            return Ref(book, ref.sheet, r, c, r + h - 1, c + w - 1)

        def match(x, ref, kind):
            assert num(kind) == 0
            values = [v for row in ref.rows() for v in row]
            return values.index(num(x)) + 1

        def name(n):
            sheet, cell = book.names[n].split("!")
            r, c, _, _ = point(cell)
            return Ref(book, sheet, r, c, r, c)

        return {
            "R": lambda s, r1, c1, r2, c2: Ref(book, s, r1, c1, r2, c2),
            "COLS": lambda s, c1, c2: Ref(book, s, 1, c1, book.last_row(s), c2),
            "NAME": name,
            "ARR": lambda t: Arr([list(t)]),
            "SUM": lambda *a: sum(flat(a)),
            "MAX": lambda *a: max(flat(a)),
            "IF": lambda cond, a, b=False: scalar(a) if num(cond) else scalar(b),
            "MOD": lambda a, b: num(a) - num(b) * (num(a) // num(b)),
            "INDEX": index,
            "OFFSET": offset,
            "MATCH": match,
            "COUNTIF": countif,
        }

    def reset(self):
        self.memo.clear()
        self.counts.clear()


# --- workbook layout --------------------------------------------------------


class Layout:
    """Pairs each written cell with the text the evaluator computes it from."""

    def __init__(self, names):
        self.book = Book(names)
        self.sheets = {}
        self.si = {}

    def sheet(self, name):
        sh = self.sheets[name] = Sheet(name)
        return sh

    def value(self, sheet, r, c, v, **xml):
        self.book.put(sheet, r, c, ("v", v))
        self.sheets[sheet].cells[(r, c)] = {"v": v, **xml}

    def blank(self, sheet, r, c):
        """A formatted empty cell (`<c r=".." s="0"/>`)."""
        self.sheets[sheet].cells[(r, c)] = {"v": None, "s": 0}

    def formula(self, sheet, r, c, text, array=None):
        if array:
            (r2, c2) = array
            self.book.put(sheet, r, c, ("a", text, r2, c2))
            for i in range(r, r2 + 1):
                for j in range(c, c2 + 1):
                    if (i, j) != (r, c):
                        self.book.put(sheet, i, j, ("child", r, c))
                        self.sheets[sheet].cells[(i, j)] = {"cell_of_array": True}
            self.sheets[sheet].cells[(r, c)] = {"f": text.lstrip("="), "array": f"{addr(r, c)}:{addr(r2, c2)}"}
        else:
            self.book.put(sheet, r, c, ("f", text))
            self.sheets[sheet].cells[(r, c)] = {"f": text.lstrip("=")}

    def shared(self, sheet, r0, c0, r1, c1, text, master=None, cells=None, skip=()):
        """One shared group over `ref` = (r0, c0):(r1, c1). `master` (default the
        top-left) carries `text`; every cell in `cells` (default: all of `ref`)
        is a follower whose formula is `text` shifted from the master."""
        mr, mc = master or (r0, c0)
        si = self.si.setdefault(sheet, 0)
        self.si[sheet] += 1
        cells = cells or [(r, c) for r in range(r0, r1 + 1) for c in range(c0, c1 + 1)]
        for r, c in cells:
            if (r, c) in skip:
                continue
            own = text if (r, c) == (mr, mc) else shift(text, r - mr, c - mc)
            self.book.put(sheet, r, c, ("f", own))
            cell = {"si": si, "s": 0}
            if (r, c) == (mr, mc):
                cell.update(f=text.lstrip("="), ref=f"{addr(r0, c0)}:{addr(r1, c1)}" if (r0, c0) != (r1, c1) else addr(r0, c0))
            self.sheets[sheet].cells[(r, c)] = cell
        return si

    def finish(self):
        """Fill every cached value from the evaluator."""
        for name, sh in self.sheets.items():
            for (r, c), cell in sh.cells.items():
                if "f" in cell or "si" in cell or cell.pop("cell_of_array", False):
                    cell["v"] = self.book.value(name, r, c)
        return list(self.sheets.values())


def build(rows=150):
    """`rows` = number of units. Formula cells grow by roughly 100 per unit
    (24 Rent Roll months + 66 Cash Flow months + ~10 per-unit columns)."""
    assert rows >= 8
    sys.setrecursionlimit(max(10_000, sys.getrecursionlimit()))
    L = Layout(NAMES)
    last = rows + 1
    fb_last = min(rows, FALLBACK_ROWS) + 1

    # Summary is the first sheet, like a model's front page; filled at the end.
    L.sheet("Summary")

    inp = "Inputs"
    L.sheet(inp)
    for r, (label, v) in enumerate(
        [("Escalation step", 2), ("Vacancy", 0.25), ("Window (months)", 6), ("Fee", 10)], start=2
    ):
        L.value(inp, r, 1, label)
        L.value(inp, r, 2, v)

    fy = "FY1"  # a sheet name that is also a cell address: always quoted
    L.sheet(fy)
    L.value(fy, 1, 1, "Year-one bonus")
    L.value(fy, 2, 2, 7)

    tl = "Timeline"
    L.sheet(tl)
    t_last = 2 + TL_MONTHS
    L.value(tl, 1, 1, "Month")
    for m in range(TL_MONTHS):
        L.value(tl, 1, 3 + m, m + 1)
    L.value(tl, 2, 1, "Escalation")
    L.value(tl, 2, 3, 0)
    L.shared(tl, 2, 4, 2, t_last, "=C2+Inputs!$B$2")
    L.value(tl, 3, 1, "Offset check")
    L.shared(tl, 3, 4, 3, t_last, "=C1+D1-$H$1")
    L.value(tl, 4, 1, "Fee by month")
    L.value(tl, 4, 3, 0)
    for c in range(4, t_last + 1):  # ordinary copies: C1 moves, Inputs!B5 does not
        L.formula(tl, 4, c, f"={col_letters(c - 1)}1+Inputs!B5")

    rr = "Rent Roll"
    L.sheet(rr)
    F, AC = 6, 5 + MONTHS
    AD, AE, AF, AG, AH, AI, AJ, AK, AL, AM, AN, AO, AP, AQ = range(AC + 1, AC + 15)
    for c, h in [(1, "Unit"), (2, "Rent"), (3, "Start"), (4, "Area"), (5, "Annual")]:
        L.value(rr, 1, c, h)
    for m in range(MONTHS):
        L.value(rr, 1, F + m, m + 1)
    for c, h in [(AG, "Extra"), (AH, "First window"), (AI, "To row 6"), (AJ, "Same start"),
                 (AK, "Weighted"), (AL, "Running rent"), (AM, "Rent+area"), (AN, "Area x2"),
                 (AO, "Area x3"), (AP, "Rent step"), (AQ, "Mixed")]:
        L.value(rr, 1, c, h)
    for r in range(2, last + 1):
        u = r - 1
        L.value(rr, r, 1, f"U{u:05d}")
        L.value(rr, r, 2, 500 + (u * 37) % 400)
        L.value(rr, r, 3, 1 + (u * 5) % 12)
        L.value(rr, r, 4, 40 + (u * 13) % 90)
    L.shared(rr, 2, 5, last, 5, "=$B2*12+'FY1'!$B$2")
    overrides = {(4, F + 2): "f", (5, F + 4): "v"}
    L.shared(rr, 2, F, last, AC, "=IF(F$1>=$C2,$B2+Timeline!C$2,0)", skip=overrides)
    L.formula(rr, 4, F + 2, "=$B4*2")
    L.value(rr, 5, F + 4, 0, s=0)
    for r in range(2, last + 1):
        L.blank(rr, r, AD)
        L.blank(rr, r, AE)
        L.value(rr, r, AF, 3 * r, s=0, implicit=True)
    L.shared(rr, 2, AG, last, AG, f"={col_letters(AF)}2+$E2")
    L.shared(rr, 2, AH, last, AH, "=SUM(OFFSET($F2,0,0,1,Window))")
    # Fallback groups: a few dozen rows are enough.
    L.shared(rr, 2, AI, fb_last, AI, "=SUM(B2:B$6)")
    L.shared(rr, 2, AJ, fb_last, AJ, "=COUNTIF($C:$C,$C2)")
    L.shared(rr, 2, AK, fb_last, AK, "=$D2*INDEX({1,2,3},MOD($C2,3)+1)")
    L.shared(rr, 2, AL, fb_last, AL, "=SUM('Rent Roll'!$B$2:'Rent Roll'!B2)")
    L.shared(rr, 2, AM, fb_last, AM, "=$B4+$D4", master=(4, AM))
    col = [(r, AN) for r in range(2, fb_last + 1)]
    L.shared(rr, 2, AN, 2, AN, "=$D2*2", cells=col)
    col = [(r, AO) for r in range(2, fb_last + 1)]
    L.shared(rr, 2, AO, 3, AO, "=$D2*3", cells=col)
    mid = 2 + (fb_last - 1) // 2
    si = L.shared(rr, 2, AP, mid - 1, AP, "=$B2+1")
    L.si[rr] = si  # the next group reuses the same si
    L.shared(rr, mid, AP, fb_last, AP, f"=$B{mid}+2")
    for r in range(2, last + 1):
        text = f"=$B{r}*Inputs!B2+D{r}"
        if r % 5 == 0:
            text = [f"=$B{r}*Inputs!B2+D{r}+1", f"=$B{r}*Inputs!B2+$D{r}"][r // 5 % 2]
        L.formula(rr, r, AQ, text)

    cf = "Cash Flow"
    L.sheet(cf)
    L.value(cf, 1, 1, "Unit")
    for r in range(2, last + 1):
        L.value(cf, r, 1, f"U{r - 1:05d}")
    for m in range(CF_MONTHS):  # one shared group per month column, filled down
        c = 2 + m
        L.value(cf, 1, c, m + 1)
        L.shared(cf, 2, c, last, c, f"='Rent Roll'!$B2+Timeline!{col_letters(3 + m)}$2")

    sm = "Summary"
    rent = f"'Rent Roll'!$B$2:$B${last}"
    annual = f"'Rent Roll'!$E$2:$E${last}"
    for r, label in enumerate(["Annual rent", "Rent x area", "Top unit row", "Top unit",
                               "Top annual x2"], start=2):
        L.value(sm, r, 1, label)
    L.formula(sm, 2, 2, f"=SUM('Rent Roll'!E2:E{last})")
    L.formula(sm, 3, 2, f"=SUM({rent}*'Rent Roll'!$D$2:$D${last})", array=(3, 2))
    L.formula(sm, 4, 2, f"=MATCH(MAX({annual}),{annual},0)", array=(4, 2))
    L.formula(sm, 5, 2, "=OFFSET('Rent Roll'!$A$1,B4,0)")
    L.formula(sm, 6, 2, "=OFFSET('Rent Roll'!$E$1,B4,0)*2")
    L.formula(sm, 2, 4, "='Rent Roll'!E2:E6*Vacancy", array=(6, 4))
    L.formula(sm, 2, 5, "=Timeline!D2:F2+1", array=(2, 7))
    L.shared(sm, 2, 8, 6, 8, "=D2*2")

    sheets = L.finish()
    book = L.book

    def expect(*cells):
        return [{"sheet": s, "cell": a, "value": book.value(s, *a_to_rc(a))} for s, a in cells]

    def edit(sheet, cell, value):
        r, c = a_to_rc(cell)
        book.put(sheet, r, c, ("v", value))
        book.reset()
        return [{"sheet": sheet, "cell": cell, "value": value}]

    lc = col_letters
    steps = []
    steps.append({"set": edit(inp, "B2", 3), "expect": expect(
        (tl, f"{lc(t_last)}2"), (rr, f"{lc(AC)}{last}"), (rr, f"{lc(F + 5)}3"),
        (cf, f"B{last}"), (cf, f"{lc(1 + CF_MONTHS)}{last}"), (cf, f"{lc(60)}2"),
        (rr, f"{lc(AQ)}{last}"), (sm, "E2"), (sm, "G2"))})
    steps.append({"set": edit(tl, "H1", 100), "expect": expect(
        (tl, "D3"), (tl, "H3"), (tl, "I3"), (tl, "J3"), (tl, f"{lc(t_last)}3"))})
    steps.append({"set": edit(fy, "B2", 0), "expect": expect(
        (rr, "E2"), (rr, f"E{last}"), (rr, f"{lc(AG)}{last}"), (sm, "B2"), (sm, "D6"), (sm, "H6"))})
    top = 2 + rows // 2
    steps.append({"set": edit(rr, f"B{top}", 5000), "expect": expect(
        (sm, "B3"), (sm, "B4"), (sm, "B5"), (sm, "B6"), (cf, f"{lc(30)}{top}"),
        (rr, f"{lc(AL)}{fb_last}"), (rr, f"{lc(AI)}{fb_last}"))})
    steps.append({"set": edit(inp, "B4", 3), "expect": expect(
        (rr, f"{lc(AH)}2"), (rr, f"{lc(AH)}{last}"))})
    return sheets, steps


def a_to_rc(a):
    r, c, _, _ = point(a)
    return r, c
