"""Fixture: many formulas reading the same wide, formula-produced range.

Two kinds of reader: columns copied down as one shared formula (one slice each) and, in
the last two columns, a formula whose operator chain differs per row (like line items that
were each typed differently), so every row is its own slice and 64+ slices read an
identical wide range. That second kind is what the planner factors behind one auxiliary node.
"""
import random

from xlsxmini import Sheet, col_letters

DESCRIPTION = "shared wide ranges (authority planner groups readers behind one auxiliary node)"


def build(rows=96, months=24):
    """Many copies of one formula that read the same wide, formula-produced range.

    `Timeline` rows are shared by every unit: row 2 is produced by two formula
    families (several producer pieces), row 3 holds constants (no producer), row 4
    is one family (a single producer piece), row 5 has a different formula in every column
    (as many producer pieces as columns).
    """
    c0, c1 = 3, 2 + months  # month columns C..
    last = col_letters(c1)
    tl = Sheet("Timeline")
    tl.value(1, 1, "Month")
    for m in range(months):
        tl.value(1, c0 + m, m + 1)
    # row 2: index, 1.25x per month for the first 10 months, then 1.5x
    idx = [1.0]
    tl.value(2, 1, "Index")
    tl.value(2, c0, 1)
    split = c0 + 10
    for m in range(1, months):
        idx.append(idx[-1] * (1.25 if c0 + m < split else 1.5))
    tl.shared(2, c0 + 1, 2, split - 1, f"={col_letters(c0)}2*1.25", lambda r, c: idx[c - c0])
    if split <= c1:
        tl.shared(2, split, 2, c1, f"={col_letters(split - 1)}2*1.5", lambda r, c: idx[c - c0])
    # row 3: occupancy constants
    occ = [1 if m % 5 else 0 for m in range(months)]
    tl.value(3, 1, "Occupancy")
    for m in range(months):
        tl.value(3, c0 + m, occ[m])
    # row 4: step counter, one family
    tl.value(4, 1, "Step")
    tl.value(4, c0, 0)
    tl.shared(4, c0 + 1, 4, c1, f"={col_letters(c0)}4+1", lambda r, c: c - c0)
    # row 5: escalation with a distinct formula per column (every cell is its own piece)
    esc = [1.0]
    tl.value(5, 1, "Escalation")
    tl.value(5, c0, 1)
    for m in range(1, months):
        esc.append(esc[-1] * 1.25 + m)
        col = c0 + m
        tl.formula(5, col, f"={col_letters(col - 1)}5*1.25+{m}", esc[m])

    rr = Sheet("Rent Roll")
    rr.value(1, 1, "Unit")
    rr.value(1, 2, "Base rent")
    rent = {}
    for r in range(2, rows + 2):
        rr.value(r, 1, f"U{r - 1:05d}")
        rr.value(r, 2, 100 + (r * 7) % 50)
        for m in range(months):
            v = 100 + (r * 7 + m * 3) % 50
            rent[(r, m)] = v
            rr.value(r, c0 + m, v)
    a, b, c, d, e = (c1 + k for k in range(1, 6))

    def dot(r, w):
        return sum(w[m] * rent[(r, m)] for m in range(months))

    ca = lambda r, cc: dot(r, idx)
    rr.shared(2, a, rows + 1, a, f"=SUMPRODUCT(Timeline!$C$2:${last}$2,C2:{last}2)", lambda r, cc: dot(r, idx))
    rr.shared(2, b, rows + 1, b, f"=SUMPRODUCT(Timeline!$C$3:${last}$3,C2:{last}2)", lambda r, cc: dot(r, occ))
    steps = list(range(months))
    rr.shared(2, c, rows + 1, c, f"=SUMPRODUCT(Timeline!$C$4:${last}$4,C2:{last}2)", lambda r, cc: dot(r, steps))
    rr.shared(2, d, rows + 1, d, f"=SUM(C2:{last}2)", lambda r, cc: sum(rent[(r, m)] for m in range(months)))
    ratio = lambda r: dot(r, idx) / sum(rent[(r, m)] for m in range(months))
    rr.shared(2, e, rows + 1, e, f"={col_letters(a)}2/{col_letters(d)}2", lambda r, cc: ratio(r))
    # Line items written one by one: a value-neutral operator chain (+0, *1, -0, /1) that is
    # different for every row, so no two rows share a template and each row is its own slice.
    def chain(r):
        ops = random.Random(r).choices(["+0", "*1", "-0", "/1"], k=12)
        return "".join(ops)

    g_, h_ = c1 + 7, c1 + 8
    for r in range(2, rows + 2):
        rr.formula(r, g_, f"=SUMPRODUCT(Timeline!$C$5:${last}$5,C{r}:{last}{r}){chain(r)}", dot(r, esc))
        rr.formula(r, h_, f"=SUMPRODUCT(Timeline!$C$2:${last}$2,C{r}:{last}{r}){chain(r + 7)}", dot(r, idx))
    rr.value(1, g_, "Escalated (line item)")
    rr.value(1, h_, "Indexed (line item)")
    f_ = c1 + 6
    rr.shared(2, f_, rows + 1, f_, f"=SUMPRODUCT(Timeline!$C$5:${last}$5,C2:{last}2)", lambda r, cc: dot(r, esc))
    rr.value(1, f_, "Escalated")
    rr.value(1, a, "Indexed")
    rr.value(1, b, "Occupied")
    rr.value(1, c, "Stepped")
    rr.value(1, d, "Total")
    rr.value(1, e, "Ratio")

    sm = Sheet("Summary")
    sm.value(1, 1, "Indexed total")
    sm.formula(1, 2, f"=SUM('Rent Roll'!{col_letters(a)}2:{col_letters(a)}{rows + 1})",
               sum(dot(r, idx) for r in range(2, rows + 2)))
    sm.value(2, 1, "Occupied total")
    sm.formula(2, 2, f"=SUM('Rent Roll'!{col_letters(b)}2:{col_letters(b)}{rows + 1})",
               sum(dot(r, occ) for r in range(2, rows + 2)))
    sm.value(3, 1, "Stepped total")
    sm.formula(3, 2, f"=SUM('Rent Roll'!{col_letters(c)}2:{col_letters(c)}{rows + 1})",
               sum(dot(r, steps) for r in range(2, rows + 2)))

    sm.value(5, 1, "Line items total")
    sm.formula(5, 2, f"=SUM('Rent Roll'!{col_letters(g_)}2:{col_letters(g_)}{rows + 1})",
               sum(dot(r, esc) for r in range(2, rows + 2)))
    sm.value(4, 1, "Escalated total")
    sm.formula(4, 2, f"=SUM('Rent Roll'!{col_letters(f_)}2:{col_letters(f_)}{rows + 1})",
               sum(dot(r, esc) for r in range(2, rows + 2)))

    # Warm edits: double the index seed (every index value doubles), then change one rent.
    def total_indexed(scale, over=None):
        over = over or {}
        return sum(
            sum(scale * idx[m] * over.get((r, m), rent[(r, m)]) for m in range(months))
            for r in range(2, rows + 2)
        )

    steps = [
        {
            "set": [{"sheet": "Timeline", "cell": "C2", "value": 2}],
            "expect": [
                {"sheet": "Rent Roll", "cell": f"{col_letters(a)}2", "value": 2 * dot(2, idx)},
                {"sheet": "Rent Roll", "cell": f"{col_letters(a)}{rows + 1}", "value": 2 * dot(rows + 1, idx)},
                {"sheet": "Rent Roll", "cell": f"{col_letters(b)}2", "value": dot(2, occ)},
                {"sheet": "Summary", "cell": "B1", "value": total_indexed(2)},
            ],
        },
        {
            "set": [{"sheet": "Rent Roll", "cell": "C2", "value": 1000}],
            "expect": [
                {"sheet": "Rent Roll", "cell": f"{col_letters(a)}2",
                 "value": sum(2 * idx[m] * (1000 if m == 0 else rent[(2, m)]) for m in range(months))},
                {"sheet": "Summary", "cell": "B1", "value": total_indexed(2, {(2, 0): 1000})},
            ],
        },
    ]
    return [sm, tl, rr], steps
