"""Fixture: warm recalculation after input edits (full and targeted requests).

Regions (one sheet each) and the recalculation mechanism they guard:

  Timeline   volatile readers (INDIRECT/OFFSET + NOW()*0) chained behind a spill that grows
             and shrinks with an input: volatiles are seeded once per full calculation
             request, so a replan inside the request must still recompute the volatile
             whose new read lands in the grown spill.
  Covenants  a spill child read by a formula that is clean when the request is planned
             (D1 reads only the child), with a dirty dependent (E1): the spill refresh must
             dirty D1 and recompute it before E1 is accepted, in targeted and full requests.
  Waterfall  spills refreshed with the same footprint where only some children change:
             readers of changed children update, readers of unchanged children keep their
             value (or update when their other inputs changed). Spill size scales with rows,
             up to SPILL_CAP (the engine's default spill limit is 10,000 cells).
  Cash Flow  one placement-independent scalar formula per column copied down every row
             (ROUND/DATE/INDEX-MATCH/IF/MAX over absolute refs): the copies share one result,
             which must follow every input edit; per-row formulas read those copies.

Every cached value and every expected value is computed below in plain Python (`model`).
`--rows N` scales the Cash Flow rows to N and the Waterfall spill (and its readers) to
min(N, SPILL_CAP).
"""
import datetime

from xlsxmini import Err, Sheet, col_letters as col

DESCRIPTION = "warm recalculation (volatile seeding, spill readers, spill refresh, broadcast copies)"

NA = Err("#N/A")
KEYS = ["A", "B", "C", "D", "E"]
FACTORS = [1.0, 1.25, 1.5, 0.75, 2.0]
SPILL_CAP = 10_000


def serial(y, m, d):
    return (datetime.date(y, m, d) - datetime.date(1899, 12, 30)).days


def model(st, rows):
    """Every computed cell, {(sheet, row, col): value}; None is an empty cell."""
    v = {}
    # Timeline (region 1)
    a1 = st["tl_a1"]
    a4 = a1 + 3
    n = 5 if a4 > 4 else 2
    seq = {2 + k: k + 1 for k in range(n)}  # G2.. spill
    target = "G6" if a1 > 1 else "A1"
    read = a1 if target == "A1" else seq.get(6, 0)
    h1 = sum(seq.get(r, 0) for r in range(2, 2 + a4))
    tl = {(2, 1): a1 + 1, (3, 1): a1 + 2, (4, 1): a4, (1, 4): target,
          (1, 2): read, (1, 3): read + 1, (1, 8): h1, (2, 8): h1 * (read + 1)}
    for r in range(2, 7):
        tl[(r, 7)] = seq.get(r)
    v.update({("Timeline",) + k: x for k, x in tl.items()})
    # Covenants (region 2)
    c1 = NA if st["cv_a1"] else 0
    v.update({("Covenants", 1, 2): 0, ("Covenants", 1, 3): c1, ("Covenants", 1, 4): c1,
              ("Covenants", 1, 5): c1, ("Covenants", 1, 6): 0})
    # Waterfall (region 3): small same-footprint spill B1:D1 and a scaled one in F
    d1 = NA if st["wf_a1"] else 88
    wf = {(1, 2): 0, (1, 3): 10, (1, 4): d1, (2, 3): 11, (2, 4): d1 if d1 is NA else d1 + 1,
          (3, 3): 22, (3, 4): d1 if d1 is NA else (d1 + 1) * 2, (2, 5): 10 + st["b8"]}
    for k in range(1, min(rows, SPILL_CAP) + 1):
        f = k + (st["b7"] if k == st["b6"] else 0)
        wf[(k + 1, 6)] = f
        wf[(k + 1, 7)] = f * 2
    v.update({("Waterfall",) + k: x for k, x in wf.items()})
    # Cash Flow (region 4)
    rent = round(st["b2"] * (1 + st["b3"]), 2)
    date = serial(st["b4"], 12, 1)
    factor = FACTORS[KEYS.index(st["b5"])]
    band = "High" if st["b3"] > 0.05 else "Normal"
    cap = max(FACTORS) + st["b2"]
    total = 0
    for r in range(2, rows + 2):
        units = units_of(r)
        d = units * rent * factor
        total += d
        for c, x in ((3, rent), (4, d), (5, date), (6, factor), (7, band), (8, cap)):
            v[("Cash Flow", r, c)] = x
    # Summary
    v[("Summary", 1, 2)] = tl[(2, 8)]
    v[("Summary", 2, 2)] = -1 if c1 is NA else c1
    v[("Summary", 3, 2)] = sum(wf[(k + 1, 7)] for k in range(1, min(rows, SPILL_CAP) + 1))
    v[("Summary", 4, 2)] = total
    v[("Summary", 5, 2)] = date
    return v


def units_of(r):
    return r % 7 + 1


def build(rows=60):
    last = rows + 1
    st = dict(tl_a1=1, cv_a1=1, wf_a1=1, b2=1000, b3=0.03, b4=2025, b5="B", b6=3, b7=100, b8=0)
    v = model(st, rows)

    inp = Sheet("Inputs")
    for r, (label, key) in enumerate(
        [("Base rent", "b2"), ("Growth", "b3"), ("Year", "b4"), ("Scenario", "b5"),
         ("Adjusted period", "b6"), ("Adjustment", "b7"), ("Fee", "b8")], start=2):
        inp.value(r, 1, label)
        inp.value(r, 2, st[key])
    for r, (k, f) in enumerate(zip(KEYS, FACTORS), start=1):
        inp.value(r, 4, k)
        inp.value(r, 5, f)

    tl = Sheet("Timeline")
    tl.value(1, 1, st["tl_a1"])
    tl.formula(2, 1, "=SUM(A1,1)", v[("Timeline", 2, 1)])
    tl.formula(3, 1, "=A2+1", v[("Timeline", 3, 1)])
    tl.formula(4, 1, "=1+A3", v[("Timeline", 4, 1)])
    tl.formula(1, 4, '=IF(A1>1,"G6","A1")', v[("Timeline", 1, 4)])
    tl.formula(1, 2, "=INDIRECT(D1)+NOW()*0", v[("Timeline", 1, 2)])
    tl.formula(1, 3, "=B1+1", v[("Timeline", 1, 3)])
    tl.formula(1, 8, "=SUM(OFFSET($G$2,0,0,$A$4,1))", v[("Timeline", 1, 8)])
    tl.formula(2, 8, "=H1*C1", v[("Timeline", 2, 8)])
    spill(tl, 2, 7, "=_xlfn.SEQUENCE(IF(A4>4,5,2))", [v[("Timeline", r, 7)] for r in range(2, 7)], cols=1)

    cv = Sheet("Covenants")
    cv.value(1, 1, st["cv_a1"])
    spill(cv, 1, 2, "=IF(A1,{0,#N/A},{0,0})", [0, v[("Covenants", 1, 3)]], cols=2)
    cv.formula(1, 4, "=SUM(C1:C2)", v[("Covenants", 1, 4)])
    cv.formula(1, 5, "=SUM(C1:C2)+D1+0*A1+F1", v[("Covenants", 1, 5)])
    cv.formula(1, 6, "=NOW()*0", 0)

    wf = Sheet("Waterfall")
    wf.value(1, 1, st["wf_a1"])
    spill(wf, 1, 2, "=IF(A1,{0,10,#N/A},{0,10,88})", [0, 10, v[("Waterfall", 1, 4)]], cols=3)
    for (r, c), text in {(2, 3): "=C1+1", (2, 4): "=D1+1", (3, 3): "=C2*2", (3, 4): "=D2*2",
                         (2, 5): "=C1+Inputs!$B$8"}.items():
        wf.formula(r, c, text, v[("Waterfall", r, c)])
    n = min(rows, SPILL_CAP)
    spill(wf, 2, 6, f"=_xlfn.SEQUENCE({n})+(_xlfn.SEQUENCE({n})=Inputs!$B$6)*Inputs!$B$7",
          [v[("Waterfall", r, 6)] for r in range(2, n + 2)], cols=1)
    wf.shared(2, 7, n + 1, 7, "=F2*2", lambda r, c: v[("Waterfall", r, 7)])

    cf = Sheet("Cash Flow")
    for c, h in enumerate(["Unit", "Units", "Rent", "Revenue", "Period end", "Factor", "Band", "Cap"], 1):
        cf.value(1, c, h)
    for r in range(2, last + 1):
        cf.value(r, 1, f"U{r - 1:05d}")
        cf.value(r, 2, units_of(r))
    for c, text in {3: "=ROUND(Inputs!$B$2*(1+Inputs!$B$3),2)", 4: "=B2*C2*F2",
                    5: "=DATE(Inputs!$B$4,12,1)",
                    6: "=INDEX(Inputs!$E$1:$E$5,MATCH(Inputs!$B$5,Inputs!$D$1:$D$5,0))",
                    7: '=IF(Inputs!$B$3>0.05,"High","Normal")',
                    8: "=MAX(Inputs!$E$1:$E$5)+Inputs!$B$2"}.items():
        cf.shared(2, c, last, c, text, lambda r, cc: v[("Cash Flow", r, cc)])

    sm = Sheet("Summary")
    for r, (label, text) in enumerate(
        [("Timeline check", "=Timeline!H2"), ("Covenant check", "=IFERROR(Covenants!E1,-1)"),
         ("Waterfall total", f"=SUM(Waterfall!G2:G{min(rows, SPILL_CAP) + 1})"),
         ("Revenue total", f"=SUM('Cash Flow'!D2:D{last})"), ("Period end", "='Cash Flow'!E2")], 1):
        sm.value(r, 1, label)
        sm.formula(r, 2, text, v[("Summary", r, 2)])

    return [sm, inp, tl, cv, wf, cf], steps(st, rows)


def spill(sheet, r, c, text, values, cols):
    """Dynamic-array anchor at (r, c) with its spilled children as cached values."""
    cells = [(r + i // cols, c + i % cols) for i in range(len(values))]
    cells = [rc for rc, x in zip(cells, values) if x is not None]
    end = cells[-1]
    ref = f"{col(c)}{r}:{col(end[1])}{end[0]}"
    sheet.formula(r, c, text, values[0], array=ref, dynamic=True)
    for (rr, cc), x in zip(cells[1:], values[1:]):
        sheet.value(rr, cc, x)


INPUT_CELLS = {"tl_a1": ("Timeline", "A1"), "cv_a1": ("Covenants", "A1"), "wf_a1": ("Waterfall", "A1"),
               "b2": ("Inputs", "B2"), "b3": ("Inputs", "B3"), "b4": ("Inputs", "B4"),
               "b5": ("Inputs", "B5"), "b6": ("Inputs", "B6"), "b7": ("Inputs", "B7"),
               "b8": ("Inputs", "B8")}


def steps(st, rows):
    last = rows + 1
    mid = rows // 2 + 1
    sample = {2, 3, mid, last}

    def wanted(s, r, c, cells):
        if cells != "all":
            return (s, r, c) in cells
        # Scaled columns: a few sample rows (the Summary totals cover every row).
        # Waterfall rows 2-7 hold the adjusted spill children (periods 3 and 5).
        return s not in ("Cash Flow", "Waterfall") or r in sample or (s == "Waterfall" and r < 8)

    def expect(state, cells):
        return [{"sheet": s, "cell": f"{col(c)}{r}", "value": x}
                for (s, r, c), x in model(state, rows).items() if wanted(s, r, c, cells)]

    out = []

    def step(edits, cells="all", targets=None, note=""):
        st.update(edits)
        s = {"note": note,
             "set": [{"sheet": INPUT_CELLS[k][0], "cell": INPUT_CELLS[k][1], "value": x} for k, x in edits.items()],
             "expect": expect(dict(st), cells)}
        if targets:
            s["eval"] = targets
        out.append(s)

    cf = lambda *cs: {("Cash Flow", r, c) for r in sample for c in cs}
    # Region 1: the spill grows under the volatile's new read, then shrinks (targeted, then full).
    step({"tl_a1": 5}, note="timeline: spill grows under INDIRECT target")
    step({"tl_a1": 1}, {("Timeline", 1, 2), ("Timeline", 1, 3), ("Timeline", 1, 4)},
         ["Timeline!C1"], note="timeline: targeted volatile chain")
    step({}, note="timeline: full recalc after targeted request, spill shrinks")
    # Region 2: D1 is clean when the request is planned; only the spill child changes under it.
    step({"cv_a1": 0}, {("Covenants", 1, c) for c in (3, 4, 5)}, ["Covenants!E1"],
         note="covenants: targeted, clean spill reader")
    step({"cv_a1": 1}, note="covenants: full, child back to #N/A")
    step({"cv_a1": 0}, note="covenants: full, clean spill reader")
    # Region 3: same-footprint spill refreshes.
    step({"wf_a1": 0}, note="waterfall: one of three children changes")
    step({"wf_a1": 1, "b8": 5}, note="waterfall: unchanged child's reader also reads an edited input")
    step({"b7": 250}, note="waterfall: one child of the scaled spill changes")
    step({"b6": 5}, {("Summary", 3, 2), ("Waterfall", 4, 6), ("Waterfall", 6, 6)}, ["Summary!B3"],
         note="waterfall: targeted, two children change")
    step({}, note="waterfall: full recalc after targeted request")
    # Region 4: broadcast copies follow every input they read.
    step({"b2": 1250}, note="cash flow: base rent edit (time this one with --rows)")
    step({"b3": 0.045}, cf(3, 4) | {("Summary", 4, 2)}, ["Summary!B4"],
         note="cash flow: targeted growth edit")
    step({"b4": 2026, "b5": "E", "b3": 0.06}, note="cash flow: year, scenario and growth band")
    step({"b2": 900}, {("Cash Flow", mid, 3), ("Cash Flow", mid, 4), ("Cash Flow", last, 8)},
         [f"Cash Flow!D{mid}", f"Cash Flow!H{last}"],
         note="cash flow: targeted single-row demand")
    step({}, note="final full recalc")
    return out
