"""Fixture: one formula copied many times, the copies differing only in a rank, a criteria
cell or a guard cell.

Region -> mechanism it exercises
  Ranked!B,C       CSE `SMALL/LARGE(IF((r1="x")*(r2<>"y"),ROW(r)-ROW(c)),ROWS($A$2:A2))`, one copy
                   per k -> filtered-rank kernel over cached predicate masks (k past the
                   match count gives #NUM!)
  Ranked!D         INDEX by the rank, guarded by ISNUMBER -> scalar IF evaluates one branch
  Leasing!C:E      SUMIFS/COUNTIFS/AVERAGEIFS over the same criteria columns, criteria cells
                   repeating a few class tuples (run >= 32) -> family criteria tuples;
                   "Hotel" has no rows -> AVERAGEIFS #DIV/0!
  Leasing!F,G      SUMPRODUCT(range, --ISNUMBER(MATCH(range,{..},0)), --(range=cell)) and
                   --(range<=cell) -> SUMPRODUCT operand reuse, shared membership masks,
                   case-folded membership ("north"), text in a numeric factor counts as 0
  Budget!D,E       SUMIFS/AVERAGEIFS over a ledger holding 1e16, 1, -1e16 -> family
                   summation order (sheet order, left to right: the 1 is lost)
  Budget!F         date-window SUMIFS (">="&start, "<="&end on one column)
  Budget!G         SUMPRODUCT with --(range=YEAR(cell)) -> pre-evaluated scalar operand
  Cash Flow!C:H    IF(OR($A3="",C$1=""),"",OFFSET(base,Ranked!$B2,0)*...) -> guarded IF:
                   the OFFSET branch is unselected where its offset is #NUM!; the offset is
                   read from a fixed-array selector column (OFFSET dependency hint shape)
  Cash Flow!I:K    SUM/AVERAGE/MAX across a row of mixed "" and numbers -> streaming row
                   aggregates (AVERAGE of no numbers -> #DIV/0!)
  Lookups!B:D      VLOOKUP/INDEX-MATCH exact (missing key -> #N/A), MATCH of a number in a row
  Lookups!F        horizontal SUMIF with a one-cell sum range (sum-range expansion)
  Returns!I,J      IRR/XIRR over cash-flow rows -> shared cash-flow collector; an all-positive
                   row gives #NUM!, a row containing #DIV/0! gives #VALUE! in XIRR

`rows` is the number of units in the rent roll and ledger and the number of copied rows in
Ranked, Leasing, Budget, Cash Flow and Lookups; Returns has rows // 4 (at least 8) rows.
Every expected value is computed below in plain Python, in sheet order.
"""
import copy
import datetime

from xlsxmini import Err, Sheet, col_letters

DESCRIPTION = "repeated formula families (ranks, criteria tuples, SUMPRODUCT, guarded OFFSET, IRR/XIRR)"

NUM, DIV0, NA, VALUE = Err("#NUM!"), Err("#DIV/0!"), Err("#N/A"), Err("#VALUE!")
TYPES = ["Retail", "Office", "Retail", "Resi", "Office"]
REGIONS = ["North", "South", "East", "West", "north", "East", "South"]
START = 45292  # 2024-01-01


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def eq_text(a, b):
    return isinstance(a, str) and not isinstance(a, Err) and a.lower() == b.lower()


def year(serial):
    return (datetime.date(1899, 12, 30) + datetime.timedelta(days=serial)).year


def per_key(key, fn):
    """`fn(r, c)` cached by `key(r)`: copies with equal criteria cells share one scan."""
    memo = {}
    return lambda r, c: memo[key(r)] if key(r) in memo else memo.setdefault(key(r), fn(r, c))


def seq_sum(values):
    """Left-to-right float addition, as the sheet orders the cells."""
    total = 0.0
    for v in values:
        total += v
    return total


def solve(f, lo=-0.99, hi=10.0):
    """Root of a monotone NPV function by bisection (one sign change in the flows)."""
    if f(lo) * f(hi) > 0:
        return NUM
    for _ in range(200):
        mid = (lo + hi) / 2
        if (f(mid) > 0) == (f(lo) > 0):
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def irr(flows):
    if any(isinstance(v, Err) for v in flows):
        return next(v for v in flows if isinstance(v, Err))
    if not (any(v > 0 for v in flows) and any(v < 0 for v in flows)):
        return NUM
    return solve(lambda r: sum(v / (1 + r) ** t for t, v in enumerate(flows)))


def xirr_rate(flows, dates):
    return solve(lambda r: sum(v / (1 + r) ** ((d - dates[0]) / 365) for v, d in zip(flows, dates)))


def near_rounding_boundary(rate):
    """The sheet rounds XIRR to 6 places: Excel only promises 0.000001% accuracy. Rows are
    kept clear of a rounding boundary so any solver within that accuracy rounds the same way."""
    return abs(rate * 1e6 % 1 - 0.5) < 0.02


def xirr(flows, dates):
    if any(isinstance(v, Err) for v in flows):
        return VALUE
    if not (any(v > 0 for v in flows) and any(v < 0 for v in flows)):
        return NUM
    rate = xirr_rate(flows, dates)
    assert not near_rounding_boundary(rate), rate
    return round(rate, 6)


def inputs(rows):
    units = []
    for i in range(rows):
        units.append({
            "id": f"U{i + 1:05d}",
            "type": TYPES[i % 5],
            "status": "Vacant" if i % 4 == 3 else ("Notice" if i % 7 == 5 else "Let"),
            "area": "n/a" if i == 6 else 50 + (i * 37) % 200,
            "rent": 1000 + (i * 53) % 400,
            "region": REGIONS[i % 7],
            "start": 1 + (i * 5) % 12,
        })
    ledger = []
    capex = 0
    for i in range(rows):
        cat = ["Capex", "Opex", "Fee"][i % 3]
        amount = 100 + (i * 71) % 900 - (300 if i % 5 == 2 else 0)
        if cat == "Capex":
            # 1e16 + 1 rounds back to 1e16, so the 1 survives only in another order.
            amount = {0: 1e16, 1: 1, 2: -1e16}.get(capex, amount)
            capex += 1
        ledger.append({"cat": cat, "amount": amount, "date": START + i * 9})
    for e in ledger:
        e["year"] = year(e["date"])
    return {"units": units, "ledger": ledger}


def model(data, rows, months=6, years=6):
    units, ledger = data["units"], data["ledger"]
    n, last = len(units), len(units) + 1
    rr = Sheet("Rent Roll")
    for c, h in enumerate(["Unit", "Type", "Status", "Area", "Rent", "Region", "Start"], 1):
        rr.value(1, c, h)
    for i, u in enumerate(units):
        for c, k in enumerate(["id", "type", "status", "area", "rent", "region", "start"], 1):
            rr.value(i + 2, c, u[k])
    col = lambda c: f"'Rent Roll'!${c}$2:${c}${last}"

    # Ranked: k-th matching unit position, by SMALL and LARGE over filtered ROW numbers.
    small = [i + 1 for i, u in enumerate(units) if eq_text(u["type"], "Retail") and not eq_text(u["status"], "Vacant")]
    large = sorted((i + 1 for i, u in enumerate(units) if u["rent"] >= 1200 and not eq_text(u["type"], "Resi")), reverse=True)
    pick = lambda xs, k: xs[k - 1] if k <= len(xs) else NUM
    rk = Sheet("Ranked")
    for c, h in enumerate(["k", "Retail let (pos)", "High rent (pos)", "Unit"], 1):
        rk.value(1, c, h)
    rank_pos = {}
    for k in range(1, rows + 1):
        r = k + 1
        rk.value(r, 1, k)
        rk.formula(r, 2, f'=SMALL(IF(({col("B")}="Retail")*({col("C")}<>"Vacant"),'
                         f"ROW({col('B')})-ROW('Rent Roll'!$B$1)),ROWS($A$2:A{r}))", pick(small, k), array=f"B{r}")
        rk.formula(r, 3, f'=LARGE(IF(({col("E")}>=1200)*({col("B")}<>"Resi"),'
                         f"ROW({col('E')})-ROW('Rent Roll'!$E$1)),ROWS($A$2:A{r}))", pick(large, k), array=f"C{r}")
        rank_pos[r] = pick(small, k)
    unit_at = lambda r: units[rank_pos[r] - 1]["id"] if is_num(rank_pos[r]) else ""
    rk.shared(2, 4, rows + 1, 4, f"=IF(ISNUMBER(B2),INDEX({col('A')},B2),\"\")", lambda r, c: unit_at(r))

    # Leasing: criteria families over the same columns, a few repeating class tuples.
    ls = Sheet("Leasing")
    for c, h in enumerate(["Type", "Status", "Rent", "Count", "Avg rent", "North+East area", "Rent to month", "Month"], 1):
        ls.value(1, c, h)
    lrow = {}
    for j in range(rows):
        t, s, m = ["Retail", "Office", "Resi", "Hotel"][j % 4], ["Let", "Vacant", "Notice"][j % 3], 1 + (j * 7) % 12
        lrow[j + 2] = (t, s, m)
        ls.value(j + 2, 1, t)
        ls.value(j + 2, 2, s)
        ls.value(j + 2, 8, m)
    hit = lambda r: [u for u in units if eq_text(u["type"], lrow[r][0]) and eq_text(u["status"], lrow[r][1])]
    rents = lambda r: [u["rent"] for u in hit(r) if is_num(u["rent"])]
    crit = f"{col('B')},$A2,{col('C')},$B2"
    key = lambda r: lrow[r]
    ls.shared(2, 3, last, 3, f"=SUMIFS({col('E')},{crit})", per_key(key, lambda r, c: seq_sum(rents(r))))
    ls.shared(2, 4, last, 4, f"=COUNTIFS({crit})", per_key(key, lambda r, c: len(hit(r))))
    ls.shared(2, 5, last, 5, f"=AVERAGEIFS({col('E')},{crit})",
              per_key(key, lambda r, c: seq_sum(rents(r)) / len(rents(r)) if rents(r) else DIV0))
    num = lambda v: v if is_num(v) else 0  # SUMPRODUCT: text in a numeric factor is 0
    ls.shared(2, 6, last, 6,
              f'=SUMPRODUCT({col("D")},--ISNUMBER(MATCH({col("F")},{{"North","East"}},0)),--({col("B")}=$A2))',
              per_key(key, lambda r, c: seq_sum(num(u["area"]) * (eq_text(u["region"], "North") or eq_text(u["region"], "East"))
                                                * eq_text(u["type"], lrow[r][0]) for u in units)))
    ls.shared(2, 7, last, 7, f"=SUMPRODUCT({col('E')},--({col('G')}<=$H2),--({col('C')}=$B2))",
              per_key(key, lambda r, c: seq_sum(u["rent"] * (u["start"] <= lrow[r][2]) * eq_text(u["status"], lrow[r][1])
                                                for u in units)))

    # Budget: criteria families over a ledger whose Capex rows sum differently by order.
    lg = Sheet("Ledger")
    for c, h in enumerate(["Category", "Amount", "Date", "Year"], 1):
        lg.value(1, c, h)
    for i, e in enumerate(ledger):
        for c, k in enumerate(["cat", "amount", "date", "year"], 1):
            lg.value(i + 2, c, e[k])
    lcol = lambda c: f"Ledger!${c}$2:${c}${last}"
    bg = Sheet("Budget")
    for c, h in enumerate(["Category", "From", "To", "Total", "Average", "In window", "In year"], 1):
        bg.value(1, c, h)
    brow = {}
    for j in range(rows):
        cat, lo = ["Capex", "Opex", "Fee", "Tax"][j % 4], START + (j % 6) * 60
        brow[j + 2] = (cat, lo, lo + 89)
        bg.value(j + 2, 1, cat)
        bg.value(j + 2, 2, lo)
        bg.value(j + 2, 3, lo + 89)
    amounts = lambda r, f=lambda e: True: [e["amount"] for e in ledger if eq_text(e["cat"], brow[r][0]) and f(e)]
    key = lambda r: brow[r]
    bg.shared(2, 4, last, 4, f"=SUMIFS({lcol('B')},{lcol('A')},$A2)", per_key(key, lambda r, c: seq_sum(amounts(r))))
    bg.shared(2, 5, last, 5, f"=AVERAGEIFS({lcol('B')},{lcol('A')},$A2)",
              per_key(key, lambda r, c: seq_sum(amounts(r)) / len(amounts(r)) if amounts(r) else DIV0))
    bg.shared(2, 6, last, 6, f'=SUMIFS({lcol("B")},{lcol("A")},$A2,{lcol("C")},">="&$B2,{lcol("C")},"<="&$C2)',
              per_key(key, lambda r, c: seq_sum(amounts(r, lambda e: brow[r][1] <= e["date"] <= brow[r][2]))))
    bg.shared(2, 7, last, 7, f"=SUMPRODUCT({lcol('B')},--({lcol('D')}=YEAR($B2)),--({lcol('A')}=$A2))",
              per_key(key, lambda r, c: seq_sum(amounts(r, lambda e: e["year"] == year(brow[r][1])))))

    # Cash Flow: guarded OFFSET per unit and month; the last month has no header.
    cf = Sheet("Cash Flow")
    c0, c1 = 3, 2 + months
    cf.value(1, 1, "Unit")
    idx = {}
    for m in range(months):
        if m < months - 1:
            cf.value(1, c0 + m, m + 1)
        idx[c0 + m] = 1 + 0.02 * m
        cf.value(2, c0 + m, idx[c0 + m])
    cf.shared(3, 1, rows + 2, 1, "=Ranked!D2", lambda r, c: unit_at(r - 1))

    def flow(r, c):
        if unit_at(r - 1) == "" or c == c1:
            return ""
        return units[rank_pos[r - 1] - 1]["rent"] * idx[c] / 12

    a, z = col_letters(c0), col_letters(c1)
    cf.shared(3, c0, rows + 2, c1,
              f"=IF(OR($A3=\"\",{a}$1=\"\"),\"\",OFFSET('Rent Roll'!$E$1,Ranked!$B2,0)*{a}$2/12)", flow)
    nums = lambda r: [flow(r, c) for c in range(c0, c1 + 1) if flow(r, c) != ""]
    for k, (h, f, fn) in enumerate([("Total", "SUM", seq_sum),
                                    ("Average", "AVERAGE", lambda xs: seq_sum(xs) / len(xs) if xs else DIV0),
                                    ("Peak", "MAX", lambda xs: max(xs, default=0))]):
        cf.value(1, c1 + 1 + k, h)
        cf.shared(3, c1 + 1 + k, rows + 2, c1 + 1 + k, f"={f}({a}3:{z}3)", lambda r, c, fn=fn: fn(nums(r)))

    # Lookups: exact lookups by unit id, a numeric MATCH and a SUMIF across the month row.
    lk = Sheet("Lookups")
    for c, h in enumerate(["Unit", "Rent", "Area", "Month col", "Month", "Index to month"], 1):
        lk.value(1, c, h)
    by_id = {u["id"]: u for u in units}
    keys = {}
    for j in range(rows):
        keys[j + 2] = ("U99999" if j % 9 == 4 else units[(j * 7) % n]["id"], 1 + j % 8)
        lk.value(j + 2, 1, keys[j + 2][0])
        lk.value(j + 2, 5, keys[j + 2][1])
    look = lambda r, k: by_id[keys[r][0]][k] if keys[r][0] in by_id else NA
    lk.shared(2, 2, last, 2, f"=VLOOKUP($A2,'Rent Roll'!$A$2:$G${last},5,FALSE)", lambda r, c: look(r, "rent"))
    lk.shared(2, 3, last, 3, f"=INDEX({col('D')},MATCH($A2,{col('A')},0))", lambda r, c: look(r, "area"))
    lk.shared(2, 4, last, 4, f"=MATCH($E2,'Cash Flow'!${a}$1:${z}$1,0)",
              lambda r, c: keys[r][1] if keys[r][1] < months else NA)
    lk.shared(2, 6, last, 6, f"=SUMIF('Cash Flow'!${a}$1:${z}$1,\"<=\"&$E2,'Cash Flow'!${a}$2)",
              lambda r, c: seq_sum(idx[c0 + m] for m in range(months - 1) if m + 1 <= keys[r][1]))

    # Returns: one cash-flow row per scenario, IRR by period and XIRR on the dates in row 1.
    rt = Sheet("Returns")
    dates = [START + 365 * y + (17 * y) % 40 for y in range(years)]
    rt.value(1, 2, "Dates")
    for y in range(years):
        rt.value(1, 3 + y, dates[y])
    p_rows = max(8, rows // 4)
    flows = {}
    for p in range(p_rows):
        r = p + 2
        fl = [-(1000 + 37 * p)] + [120 + (p * 13 + y * 29) % 90 for y in range(1, years)]
        fl[-1] += 900 + 11 * p
        if p == 5:
            fl[0] = 500  # no negative flow
        while p != 5 and near_rounding_boundary(xirr_rate(fl, dates)):
            fl[-1] += 1
        flows[r] = fl
        rt.value(r, 1, f"Scenario {p + 1}")
        for y, v in enumerate(fl):
            rt.value(r, 3 + y, v)
    err_row = 4
    flows[err_row][3] = DIV0
    rt.formula(err_row, 6, "=1/0", DIV0)
    y0, y1 = col_letters(3), col_letters(2 + years)
    ci, cx = 3 + years, 4 + years
    rt.value(1, ci, "IRR")
    rt.value(1, cx, "XIRR")
    for r in flows:
        if r != err_row:  # see the report: IRR over a range holding an error is not asserted
            rt.formula(r, ci, f"=IRR({y0}{r}:{y1}{r})", irr(flows[r]))
    rt.shared(2, cx, p_rows + 1, cx, f"=ROUND(XIRR({y0}2:{y1}2,${y0}$1:${y1}$1),6)", lambda r, c: xirr(flows[r], dates))

    return [ls, bg, cf, lk, rt, rk, rr, lg]


def build(rows=40):
    data = inputs(rows)
    sheets = model(data, rows)

    def changed(edit):
        new = copy.deepcopy(data)
        sets = edit(new)
        after = {s.name: s for s in model(new, rows)}
        expect = []
        for sheet in sheets:
            for (r, c), cell in sorted(sheet.cells.items()):
                if "f" in cell or "si" in cell:
                    v = after[sheet.name].cells[(r, c)]["v"]
                    if v != cell["v"]:
                        expect.append({"sheet": sheet.name, "cell": f"{col_letters(c)}{r}", "value": v})
        # A scaled-up workbook checks an even sample of at most ~400 changed cells.
        return {"set": sets, "expect": expect[::max(1, len(expect) // 400)]}, new

    def let_first_vacant_retail(d):
        i = next(i for i, u in enumerate(d["units"]) if u["type"] == "Retail" and u["status"] == "Vacant")
        d["units"][i]["status"] = "Let"
        k = next(i for i, e in enumerate(d["ledger"]) if e["amount"] == 1)
        d["ledger"][k]["amount"] = 2  # 1e16 + 2 is exact: the Capex total becomes 2
        return [{"sheet": "Rent Roll", "cell": f"C{i + 2}", "value": "Let"},
                {"sheet": "Ledger", "cell": f"B{k + 2}", "value": 2}]

    step, data2 = changed(let_first_vacant_retail)
    data, sheets = data2, model(data2, rows)

    def retype_unit(d):
        i = next(i for i, u in enumerate(d["units"]) if u["type"] == "Retail")
        d["units"][i]["type"] = "Office"
        d["units"][i]["region"] = "east"
        return [{"sheet": "Rent Roll", "cell": f"B{i + 2}", "value": "Office"},
                {"sheet": "Rent Roll", "cell": f"F{i + 2}", "value": "east"}]

    step2, _ = changed(retype_unit)
    return model(inputs(rows), rows), [step, step2]
