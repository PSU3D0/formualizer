"""Fixture: formulas that read a spill child through a range, with no reference to the anchor."""
from xlsxmini import Sheet

DESCRIPTION = "readers of spill children recalculate in targeted passes and full recalculation"


def build(rows=None):
    """`Out!B2` spills `=Src!B1:D1` into B2:D2. Row 3 sums each column over row 1 (constants
    `=1`) and the spilled row 2, so `C3` reads the spill child `C2` without naming `B2`.
    `C5` depends on that reader and directly on the edited input. `rows` is ignored."""

    def values(a1):
        spill = [a1 * k for k in (1, 2, 3)]
        sums = [1 + v for v in spill]
        return spill, sums, sums[1] + spill[0]

    src = Sheet("Src")
    src.value(1, 1, 1)
    out = Sheet("Out")
    out.value(1, 1, 0)
    spill, sums, c5 = values(1)
    for i, col in enumerate("BCD"):
        src.formula(1, 2 + i, f"=$A$1*{i + 1}", spill[i])
        out.formula(1, 2 + i, "=1", 1)
        out.formula(3, 2 + i, f"=SUM({col}1:{col}2)", sums[i])
    out.formula(2, 2, "=Src!B1:D1", spill[0], array="B2:D2", dynamic=True)
    out.value(2, 3, spill[1])
    out.value(2, 4, spill[2])
    out.formula(5, 3, "=C3+Src!B1", c5)

    def expect(a1, cells):
        spill, sums, c5 = values(a1)
        known = {"B2": spill[0], "C2": spill[1], "D2": spill[2],
                 "B3": sums[0], "C3": sums[1], "D3": sums[2], "C5": c5}
        return [{"sheet": "Out", "cell": c, "value": known[c]} for c in cells]

    set_a1 = lambda v: [{"sheet": "Src", "cell": "A1", "value": v}]
    steps = [
        # targeted: only the reader of the spill child is demanded
        {"set": set_a1(10), "eval": ["Out!C3"], "expect": expect(10, ["C3"])},
        # targeted: a dependent of that reader
        {"set": set_a1(2), "eval": ["Out!C5"], "expect": expect(2, ["C5", "C3"])},
        # full recalculation converges everywhere
        {"set": set_a1(3), "expect": expect(3, ["B2", "C2", "D2", "B3", "C3", "D3", "C5"])},
    ]
    return [src, out], steps
