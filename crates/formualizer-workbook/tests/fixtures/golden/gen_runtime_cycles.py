"""Fixture: runtime cycle detection decides on the reads that happen with final inputs.

Each sheet is one statically cyclic set of formulas in column A. A branch that is not
taken does not make a cycle; a read that does happen with the final inputs does.

The verdicts were observed in Excel for Mac (manual calculation, full rebuild,
iteration off), entering the formulas both top-down and bottom-up:

* a number is the value Excel calculated, and Excel reported no circular reference
  on that sheet;
* `#CIRC!` marks a cell of the circular reference Excel reported. Excel has no error
  code for it (it leaves such cells at 0); formualizer's error policy shows `#CIRC!`.

Several sheets reproduce PR #802 review cases and the earlier settle-sweep tests whose
pass-based verdicts were false cycles (MidSettle, HopSkew, HopSkewIferror).
"""
from xlsxmini import Err, Sheet

DESCRIPTION = "Runtime cycle detection: verdicts and values observed in Excel"

C = Err("#CIRC!")

# (sheet, {constant cell: value}, [column A formulas], [Excel-observed results])
CASES = [
    ("GuardWaitsForUpstream", {"B1": 1}, [
        "=IF(A3>0,A3+1,A2)", "=IF(A3>0,IF(A5>2,A5+1,A4),0)", "=IF(TRUE,B1,A4)", "=A2+1",
        "=IF(A1>1,A1+1,A4)"], [2, 4, 1, 5, 3]),
    ("GuardWaitsControl", {"B1": 1}, [
        "=IF(A3>0,A3+1,A2)", "=IF(A3>0,IF(A5>2,A5+1,A4),0)", "=IF(TRUE,B1,A4)", "=A2+1",
        "=IF(A1>5,A1+1,A4)"], [2, C, 1, C, C]),
    ("Overlapping", {}, ["=A2+A3", "=A1", "=IFERROR(A1,5)"], [C, C, C]),
    ("OverlappingSwapped", {}, ["=A3+A2", "=A1", "=IFERROR(A1,5)"], [C, C, C]),
    ("RangeOverUnsettled", {}, [
        "=SUM(A2:A3)", "=IF(A4>0,1,A1)", "=IF(A4>0,2,A1)", "=IF(TRUE,1,A1)"], [3, 1, 2, 1]),
    ("RangeControl", {}, [
        "=SUM(A2:A3)", "=IF(A4>5,1,A1)", "=IF(A4>0,2,A1)", "=IF(TRUE,1,A1)"], [C, C, 2, 1]),
    ("LazyInput", {}, [
        "=IF(A5>0,1,0)", "=IF(A1>0,IF(A4=1,A3,1),1)", "=A2", "=IF(A5>0,2,1)",
        "=IF(TRUE,1,A3)"], [1, 1, 1, 2, 1]),
    ("LazyInputControl", {}, [
        "=IF(A5>0,1,0)", "=IF(A1>0,IF(A4=2,A3,1),1)", "=A2", "=IF(A5>0,2,1)",
        "=IF(TRUE,1,A3)"], [1, C, C, 2, 1]),
    ("IferrorSequence", {}, [
        "=IF(A4>0,1,0)", "=IFERROR(A3+0,99)", "=IF(A1>0,IF(A2=0,_xlfn.SEQUENCE(2),1),1)",
        "=IF(TRUE,1,A2)"], [1, C, C, 1]),
    ("MidSettle", {}, [
        "=IF(TRUE,A5,A2)", "=IF(A1=100,A4,A1+1)", "=IF(TRUE,A1*5,A2)", "=IF(A3=0,A2,50)",
        "=IF(TRUE,100,A3)"], [100, 50, 500, 50, 100]),
    ("HopSkew", {}, [
        "=IF(TRUE,A8,A7)", "=A1", "=A1", "=A3", "=A4", "=IF(A2=A5,50,A7)", "=IF(TRUE,A6,A8)",
        "=IF(TRUE,10,A7)"], [10, 10, 10, 10, 10, 50, 50, 10]),
    ("HopSkewIferror", {"D1": 1, "E1": 2, "D2": 3, "E2": 4}, [
        "=IF(TRUE,A8,A7)", "=A1", "=A1", "=A3", "=A4",
        "=IFERROR(1/(1-(A2-A5)/10),INDEX($D$1:$E$2,0,0))", "=IF(TRUE,A6,A8)",
        "=IF(TRUE,10,A7)"], [10, 10, 10, 10, 10, 1, 1, 10]),
    ("BranchFlipLive", {}, [
        "=IF(TRUE,A5,A2)", "=IF(A1=100,A4,A1+1)", "=IF(TRUE,A2+10,A4)", "=IF(TRUE,A3*0+50,A5)",
        "=IF(TRUE,100,A3)"], [100, C, C, C, 100]),
    ("BranchFlipAcyclic", {}, [
        "=IF(TRUE,A5,A2)", "=IF(A1=100,A4,A1+1)", "=IF(TRUE,A2+10,A4)", "=IF(TRUE,A1*5,A3)",
        "=IF(TRUE,100,A3)"], [100, 500, 510, 500, 100]),
    ("PhantomRing", {}, ["=A8+1"] + [f"=A{r - 1}+1" for r in range(2, 8)] + ["=IF(TRUE,1,A7)"],
     [2, 3, 4, 5, 6, 7, 8, 1]),
    ("GuardReadsSettled", {}, ["=IF(A3>0,1,A2)", "=A1", "=IF(TRUE,1,A2)"], [1, 1, 1]),
    ("LateFlag", {}, ["=A2", "=IF(A3=1,1,IF(A1=2,2,1))", "=IF(TRUE,1,A2)"], [1, 1, 1]),
]


def _rc(cell):
    split = next(i for i, ch in enumerate(cell) if ch.isdigit())
    col = 0
    for ch in cell[:split]:
        col = col * 26 + ord(ch) - ord("A") + 1
    return int(cell[split:]), col


def build(rows=None):
    sheets = []
    for name, constants, formulas, results in CASES:
        sheet = Sheet(name)
        for cell, value in constants.items():
            sheet.value(*_rc(cell), value)
        for row, (formula, result) in enumerate(zip(formulas, results), 1):
            sheet.formula(row, 1, formula, result)
        sheets.append(sheet)
    return sheets
