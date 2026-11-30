"""`recalculate_xlsx_file(decide=...)`: cell edits between two evaluations, written into the source package."""

from pathlib import Path

import pytest

import formualizer as fz

openpyxl = pytest.importorskip("openpyxl")


def _source(path: Path) -> None:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Sheet1"
    ws["A1"] = 2
    ws["A1"].number_format = "0.00"
    ws["B1"] = "=A1*10"
    wb.defined_names["Rate"] = openpyxl.workbook.defined_name.DefinedName(
        "Rate", attr_text="Sheet1!$A$1"
    )
    wb.save(path)


def test_decide_reads_the_first_evaluation_and_its_edits_are_saved(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _source(src)
    seen = {}

    def decide(view):
        seen["b1"] = view.value("Sheet1", 1, 2)
        seen["rate"] = view.name("Rate")
        seen["sheets"] = view.sheets()
        return [
            ("Sheet1", "A1", "n", 5),
            ("Sheet1", "C1", "f", "=B1+1"),
            ("Sheet1", "A3", "s", "note"),
        ]

    fz.recalculate_xlsx_file(str(src), str(out), decide=decide)
    assert seen == {"b1": 20, "rate": 2, "sheets": ["Sheet1"]}
    ws = openpyxl.load_workbook(out, data_only=True)["Sheet1"]
    assert (ws["A1"].value, ws["B1"].value, ws["C1"].value, ws["A3"].value) == (
        5,
        50,
        51,
        "note",
    )
    assert ws["A1"].number_format == "0.00"
    assert openpyxl.load_workbook(out)["Sheet1"]["C1"].value == "=B1+1"


def test_an_error_in_decide_is_raised_and_nothing_is_written(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _source(src)

    def decide(view):
        raise KeyError("missing total")

    with pytest.raises(KeyError):
        fz.recalculate_xlsx_file(str(src), str(out), decide=decide)
    assert not out.exists()


def test_the_view_is_only_valid_during_decide(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _source(src)
    kept = []
    fz.recalculate_xlsx_file(
        str(src), str(out), decide=lambda view: kept.append(view) or []
    )
    with pytest.raises(RuntimeError):
        kept[0].value("Sheet1", 1, 1)
