"""`Workbook.open_preserving`: edit and recalculate an XLSX for as many rounds as
needed, then save it with everything that was not touched kept byte for byte.

The first three tests are the use case of #669 (post a rounding difference,
number the notes that end up open, write nothing when the caller fails),
rewritten from its `decide=` callback onto the ordinary `Workbook` methods.
"""

import asyncio
import datetime
import zipfile
from pathlib import Path

import pytest

import formualizer as fz

openpyxl = pytest.importorskip("openpyxl")

FIXED = datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)


def _statements(path: Path) -> None:
    """A rounded balance sheet that is out by one, and notes that depend on it."""
    wb = openpyxl.Workbook()
    bs = wb.active
    bs.title = "BS"
    tb = wb.create_sheet("TB")
    for row, (label, amount) in enumerate(
        [
            ("Cash", 1250.4),
            ("Receivables", 800.4),
            ("Payables", 900.3),
            ("Equity", 1150.5),
        ],
        start=1,
    ):
        tb.cell(row, 1, label)
        tb.cell(row, 2, amount)
    tb.sheet_state = "hidden"

    bs["A1"], bs["B1"] = "Cash", "=ROUND(TB!B1,0)"
    bs["A2"], bs["B2"] = "Receivables", "=ROUND(TB!B2,0)"
    bs["A3"], bs["B3"] = "Total assets", "=SUM(B1:B2)"
    bs["A5"], bs["B5"] = "Payables", "=ROUND(TB!B3,0)"
    bs["A6"], bs["B6"] = "Equity", "=ROUND(TB!B4,0)"
    bs["A7"], bs["B7"] = "Rounding", 0
    bs["B7"].number_format = "#,##0;(#,##0)"
    bs["B7"].font = openpyxl.styles.Font(italic=True)
    bs["C7"] = '=IF(Notes!D3="","","Note "&Notes!D3)'
    bs["A8"], bs["B8"] = "Total liabilities and equity", "=SUM(B5:B7)"
    bs["A10"], bs["B10"] = "Difference", "=B3-B8"
    bs.merge_cells("A12:C12")
    bs["A12"] = "Amounts in thousands"
    bs.row_dimensions[10].hidden = True
    bs.print_title_rows = "1:1"

    # Each note is open when the balance it explains is not zero.
    notes = wb.create_sheet("Notes")
    notes.append(["Note", "Amount", "Status", "Number"])
    notes.append(["Cash", "=BS!B1", '=IF(B2<>0,"open","closed")'])
    notes.append(["Rounding", "=BS!B7", '=IF(B3<>0,"open","closed")'])
    notes.append(["Payables", "=BS!B5", '=IF(B4<>0,"open","closed")'])
    more = wb.create_sheet("Notes (cont.)")
    more.append(["Note", "Amount", "Status", "Number"])
    more.append(["Goodwill", 0, '=IF(B2<>0,"open","closed")'])
    more.append(["Equity", "=BS!B6", '=IF(B3<>0,"open","closed")'])

    wb.defined_names["Plug"] = openpyxl.workbook.defined_name.DefinedName(
        "Plug", attr_text="BS!$B$7"
    )
    wb.save(path)


def _simple(path: Path) -> None:
    """One input, a column that depends on it and a column that does not."""
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Sheet1"
    ws["A1"] = 2
    ws["A1"].number_format = "0.00"
    for row in range(1, 6):
        ws.cell(row, 2, f"=$A$1*{row}")
    ws["D1"] = 7
    ws["E1"] = "=D1+1"
    ws.merge_cells("A8:B8")
    ws["A8"] = "merged"
    wb.save(path)


def _members(path: Path) -> dict[str, bytes]:
    with zipfile.ZipFile(path) as archive:
        return {name: archive.read(name) for name in archive.namelist()}


def _cells(rects) -> set[tuple[str, int, int]]:
    return {
        (sheet, row, col)
        for sheet, r0, c0, r1, c1 in rects
        for row in range(r0, r1 + 1)
        for col in range(c0, c1 + 1)
    }


# --- the #669 use case -------------------------------------------------------


def test_a_rounding_difference_is_posted_between_passes_and_saved(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _statements(src)

    with fz.Workbook.open_preserving(src) as wb:
        wb.evaluate_all()
        assert wb.sheet_names == ["BS", "TB", "Notes", "Notes (cont.)"]
        difference = wb.get_value("BS", 10, 2)
        assert (wb.get_value("BS", 3, 2), wb.get_value("BS", 8, 2)) == (2050, 2051)
        assert difference == -1

        # Post it into the existing, styled plug cell and evaluate again.
        wb.set_value("BS", 7, 2, difference)
        delta = wb.evaluate_all_with_delta()
        assert wb.get_value("BS", 10, 2) == 0
        # The second pass computed the plug's dependents, not the workbook.
        total = wb.preservation_status()["last_pass"]
        assert total is not None and total["pass"] == 2
        assert 0 < delta.result.computed_vertices < 14
        assert ("BS", 8, 2) in _cells(delta.changed)
        assert ("BS", 1, 2) not in _cells(delta.changed)

        result = wb.save_preserving(out)

    assert result["summary"]["status"] == "success"
    assert result["bytes"] == out.read_bytes()
    values = openpyxl.load_workbook(out, data_only=True)
    assert [values["BS"].cell(row, 2).value for row in (3, 7, 8, 10)] == [
        2050,
        -1,
        2050,
        0,
    ]
    # The posted cell kept its style and every formula kept its text.
    saved = openpyxl.load_workbook(out)
    assert saved["BS"]["B7"].number_format == "#,##0;(#,##0)"
    assert saved["BS"]["B7"].font.italic is True
    assert saved["BS"]["B8"].value == "=SUM(B5:B7)"
    # What the engine does not model is still there.
    assert saved.defined_names["Plug"].attr_text == "BS!$B$7"
    assert [str(r) for r in saved["BS"].merged_cells.ranges] == ["A12:C12"]
    assert saved["BS"].row_dimensions[10].hidden is True
    assert saved["BS"].print_title_rows == "$1:$1"
    assert saved["TB"].sheet_state == "hidden"
    # Only worksheets with a new value or cache differ from the source.
    before, after = _members(src), _members(out)
    assert before.keys() == after.keys()
    changed = {name for name in before if before[name] != after[name]}
    assert changed and all(name.startswith("xl/worksheets/") for name in changed)
    assert before["xl/worksheets/sheet2.xml"] == after["xl/worksheets/sheet2.xml"]


def test_open_notes_are_numbered_on_the_sheets_that_have_them(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _statements(src)

    with fz.Workbook.open_preserving(src) as wb:
        wb.evaluate_all()
        # Before the plug is posted the rounding note is closed.
        assert wb.get_value("Notes", 3, 3) == "closed"
        wb.set_value("BS", 7, 2, wb.get_value("BS", 10, 2))
        wb.evaluate_all()
        assert wb.get_value("Notes", 3, 3) == "open"

        # Number the notes that ended up open, on whichever sheets carry notes.
        number = 0
        for sheet in (name for name in wb.sheet_names if name.startswith("Notes")):
            row = 2
            while wb.get_value(sheet, row, 1) is not None:
                if wb.get_value(sheet, row, 3) == "open":
                    number += 1
                    wb.set_value(sheet, row, 4, number)
                row += 1
            # A new row below the notes, and a new cell in the header row.
            wb.set_value(sheet, row + 1, 1, f"{number} notes so far")
            wb.set_value(sheet, 1, 6, "numbered")
        assert number == 4
        assert wb.preservation_status()["edits"] == 1 + 4 + 2 * 2

        # A third pass: the statement's reference reads the number just given.
        wb.evaluate_all()
        assert wb.get_value("BS", 7, 3) == "Note 2"
        wb.save_preserving(out)

    values = openpyxl.load_workbook(out, data_only=True)
    assert [values["Notes"].cell(row, 4).value for row in (2, 3, 4)] == [1, 2, 3]
    assert [values["Notes (cont.)"].cell(row, 4).value for row in (2, 3)] == [None, 4]
    assert values["Notes"]["A6"].value == "3 notes so far"
    assert values["Notes (cont.)"]["A5"].value == "4 notes so far"
    assert values["Notes"]["F1"].value == "numbered"
    assert values["BS"]["C7"].value == "Note 2"
    assert openpyxl.load_workbook(out)["Notes"]["C3"].value == (
        '=IF(B3<>0,"open","closed")'
    )


def test_an_exception_in_the_block_writes_nothing(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _statements(src)
    source = src.read_bytes()
    totals: dict[str, float] = {}

    with (
        pytest.raises(KeyError, match="missing total"),
        fz.Workbook.open_preserving(src) as wb,
    ):
        wb.evaluate_all()
        wb.set_value("BS", 7, 2, -1)
        wb.evaluate_all()
        wb.set_value("BS", 7, 2, totals["missing total"])
        wb.save_preserving(out)

    assert not out.exists()
    assert src.read_bytes() == source
    assert list(tmp_path.iterdir()) == [src]
    # The block released the source; the workbook is still readable.
    assert wb.has_preserving_sink is False
    assert wb.get_value("BS", 7, 2) == -1


# --- the context manager -----------------------------------------------------


def test_leaving_the_block_releases_the_source_while_a_sheet_handle_lives(
    tmp_path: Path,
):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _simple(src)

    opened = fz.Workbook.open_preserving(str(src))
    with opened as wb:
        assert wb is opened
        sheet = wb.sheet("Sheet1")
        assert wb.has_preserving_sink is True
        wb.evaluate_all()
        assert sheet.get_cell(2, 2).value == 4

    # `sheet` holds a clone of the handle; the release did not wait for it.
    assert wb.has_preserving_sink is False
    assert wb.preservation_status() == {
        "state": "none",
        "pass": 0,
        "edits": 0,
        "save_blocked_by": (
            "the workbook has no source package attached (open_preserving)"
        ),
        "last_pass": None,
    }
    with pytest.raises(RuntimeError, match="no source package attached"):
        wb.save_preserving(out)
    with pytest.raises(RuntimeError, match="no source package attached"):
        wb.to_preserved_xlsx_bytes()
    assert not out.exists()
    assert wb.get_value("Sheet1", 2, 2) == 4
    assert sheet.get_cell(1, 5).value == 8
    # It is an ordinary workbook now: writes and evaluation still work.
    sheet.set_value(1, 1, 10)
    assert wb.evaluate_cell("Sheet1", 5, 2) == 50
    assert wb.close_preserving() is False


def test_close_preserving_releases_once_and_never_writes(tmp_path: Path):
    src = tmp_path / "in.xlsx"
    _simple(src)
    source = src.read_bytes()

    wb = fz.Workbook.open_preserving(src)
    wb.evaluate_all()
    wb.set_value("Sheet1", 1, 1, 3)
    assert wb.close_preserving() is True
    assert wb.close_preserving() is False
    assert src.read_bytes() == source
    assert wb.get_value("Sheet1", 1, 1) == 3


def test_the_context_manager_does_nothing_on_an_ordinary_workbook():
    with fz.Workbook() as wb:
        sheet = wb.sheet("S")
        sheet.set_value(1, 1, 2)
        sheet.set_formula(1, 2, "=A1*2")
    assert wb.has_preserving_sink is False
    assert wb.close_preserving() is False
    assert wb.evaluate_cell("S", 1, 2) == 4
    assert wb.preservation_status()["state"] == "none"
    with pytest.raises(RuntimeError, match="no source package attached"):
        wb.to_preserved_xlsx_bytes()
    with pytest.raises(RuntimeError, match="no source package"):
        wb.apply_preserving_edits([("S", 1, 1, 3)])
    with pytest.raises(RuntimeError, match="no source package"):
        wb.revert_preserving_cell("S", 1, 1)
    assert wb.get_value("S", 1, 1) == 2


# --- sources and options -----------------------------------------------------


def test_a_path_or_any_bytes_like_source_opens_the_same_workbook(tmp_path: Path):
    src = tmp_path / "in.xlsx"
    _simple(src)
    data = src.read_bytes()

    outputs = []
    for source in (
        str(src),
        src,
        data,
        bytearray(data),
        memoryview(data),
        memoryview(bytearray(data))[:],
    ):
        with fz.Workbook.open_preserving(
            source, deterministic_timestamp_utc=FIXED
        ) as wb:
            wb.evaluate_all()
            outputs.append(wb.to_preserved_xlsx_bytes()["bytes"])
    assert len(set(outputs)) == 1

    # The workbook keeps its own copy of a caller's buffer.
    buffer = bytearray(data)
    with fz.Workbook.open_preserving(buffer, deterministic_timestamp_utc=FIXED) as wb:
        buffer[:] = b"\0" * len(buffer)
        wb.evaluate_all()
        assert wb.to_preserved_xlsx_bytes()["bytes"] == outputs[0]


def test_a_source_that_cannot_be_opened_raises_without_a_workbook(tmp_path: Path):
    src = tmp_path / "in.xlsx"
    _simple(src)

    with pytest.raises(TypeError, match="source must be a path"):
        fz.Workbook.open_preserving(42)  # type: ignore[arg-type]
    with pytest.raises(FileNotFoundError):
        fz.Workbook.open_preserving(tmp_path / "missing.xlsx")
    with pytest.raises(OSError, match="open_preserving failed"):
        fz.Workbook.open_preserving(b"not a zip archive")
    with pytest.raises(ValueError, match="input size limit exceeded"):
        fz.Workbook.open_preserving(src.read_bytes(), limits={"maxInputBytes": 16})
    with pytest.raises(OSError):
        fz.Workbook.open_preserving(src, limits={"maxInputBytes": 16})
    with pytest.raises(ValueError, match="profile must be strict or workbook"):
        fz.Workbook.open_preserving(src, profile="lenient")
    with pytest.raises(ValueError, match="external_links"):
        fz.Workbook.open_preserving(src, external_links="refresh")
    with pytest.raises(TypeError):
        fz.Workbook.open_preserving(src, "strict")  # type: ignore[misc]


def test_the_result_is_the_one_shot_recalculation_of_the_same_source(tmp_path: Path):
    src, out, one_shot = (
        tmp_path / name for name in ("in.xlsx", "out.xlsx", "one.xlsx")
    )
    _statements(src)
    options = {
        "rng_seed": 7,
        "deterministic_timestamp_utc": FIXED,
        "deterministic_timezone": "+02:00",
        "profile": "workbook",
    }

    expected = fz.recalculate_xlsx_file(str(src), str(one_shot), **options)
    with fz.Workbook.open_preserving(src, **options) as wb:
        wb.evaluate_all()
        in_memory = wb.to_preserved_xlsx_bytes()
        again = wb.to_preserved_xlsx_bytes()
        saved = wb.save_preserving(out)

    assert saved == expected
    assert in_memory == again == saved
    assert out.read_bytes() == one_shot.read_bytes() == saved["bytes"]
    assert saved["seed"] == 7
    assert saved["clock"] == {
        "now": FIXED.astimezone(datetime.timezone(datetime.timedelta(hours=2))),
        "timezone": "+02:00",
        "fixed": True,
    }


def test_the_deterministic_clock_set_later_is_the_one_a_save_reports(tmp_path: Path):
    src = tmp_path / "in.xlsx"
    wb = openpyxl.Workbook()
    wb.active.title = "Sheet1"
    wb.active["A1"] = "=NOW()"
    wb.save(src)

    with fz.Workbook.open_preserving(src) as wb:
        wb.evaluate_all()
        assert wb.to_preserved_xlsx_bytes()["clock"]["fixed"] is False
        wb.set_deterministic_clock(FIXED)
        assert wb.has_preserving_sink is True
        assert wb.preservation_status()["state"] == "dirty"
        wb.evaluate_all()
        last = wb.preservation_status()["last_pass"]
        assert last is not None and last["clock_now_utc"] == FIXED
        result = wb.to_preserved_xlsx_bytes()
    assert result["clock"] == {"now": FIXED, "timezone": "UTC", "fixed": True}
    # NOW() reads as a serial number: 2024-01-02 03:04:05.
    assert wb.get_value("Sheet1", 1, 1) == pytest.approx(45293.127835648)


# --- the save needs a clean full pass ----------------------------------------


def test_a_save_is_refused_with_the_reason_until_a_full_pass_stands(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _simple(src)

    with fz.Workbook.open_preserving(src) as wb:
        status = wb.preservation_status()
        assert (status["state"], status["pass"], status["last_pass"]) == (
            "ingested",
            0,
            None,
        )
        with pytest.raises(RuntimeError, match=r"call evaluate_all\(\)"):
            wb.save_preserving(out)

        wb.evaluate_all()
        status = wb.preservation_status()
        assert (status["state"], status["pass"], status["save_blocked_by"]) == (
            "clean",
            1,
            None,
        )
        assert status["last_pass"] is not None
        assert status["last_pass"]["computed_vertices"] == 6
        assert status["last_pass"]["volatile_recomputed"] is False

        # An edit, then a partial evaluation: neither is a full pass.
        wb.set_value("Sheet1", 1, 1, 3)
        assert wb.preservation_status()["state"] == "dirty"
        assert wb.evaluate_cell("Sheet1", 1, 2) == 3
        assert wb.preservation_status()["state"] == "dirty"
        with pytest.raises(RuntimeError, match=r"call evaluate_all\(\)"):
            wb.to_preserved_xlsx_bytes()
        assert not out.exists()

        wb.evaluate_all()
        assert wb.preservation_status()["state"] == "clean"
        wb.save_preserving(out)

    assert openpyxl.load_workbook(out, data_only=True)["Sheet1"]["B5"].value == 15


def test_a_structural_call_releases_the_source_and_says_why(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _simple(src)

    with fz.Workbook.open_preserving(src) as wb:
        wb.evaluate_all()
        # An existing sheet's handle is not a structural change...
        wb.sheet("Sheet1")
        assert wb.has_preserving_sink is True
        # ...a new sheet is: the package's workbook part is not rewritten.
        wb.add_sheet("Scratch")
        assert wb.has_preserving_sink is False
        status = wb.preservation_status()
        assert status["state"] == "invalidated"
        assert status["save_blocked_by"] == 'sheet "Scratch" was added'
        with pytest.raises(RuntimeError, match='sheet "Scratch" was added'):
            wb.save_preserving(out)
        assert not out.exists()
        # The workbook itself keeps working, and can still be exported.
        wb.set_value("Scratch", 1, 1, 1)
        reloaded = fz.Workbook.from_bytes(wb.to_xlsx_bytes())
        assert reloaded.sheet_names == ["Sheet1", "Scratch"]


def test_what_a_preserving_workbook_refuses_leaves_it_usable(tmp_path: Path):
    src = tmp_path / "in.xlsx"
    _simple(src)

    with fz.Workbook.open_preserving(src) as wb:
        wb.evaluate_all()
        wb.set_value("Sheet1", 1, 1, 3)
        for refused in (wb.undo, wb.redo):
            with pytest.raises(RuntimeError, match="source-preserving workbook"):
                refused()
        for stepwise in (
            wb.begin_recalc,
            wb.recalc,
            lambda: asyncio.run(wb.evaluate_async()),
        ):
            # Twice: a refused admission must not leave a job reserved.
            for _ in range(2):
                with pytest.raises(fz.ExcelEvaluationError, match="call evaluate_all"):
                    stepwise()
        assert wb.has_active_recalc_job is False
        # None of them released the source or changed the edit.
        assert wb.has_preserving_sink is True
        assert wb.preservation_status()["edits"] == 1
        wb.evaluate_all()
        assert wb.get_value("Sheet1", 5, 2) == 15
        assert wb.to_preserved_xlsx_bytes()["summary"]["status"] == "success"

    # Once the source is released, a stepwise recalculation is admitted again.
    wb.set_value("Sheet1", 1, 1, 4)
    assert wb.recalc(None).status == "Finished"
    assert wb.get_value("Sheet1", 5, 2) == 20


# --- edits -------------------------------------------------------------------


def test_a_refused_cell_edit_raises_and_leaves_the_workbook_as_it_was(tmp_path: Path):
    src = tmp_path / "in.xlsx"
    _simple(src)

    with fz.Workbook.open_preserving(src, deterministic_timestamp_utc=FIXED) as wb:
        wb.evaluate_all()
        wb.set_value("Sheet1", 1, 1, 3)
        wb.evaluate_all()
        status = wb.preservation_status()
        before = wb.to_preserved_xlsx_bytes()["bytes"]

        refusals = [
            # A merged cell other than its top-left would be invisible.
            lambda: wb.set_value("Sheet1", 8, 2, 1),
            lambda: wb.sheet("Sheet1").set_value(8, 2, 1),
            # Formula edits are not available yet.
            lambda: wb.set_formula("Sheet1", 1, 4, "=A1"),
            # A non-finite number is an error value.
            lambda: wb.set_value("Sheet1", 1, 4, float("nan")),
            # Text XML cannot carry.
            lambda: wb.set_value("Sheet1", 1, 4, "bad\x01text"),
            # One refused cell refuses the batch, whichever setter carries it.
            lambda: wb.set_values("Sheet1", 7, 1, [[1, 2], [3, 4]]),
            lambda: wb.set_cells("Sheet1", [(1, 4, 9), (8, 2, 1)]),
            lambda: wb.apply_preserving_edits(
                [("Sheet1", 1, 4, 9), ("Sheet1", 8, 2, 1)]
            ),
            lambda: wb.apply_preserving_edits(
                [
                    ("Sheet1", 1, 4, 9),
                    {"sheet": "Sheet1", "row": 2, "col": 4, "formula": "=A1"},
                ]
            ),
            lambda: wb.apply_preserving_edits([("Missing", 1, 1, 1)]),
        ]
        for refused in refusals:
            with pytest.raises(RuntimeError, match="Unsupported feature"):
                refused()
            # Nothing moved: not the values, not the edit count, not the state.
            assert wb.get_value("Sheet1", 1, 4) == 7
            assert wb.get_value("Sheet1", 7, 1) is None
            assert wb.get_value("Sheet1", 8, 2) is None
            assert wb.get_formula("Sheet1", 1, 5) is not None
            assert wb.preservation_status() == status
            assert wb.has_preserving_sink is True

        # Still clean, so the save is the one from before the attempts.
        assert wb.to_preserved_xlsx_bytes()["bytes"] == before


def test_apply_preserving_edits_takes_tuples_lists_and_dicts(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    _simple(src)

    with fz.Workbook.open_preserving(src) as wb:
        wb.evaluate_all()
        assert wb.apply_preserving_edits([]) is None
        wb.apply_preserving_edits(
            iter(
                [
                    ("Sheet1", 1, 1, 4),
                    ["Sheet1", 10, 1, "  a note\n"],
                    {"sheet": "Sheet1", "row": 10, "col": 2, "value": True},
                    ("Sheet1", 10, 3, datetime.date(2024, 1, 2)),
                    ("Sheet1", 10, 4, fz.LiteralValue.number(2.5)),
                    # `None` clears: D1 goes, and E1 reads an empty cell.
                    ("Sheet1", 1, 4, None),
                    # The value the source already has is not an edit.
                    ("Sheet1", 8, 1, "merged"),
                ]
            )
        )
        assert wb.preservation_status()["edits"] == 6
        assert wb.preservation_status()["state"] == "dirty"
        wb.evaluate_all()
        assert wb.get_value("Sheet1", 5, 2) == 20
        assert wb.get_value("Sheet1", 1, 5) == 1
        wb.save_preserving(out)

    sheet = openpyxl.load_workbook(out, data_only=True)["Sheet1"]
    assert [sheet.cell(10, col).value for col in (1, 2, 3, 4)] == [
        "  a note\n",
        True,
        45293,
        2.5,
    ]
    assert sheet["A1"].value == 4 and sheet["A1"].number_format == "0.00"
    assert sheet["D1"].value is None and sheet["E1"].value == 1


def test_apply_preserving_edits_rejects_a_malformed_edit_before_any_change(
    tmp_path: Path,
):
    src = tmp_path / "in.xlsx"
    _simple(src)

    with fz.Workbook.open_preserving(src) as wb:
        wb.evaluate_all()
        good = ("Sheet1", 1, 1, 9)
        for bad, error in [
            (("Sheet1", 1, 1), TypeError),
            ("Sheet1!A1", TypeError),
            (("Sheet1", 0, 1, 1), ValueError),
            (("Sheet1", 1, 1, [1, 2]), ValueError),
            (("Sheet1", 1, 1, float("inf")), ValueError),
            ({"sheet": "Sheet1", "row": 1, "col": 1}, ValueError),
            (
                {"sheet": "Sheet1", "row": 1, "col": 1, "value": 1, "formula": "=1"},
                ValueError,
            ),
            ({"sheet": "Sheet1", "row": 1, "value": 1}, ValueError),
            (
                {"sheet": "Sheet1", "row": 1, "col": 1, "value": 1, "kind": "n"},
                ValueError,
            ),
        ]:
            with pytest.raises(error):
                wb.apply_preserving_edits([good, bad])
            assert wb.get_value("Sheet1", 1, 1) == 2
        with pytest.raises(TypeError):
            wb.apply_preserving_edits(5)  # type: ignore[arg-type]
        assert wb.preservation_status()["state"] == "clean"
        assert wb.preservation_status()["edits"] == 0


def test_revert_preserving_cell_gives_a_cell_back_its_source(tmp_path: Path):
    src = tmp_path / "in.xlsx"
    _simple(src)

    with fz.Workbook.open_preserving(src, deterministic_timestamp_utc=FIXED) as wb:
        wb.evaluate_all()
        untouched = wb.to_preserved_xlsx_bytes()["bytes"]
        formula = wb.get_formula("Sheet1", 3, 2)

        # A value over a formula, edited twice, is one edit.
        wb.set_value("Sheet1", 3, 2, 100)
        wb.set_value("Sheet1", 3, 2, 200)
        wb.set_value("Sheet1", 1, 1, 5)
        assert wb.preservation_status()["edits"] == 2
        assert wb.get_formula("Sheet1", 3, 2) is None
        wb.evaluate_all()
        assert wb.get_value("Sheet1", 3, 2) == 200

        assert wb.revert_preserving_cell("Sheet1", 3, 2) is True
        assert wb.revert_preserving_cell("Sheet1", 3, 2) is False
        assert wb.revert_preserving_cell("Sheet1", 1, 1) is True
        assert wb.revert_preserving_cell("Sheet1", 20, 20) is False
        with pytest.raises(ValueError, match="1-based"):
            wb.revert_preserving_cell("Sheet1", 0, 1)
        assert wb.preservation_status()["edits"] == 0
        assert wb.preservation_status()["state"] == "dirty"
        assert wb.get_formula("Sheet1", 3, 2) == formula

        wb.evaluate_all()
        assert wb.get_value("Sheet1", 3, 2) == 6
        # With every edit reverted the save is the one of the untouched source.
        assert wb.to_preserved_xlsx_bytes()["bytes"] == untouched


# --- evaluate_all_with_delta -------------------------------------------------


def test_evaluate_all_with_delta_reports_what_the_second_pass_changed(tmp_path: Path):
    src = tmp_path / "in.xlsx"
    _simple(src)

    with fz.Workbook.open_preserving(src) as wb:
        first = wb.evaluate_all_with_delta()
        assert wb.preservation_status()["state"] == "clean"
        assert first.result.computed_vertices == 6
        assert first.result.cycle_errors == 0
        assert first.result.elapsed_ms >= 0
        assert first.overflow_sheets == []
        assert _cells(first.changed) == {("Sheet1", row, 2) for row in range(1, 6)} | {
            ("Sheet1", 1, 5)
        }

        # Nothing pending: nothing computed, nothing changed.
        idle = wb.evaluate_all_with_delta()
        assert (idle.changed, idle.overflow_sheets) == ([], [])
        assert idle.result.computed_vertices == 0

        # One input changes: its five dependents, as one rectangle, and not E1.
        wb.set_value("Sheet1", 1, 1, 3)
        second = wb.evaluate_all_with_delta()
        assert second.changed == [("Sheet1", 1, 2, 5, 2)]
        assert second.overflow_sheets == []
        assert second.result.computed_vertices == 5
        last = wb.preservation_status()["last_pass"]
        assert last is not None
        assert (last["pass"], last["computed_vertices"]) == (3, 5)
        assert wb.preservation_status()["state"] == "clean"

        # The same value again changes nothing that is read.
        wb.set_value("Sheet1", 4, 1, "beside")
        wb.set_value("Sheet1", 1, 4, 8)
        third = wb.evaluate_all_with_delta()
        assert third.changed == [("Sheet1", 1, 5, 1, 5)]

        # Past the record cap the sheets are named instead.
        wb.set_value("Sheet1", 1, 1, 4)
        wb.set_value("Sheet1", 1, 4, 9)
        capped = wb.evaluate_all_with_delta(max_delta_records=1)
        assert capped.changed == []
        assert capped.overflow_sheets == ["Sheet1"]
        assert capped.result.computed_vertices == 6
        assert wb.get_value("Sheet1", 5, 2) == 20
        with pytest.raises(TypeError):
            wb.evaluate_all_with_delta(1)  # type: ignore[misc]


def test_evaluate_all_with_delta_works_on_an_ordinary_workbook():
    wb = fz.Workbook()
    data, other = wb.sheet("Data"), wb.sheet("Other")
    data.set_value(1, 1, 2)
    for row in range(1, 4):
        data.set_formula(row, 2, f"=$A$1*{row}")
    other.set_formula(1, 1, "=Data!B3+1")

    first = wb.evaluate_all_with_delta()
    assert _cells(first.changed) == {
        ("Data", 1, 2),
        ("Data", 2, 2),
        ("Data", 3, 2),
        ("Other", 1, 1),
    }
    assert first.result.computed_vertices == 4

    data.set_value(1, 1, 5)
    second = wb.evaluate_all_with_delta()
    assert second.changed == [("Data", 1, 2, 3, 2), ("Other", 1, 1, 1, 1)]
    assert wb.get_value("Other", 1, 1) == 16

    data.set_value(1, 1, 6)
    capped = wb.evaluate_all_with_delta(max_delta_records=0)
    assert capped.changed == []
    assert capped.overflow_sheets == ["Data", "Other"]
    assert wb.preservation_status()["state"] == "none"


# --- temporal egress ---------------------------------------------------------


def test_native_temporal_egress_is_refused_and_serial_keeps_the_source(tmp_path: Path):
    src, out = tmp_path / "in.xlsx", tmp_path / "out.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Sheet1"
    ws["A1"] = datetime.date(2024, 1, 2)
    ws["B1"] = "=A1+1"
    wb.save(src)

    with fz.Workbook.open_preserving(src) as wb:
        wb.evaluate_all()
        status = wb.preservation_status()
        assert wb.get_value("Sheet1", 1, 2) == 45294

        with pytest.raises(RuntimeError, match="native temporal egress"):
            wb.set_temporal_egress("native")
        assert wb.has_preserving_sink is True
        assert wb.preservation_status() == status
        assert wb.get_value("Sheet1", 1, 2) == 45294

        # "serial" is what the workbook already reads; it does not go through
        # the raw engine, so the source stays attached and the pass stands.
        wb.set_temporal_egress("serial")
        wb.set_temporal_egress("SERIAL")
        assert wb.has_preserving_sink is True
        assert wb.preservation_status() == status
        with pytest.raises(ValueError, match="'native' or 'serial'"):
            wb.set_temporal_egress("iso")
        wb.save_preserving(out)

    # The cache is a serial; the date cell kept the style that makes it a date.
    saved = openpyxl.load_workbook(out, data_only=True)["Sheet1"]
    assert saved["B1"].value == 45294
    assert saved["A1"].value == datetime.datetime(2024, 1, 2)
    # Released, it is an ordinary workbook and native egress is available.
    wb.set_temporal_egress("native")
    assert wb.get_value("Sheet1", 1, 1) == datetime.date(2024, 1, 2)
