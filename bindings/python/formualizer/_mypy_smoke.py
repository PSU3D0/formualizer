from __future__ import annotations

import datetime
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from . import (
    CellSnapshotReport,
    DependentsReport,
    EvaluationDelta,
    ExcelEvaluationError,
    FormualizerHostError,
    InspectionError,
    ParserError,
    PrecedentReport,
    PreservationStatus,
    RangePage,
    SheetPortConstraintError,
    SheetPortError,
    SheetPortManifestError,
    SheetPortSession,
    SheetPortWorkbookError,
    SourceRecalculateResult,
    TokenizerError,
    TraceGraph,
    Workbook,
    WriteRangeReport,
    load_workbook,
    load_workbook_bytes,
)
from .formualizer_py import Workbook as NativeWorkbook
from .sheetport import Input, Manifest, Output, column, range_of, table_of


def _ordinary_limits_smoke(path: str, data: bytes, manifest: str) -> None:
    limits = {"max_input_bytes": 1024, "max_entries": 100}
    load_workbook(path, load_limits=limits)
    load_workbook_bytes(data, load_limits=limits)
    Workbook.from_path(path, load_limits=limits)
    Workbook.load_path(path, load_limits=limits)
    NativeWorkbook.from_bytes(data, load_limits=limits)
    SheetPortSession.from_manifest_path(manifest, path, load_limits=limits)


def _preserving_smoke(path: str, data: bytes) -> PreservationStatus:
    sources = (path, Path(path), data, bytearray(data), memoryview(data))
    for source in sources:
        with Workbook.open_preserving(
            source,
            profile="workbook",
            rng_seed=7,
            limits={"maxInputBytes": 1024},
            calculation={"timezone": "utc"},
        ) as wb:
            delta: EvaluationDelta = wb.evaluate_all_with_delta(max_delta_records=8)
            rects: list[tuple[str, int, int, int, int]] = delta.changed
            sheets: list[str] = delta.overflow_sheets
            computed: int = delta.result.computed_vertices
            wb.apply_preserving_edits(
                [
                    ("S", 1, 1, 2.0),
                    ["S", 1, 2, "text"],
                    {"sheet": "S", "row": 1, "col": 3, "value": None},
                ]
            )
            reverted: bool = wb.revert_preserving_cell("S", 1, 1)
            attached: bool = wb.has_preserving_sink
            result: SourceRecalculateResult = wb.save_preserving(Path(path))
            payload: bytes = wb.to_preserved_xlsx_bytes()["bytes"]
            closed: bool = wb.close_preserving()
            del rects, sheets, computed, reverted, attached, result, payload, closed
    status = wb.preservation_status()
    last = status["last_pass"]
    if last is not None and status["state"] == "clean":
        passes: int = last["pass"] + status["pass"]
        del passes
    return status


def _builder_smoke(wb: Workbook) -> SheetPortSession:
    manifest = Manifest(
        "typed-example",
        ports=[
            Input("x", "Sheet1!A1", type="number"),
            Output("y", "Sheet1!A2", type="number"),
            Input("range", "Sheet1!B1:B2", schema=range_of("number")),
            Input(
                "table",
                "Sheet1!C1:D2",
                schema=table_of(columns=[column("sku", "string")]),
            ),
        ],
    )
    SheetPortSession(wb, manifest.to_dict())
    return SheetPortSession(wb, manifest)


_EXCEPTION_TYPES: tuple[type[Exception], ...] = (
    TokenizerError,
    ParserError,
    FormualizerHostError,
    ExcelEvaluationError,
    InspectionError,
    SheetPortError,
    SheetPortManifestError,
    SheetPortConstraintError,
    SheetPortWorkbookError,
)


def _mypy_api_smoke(wb: Workbook, session: SheetPortSession) -> Mapping[str, Any]:
    # The public package is a typing re-export facade, not a second nominal API.
    native_wb: NativeWorkbook = wb

    # Workbook changelog metadata setters
    wb.set_actor_id(None)
    wb.set_correlation_id("corr")
    wb.set_reason("unit-test")

    # SheetPort determinism knobs
    ts = datetime.datetime(2024, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc)
    out1 = session.evaluate_once(
        freeze_volatile=True,
        rng_seed=123,
        deterministic_timestamp_utc=ts,
        deterministic_timezone="utc",
    )
    out2 = session.evaluate_once(
        deterministic_timestamp_utc=ts,
        deterministic_timezone=0,
    )

    # Inspection reports retain precise generated types through nested accessors.
    snapshot: CellSnapshotReport = wb.inspect_cell("Sheet1!A1", include_values=False)
    precedents: PrecedentReport = wb.precedents("Sheet1!A1", max_links=2)
    dependents: DependentsReport = wb.dependents("Sheet1!A1", max_results=2)
    trace: TraceGraph = wb.trace(["Sheet1!A1"])
    page: RangePage = wb.range_page("Sheet1!A1:B2", expected_stamp=snapshot.stamp)
    node_address: str = trace.nodes["Sheet1!A1"].address

    # Bulk write surface and changelog introspection
    sheet = wb.sheet("Sheet1")
    r1: WriteRangeReport = wb.set_values("Sheet1", 1, 1, [[1.0, 2.0]])
    r2: WriteRangeReport = sheet.set_values(1, 1, [[1.0, 2.0]])
    r3: WriteRangeReport = wb.set_columns("Sheet1", 1, 1, {"a": [1.0]}, headers=True)
    r4: WriteRangeReport = sheet.set_columns(1, 1, [[1.0]], headers=False)
    r5: WriteRangeReport = wb.set_cells("Sheet1", [(1, 1, 1.0)])
    r6: WriteRangeReport = sheet.set_cells({(1, 1): 1.0})
    _cleared: bool = r1.history_cleared or r2.history_cleared or r3.history_cleared
    _coords: tuple[int, int, int, int] = (
        r4.start_row,
        r5.start_col,
        r6.end_row,
        r6.end_col,
    )
    _cl: bool = wb.changelog_enabled or wb.can_undo or wb.can_redo
    _ = (_cleared, _coords, _cl)

    # Return a value so mypy checks mapping types.
    return {
        "out1": out1,
        "out2": out2,
        "native_wb": native_wb,
        "snapshot": snapshot,
        "precedents": precedents,
        "dependents": dependents,
        "page": page,
        "node_address": node_address,
    }
