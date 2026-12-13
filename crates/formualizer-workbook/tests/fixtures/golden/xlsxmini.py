"""Minimal XLSX writer (stdlib only) for golden fixtures.

Writes what Excel writes and what openpyxl cannot: shared formulas
(`t="shared"` master + followers), array formulas, and a cached `<v>` for every
formula cell.  Cached values are supplied by the caller, computed independently
of the engine under test.
"""
import re
import zipfile
from xml.sax.saxutils import escape

EPOCH = (2024, 1, 2, 3, 4, 5)


def col_letters(c):
    s = ""
    while c:
        c, r = divmod(c - 1, 26)
        s = chr(65 + r) + s
    return s


def addr(r, c):
    return f"{col_letters(c)}{r}"


class Err(str):
    """A cached error value such as Err('#N/A')."""


class Sheet:
    def __init__(self, name):
        self.name = name
        self.cells = {}  # (row, col) -> dict
        self.widths = {}

    def value(self, r, c, v):
        self.cells[(r, c)] = {"v": v}

    def formula(self, r, c, text, cached, array=None, dynamic=False):
        """Ordinary (or single-cell array) formula with its cached value.

        `dynamic=True` marks an array formula as a dynamic-array (spilling) anchor, the way
        Excel 365 saves it: `cm="1"` pointing at the XLDAPR cell metadata. Its spilled
        children are written by the caller as plain cached values.
        """
        self.cells[(r, c)] = {"f": text.lstrip("="), "v": cached, "array": array, "dynamic": dynamic}

    def shared(self, r0, c0, r1, c1, master_text, cached):
        """Shared formula over the rectangle; `cached(r, c)` gives each value.

        The master (top-left cell) carries the text; followers carry only the
        shared index, exactly like Excel's output.
        """
        si = len(getattr(self, "_si", []))
        self._si = getattr(self, "_si", []) + [None]
        ref = f"{addr(r0, c0)}:{addr(r1, c1)}"
        for r in range(r0, r1 + 1):
            for c in range(c0, c1 + 1):
                cell = {"v": cached(r, c), "si": si}
                if (r, c) == (r0, c0):
                    cell.update(f=master_text.lstrip("="), ref=ref)
                self.cells[(r, c)] = cell


def _cell_xml(r, c, cell, sst):
    a = addr(r, c)
    v = cell["v"]
    t = ""
    body = ""
    if isinstance(v, bool):
        t, vv = ' t="b"', "1" if v else "0"
    elif isinstance(v, Err):
        t, vv = ' t="e"', escape(str(v))
    elif isinstance(v, str):
        if "f" in cell or "si" in cell:
            t, vv = ' t="str"', escape(v)
        else:
            t, vv = ' t="s"', str(sst.setdefault(v, len(sst)))
    elif v is None:
        t, vv = "", None
    else:
        vv = repr(float(v)) if not float(v).is_integer() else str(int(v))
    f = ""
    if "si" in cell:
        if "f" in cell:
            f = f'<f t="shared" ref="{cell["ref"]}" si="{cell["si"]}">{escape(cell["f"])}</f>'
        else:
            f = f'<f t="shared" si="{cell["si"]}"/>'
    elif "f" in cell:
        if cell.get("array"):
            f = f'<f t="array" ref="{cell["array"]}">{escape(cell["f"])}</f>'
        else:
            f = f"<f>{escape(cell['f'])}</f>"
    vx = "" if vv is None else f"<v>{vv}</v>"
    # Optional: `s` (style index, written right after `r` as Excel does) and
    # `implicit` (no `r`: the cell follows the previous one in its row).
    head = ("" if cell.get("implicit") else f' r="{a}"') + ("" if cell.get("s") is None else f' s="{cell["s"]}"')
    if not (f or vx) and "s" in cell:
        return f"<c{head}/>"
    cm = ' cm="1"' if cell.get("dynamic") else ""
    return f"<c{head}{cm}{t}>{f}{vx}</c>"


# Cell metadata block 1 = dynamic array (what Excel 365 writes to xl/metadata.xml).
DYNAMIC_METADATA = (
    '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
    '<metadata xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
    ' xmlns:xda="http://schemas.microsoft.com/office/spreadsheetml/2017/dynamicarray">'
    '<metadataTypes count="1"><metadataType name="XLDAPR" minSupportedVersion="120000" copy="1"'
    ' pasteAll="1" pasteValues="1" merge="1" splitFirst="1" rowColShift="1" clearFormats="1"'
    ' clearComments="1" assign="1" coerce="1" cellMeta="1"/></metadataTypes>'
    '<futureMetadata name="XLDAPR" count="1"><bk><extLst><ext uri="{bdbb8cdc-fa1e-496e-a857-3c3f30c029c3}">'
    '<xda:dynamicArrayProperties fDynamic="1" fCollapsed="0"/></ext></extLst></bk></futureMetadata>'
    '<cellMetadata count="1"><bk><rc t="1" v="0"/></bk></cellMetadata></metadata>'
)


def write(path, sheets, defined_names=()):
    sst = {}
    dynamic = any(cell.get("dynamic") for sh in sheets for cell in sh.cells.values())
    sheet_xml = []
    for sh in sheets:
        rows = {}
        for (r, c), cell in sh.cells.items():
            rows.setdefault(r, []).append((c, cell))
        out = []
        for r in sorted(rows):
            cs = "".join(_cell_xml(r, c, cell, sst) for c, cell in sorted(rows[r], key=lambda x: x[0]))
            out.append(f'<row r="{r}">{cs}</row>')
        sheet_xml.append(
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            f'<sheetData>{"".join(out)}</sheetData></worksheet>'
        )
    ns = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
    rns = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    wb_sheets = "".join(
        f'<sheet name="{escape(s.name)}" sheetId="{i}" r:id="rId{i}"/>' for i, s in enumerate(sheets, 1)
    )
    names = "".join(f'<definedName name="{n}">{escape(ref)}</definedName>' for n, ref in defined_names)
    names = f"<definedNames>{names}</definedNames>" if names else ""
    parts = {
        "[Content_Types].xml": (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            + "".join(
                f'<Override PartName="/xl/worksheets/sheet{i}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
                for i in range(1, len(sheets) + 1)
            )
            + '<Override PartName="/xl/sharedStrings.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>'
            '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
            "</Types>"
        ),
        "_rels/.rels": (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            "</Relationships>"
        ),
        "xl/workbook.xml": (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            f'<workbook {ns} xmlns:r="{rns}"><sheets>{wb_sheets}</sheets>{names}<calcPr calcId="191029"/></workbook>'
        ),
        "xl/_rels/workbook.xml.rels": (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            + "".join(
                f'<Relationship Id="rId{i}" Type="{rns}/worksheet" Target="worksheets/sheet{i}.xml"/>'
                for i in range(1, len(sheets) + 1)
            )
            + f'<Relationship Id="rId{len(sheets) + 1}" Type="{rns}/sharedStrings" Target="sharedStrings.xml"/>'
            f'<Relationship Id="rId{len(sheets) + 2}" Type="{rns}/styles" Target="styles.xml"/>'
            + (
                f'<Relationship Id="rId{len(sheets) + 3}" Type="{rns}/sheetMetadata" Target="metadata.xml"/>'
                if dynamic
                else ""
            )
            + "</Relationships>"
        ),
        "xl/styles.xml": (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            f'<styleSheet {ns}><fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>'
            '<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>'
            '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
            '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
            '<cellXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/></cellXfs></styleSheet>'
        ),
    }
    for i, x in enumerate(sheet_xml, 1):
        parts[f"xl/worksheets/sheet{i}.xml"] = x
    strings = sorted(sst, key=sst.get)
    parts["xl/sharedStrings.xml"] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        f'<sst {ns} count="{len(strings)}" uniqueCount="{len(strings)}">'
        + "".join(f'<si><t xml:space="preserve">{escape(s)}</t></si>' for s in strings)
        + "</sst>"
    )
    if dynamic:
        parts["xl/metadata.xml"] = DYNAMIC_METADATA
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name, body in parts.items():
            zi = zipfile.ZipInfo(name, EPOCH)  # fixed timestamp: reproducible bytes
            zi.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(zi, body)
