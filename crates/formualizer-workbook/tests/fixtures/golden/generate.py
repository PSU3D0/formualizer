#!/usr/bin/env python3
"""Regenerate the golden workbooks used by tests/golden_xlsx.rs (stdlib only).

Each workbook is a small stand-in for a real-world model: a monthly timeline across
the columns, one row per unit, and formulas copied down or across, the way
property or project cash-flow models are built. Sheets and labels are generic.

Every formula cell is stored with a cached value that is computed here, in plain
Python, independently of the engine. The test removes those values before loading,
recalculates, and compares. `--rows N` scales a workbook up for timing; the
committed files use the default size.

    python3 generate.py                 # rewrite all workbooks next to this script
    python3 generate.py --only NAME --rows 20000 --out /tmp/bench
"""
import argparse
import importlib.util
import json
import pathlib

import xlsxmini as x

HERE = pathlib.Path(__file__).resolve().parent


def fixtures():
    """Every `gen_<name>.py` next to this script exposes `build(rows=...)`."""
    for path in sorted(HERE.glob("gen_*.py")):
        spec = importlib.util.spec_from_file_location(path.stem, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        yield path.stem[len("gen_"):], module


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only")
    ap.add_argument("--rows", type=int)
    ap.add_argument("--out", type=pathlib.Path, default=HERE)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for name, module in fixtures():
        if args.only and args.only != name:
            continue
        built = module.build(rows=args.rows) if args.rows else module.build()
        # `build` returns the sheets, or (sheets, steps) when the workbook also ships edits
        # to apply and check (see tests/golden_xlsx.rs).
        sheets, steps = built if isinstance(built, tuple) else (built, None)
        x.write(args.out / f"{name}.xlsx", sheets, getattr(module, "NAMES", ()))
        print("wrote", args.out / f"{name}.xlsx")
        steps_path = args.out / f"{name}.steps.json"
        if steps:
            steps_path.write_text(json.dumps({"steps": steps}, indent=1) + "\n")
            print("wrote", steps_path)
        elif steps_path.exists():
            steps_path.unlink()


if __name__ == "__main__":
    main()
