use anyhow::Result;
use formualizer_common::LiteralValue;
use formualizer_testkit::write_workbook;
use formualizer_workbook::Workbook;

use super::common::{
    completed_cycles, detect_nonempty_rows, fixture_path, has_evaluated_formulas, numeric,
};
use super::{
    EditPlan, FixtureMetadata, ScenarioBuildCtx, ScenarioFixture, ScenarioInvariant, ScenarioPhase,
    ScenarioScale,
};

pub(super) fn rows(scale: ScenarioScale) -> u32 {
    match scale {
        ScenarioScale::Small => 1_000,
        ScenarioScale::Medium => 10_000,
        ScenarioScale::Large => 50_000,
    }
}

pub(super) fn vlookup(row: u32, lookup_rows: u32) -> String {
    format!("=VLOOKUP(A{row}, Lookup!$A$1:$B${lookup_rows}, 2, FALSE)")
}

pub(super) fn fixture(
    ctx: &ScenarioBuildCtx,
    id: &str,
    lookup_rows: u32,
    formula: impl Fn(u32, u32) -> String,
) -> ScenarioFixture {
    let rows = rows(ctx.scale);
    let path = fixture_path(ctx, id);
    write_workbook(&path, |book| {
        book.new_sheet("Lookup").expect("Lookup sheet");
        let lookup = book.get_sheet_by_name_mut("Lookup").expect("Lookup exists");
        for lr in 1..=lookup_rows {
            lookup.get_cell_mut((1, lr)).set_value_number(lr as f64);
            lookup
                .get_cell_mut((2, lr))
                .set_value_number(lookup_value(lr as f64));
        }

        let sheet = book.get_sheet_by_name_mut("Sheet1").expect("Sheet1 exists");
        for r in 1..=rows {
            sheet
                .get_cell_mut((1, r))
                .set_value_number(initial_key(r, lookup_rows));
            sheet
                .get_cell_mut((2, r))
                .set_formula(formula(r, lookup_rows));
        }
    });
    ScenarioFixture {
        path,
        metadata: FixtureMetadata {
            rows,
            cols: 2,
            sheets: 2,
            formula_cells: rows,
            value_cells: rows + lookup_rows.saturating_mul(2),
            has_named_ranges: false,
            has_tables: false,
        },
    }
}

pub(super) fn edit_plan<const LOOKUP_ROWS: u32>() -> EditPlan {
    EditPlan {
        cycles: 5,
        apply: apply_edit::<LOOKUP_ROWS>,
    }
}

pub(super) fn invariants(
    rows: u32,
    lookup_rows: u32,
    phase: ScenarioPhase,
) -> Vec<ScenarioInvariant> {
    let mut invariants = vec![ScenarioInvariant::NoErrorCells {
        sheet: "Sheet1".to_string(),
    }];
    if has_evaluated_formulas(phase) {
        let cycles = completed_cycles(phase);
        invariants.reserve(rows as usize);
        for row in 1..=rows {
            let key = key_at(row, rows, cycles, lookup_rows);
            if (1.0..=lookup_rows as f64).contains(&key) {
                invariants.push(ScenarioInvariant::CellEquals {
                    sheet: "Sheet1".to_string(),
                    row,
                    col: 2,
                    expected: numeric(lookup_value(key)),
                });
            }
        }
    }
    invariants
}

fn apply_edit<const LOOKUP_ROWS: u32>(
    wb: &mut Workbook,
    cycle: usize,
) -> Result<&'static str, anyhow::Error> {
    let rows = detect_nonempty_rows(wb, "Sheet1", 1) as usize;
    let row = ((cycle * 37) % rows) as u32 + 1;
    wb.set_value(
        "Sheet1",
        row,
        1,
        LiteralValue::Number(edited_key(cycle, LOOKUP_ROWS)),
    )?;
    Ok("lookup_key")
}

fn initial_key(row: u32, lookup_rows: u32) -> f64 {
    ((row - 1) % lookup_rows + 1) as f64
}

fn edited_key(cycle: usize, lookup_rows: u32) -> f64 {
    ((cycle as u32 * 113 + 1) % lookup_rows + 1) as f64
}

fn key_at(row: u32, rows: u32, completed_cycles: usize, lookup_rows: u32) -> f64 {
    let mut key = initial_key(row, lookup_rows);
    for cycle in 0..completed_cycles {
        let edit_row = ((cycle * 37) % rows as usize) as u32 + 1;
        if row == edit_row {
            key = edited_key(cycle, lookup_rows);
        }
    }
    key
}

fn lookup_value(key: f64) -> f64 {
    key * 10.0 + 5.0
}
