//! The golden workbook's cached values were computed outside formualizer, so a
//! correct recalculation changes none of them. Runs under whichever allocator
//! the binary was built with (`--features mimalloc` or the default).
use serde_json::Value;
use std::process::Command;

#[test]
fn golden_workbook_recalculates_without_changing_any_cached_value() {
    let output = Command::new(env!("CARGO_BIN_EXE_formualizer"))
        .args([
            "recalc",
            "tests/fixtures/shared_ranges_golden.xlsx",
            "--check",
            "--json",
        ])
        .output()
        .unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(output.status.code(), Some(0), "{report}");
    assert_eq!(report["schema"], "formualizer.recalc/1");
    assert_eq!(report["status"], "current", "{report}");
    assert_eq!(report["cache_cells_changed"], 0, "{report}");
    assert_eq!(report["error_cells"], 0, "{report}");
    // Three summary formulas, 46 timeline formulas and 96 rows of five formulas.
    assert_eq!(report["formula_cells"], 3 + 46 + 96 * 5, "{report}");
}
