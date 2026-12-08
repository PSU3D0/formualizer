//! The golden workbook's cached values were computed outside formualizer, so a
//! correct recalculation changes none of them. Runs under whichever allocator
//! the binary was built with (`--features mimalloc` or the default).
use serde_json::Value;
use std::process::Command;

#[test]
fn golden_workbook_recalculates_without_changing_any_cached_value() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("in.xlsx");
    std::fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/shared_ranges_golden.xlsx"
        ),
        &path,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_formualizer"))
        .args(["recalc", path.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(output.status.code(), Some(0), "{report}");
    assert_eq!(report["schema"], "formualizer.recalc/1");
    assert_eq!(report["cache_cells_changed"], 0, "{report}");
    assert_eq!(report["error_cells"], 0, "{report}");
    assert!(report["formula_cells"].as_u64().unwrap() > 0);
}
