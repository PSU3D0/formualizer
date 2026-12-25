//! `IFS` evaluates as a chain of `IF`, but the workbook keeps and reports the user's `IFS(...)`.
use formualizer_workbook::{LiteralValue, Workbook, WorkbookConfig};

#[test]
fn get_formula_still_shows_ifs_after_a_filled_down_column_is_evaluated_and_lifted() {
    let mut config = WorkbookConfig::ephemeral();
    config.eval.family_execution = true;
    config.eval.family_lift = true;
    let mut book = Workbook::new_with_config(config);
    book.add_sheet("S").unwrap();
    for row in 1..=200u32 {
        book.set_value("S", row, 1, LiteralValue::Number(f64::from(row) - 100.0))
            .unwrap();
        book.set_formula(
            "S",
            row,
            2,
            &format!("=IFS(A{row}<-50,-2,A{row}<50,-1,TRUE,9)"),
        )
        .unwrap();
    }
    book.evaluate_all().unwrap();
    for (row, expected) in [(1u32, -2.0), (100, -1.0), (200, 9.0)] {
        assert_eq!(
            book.get_value("S", row, 2),
            Some(LiteralValue::Number(expected)),
            "row {row}"
        );
        let text = book.get_formula("S", row, 2).unwrap();
        assert!(text.starts_with("=IFS("), "row {row}: {text}");
        assert!(
            !text.contains("#N/A") && !text.contains("NA()"),
            "row {row}: {text}"
        );
        assert_eq!(text.matches("IF").count(), 1, "row {row}: {text}");
    }
}
