//! The reported cases of #904, #905, #906 and #907 through the workbook API,
//! with and without edit history.

use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_workbook::{Workbook, WorkbookConfig};

const S: &str = "Sheet1";

fn books() -> Vec<Workbook> {
    vec![
        Workbook::new_with_config(WorkbookConfig::ephemeral()),
        Workbook::new_with_config(WorkbookConfig::ephemeral().with_changelog(true)),
        Workbook::new_with_config(WorkbookConfig::interactive()),
    ]
}

fn number(wb: &Workbook, row: u32, col: u32) -> Option<f64> {
    match wb.get_value(S, row, col) {
        Some(LiteralValue::Number(n)) => Some(n),
        Some(LiteralValue::Int(n)) => Some(n as f64),
        None | Some(LiteralValue::Empty) => None,
        other => panic!("R{row}C{col}: {other:?}"),
    }
}

fn delta(wb: &mut Workbook) -> Vec<(u32, u32)> {
    let (_, delta) = wb.engine_mut().evaluate_all_with_delta().unwrap();
    let mut cells: Vec<_> = delta
        .changed_cells
        .iter()
        .map(|c| (c.row0() + 1, c.col0() + 1))
        .collect();
    cells.sort_unstable();
    cells
}

#[test]
fn spills_that_block_each_other_do_not_fail_the_workbook() {
    for mut wb in books() {
        wb.set_formula(S, 4, 1, "=SEQUENCE(2,2)").unwrap();
        wb.set_formula(S, 5, 1, "=A2:B4*2").unwrap();
        wb.evaluate_all().unwrap();
        assert!(matches!(
            wb.get_value(S, 4, 1),
            Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Spill
        ));
    }
}

#[test]
fn a_whole_column_reads_a_spill_of_a_spill() {
    for mut wb in books() {
        wb.set_value(S, 2, 2, LiteralValue::Int(4)).unwrap();
        wb.set_formula(S, 8, 1, "=SEQUENCE(2,2)").unwrap();
        wb.set_formula(S, 12, 1, "=UNIQUE(A7:B9)").unwrap();
        wb.set_formula(S, 7, 6, "=COUNTA(B:B)").unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(number(&wb, 7, 6), Some(6.0));
    }
}

#[test]
fn a_replaced_anchor_reads_its_old_spill_as_empty() {
    for mut wb in books() {
        wb.set_formula(S, 1, 1, "=SEQUENCE(3)").unwrap();
        wb.evaluate_all().unwrap();
        wb.set_formula(S, 1, 1, "=A3").unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(number(&wb, 1, 1), Some(0.0));
        assert_eq!(number(&wb, 3, 1), None);
    }
}

#[test]
fn the_delta_holds_the_cells_of_a_removed_spill() {
    for mut wb in books() {
        wb.set_formula(S, 1, 1, "=SEQUENCE(3)").unwrap();
        wb.evaluate_all().unwrap();
        wb.set_value(S, 1, 1, LiteralValue::Empty).unwrap();
        assert_eq!(delta(&mut wb), vec![(2, 1), (3, 1)]);
        assert_eq!(delta(&mut wb), vec![]);
    }
}

#[test]
fn undo_restores_a_spill_whose_anchor_was_replaced_or_cleared() {
    for edit in ["=A3", ""] {
        let mut wb = Workbook::new_with_config(WorkbookConfig::interactive().with_changelog(true));
        wb.set_formula(S, 1, 1, "=SEQUENCE(3)").unwrap();
        wb.evaluate_all().unwrap();
        if edit.is_empty() {
            wb.set_value(S, 1, 1, LiteralValue::Empty).unwrap();
        } else {
            wb.set_formula(S, 1, 1, edit).unwrap();
        }
        wb.evaluate_all().unwrap();
        assert_eq!(number(&wb, 3, 1), None, "{edit}");
        wb.undo().unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(number(&wb, 1, 1), Some(1.0), "{edit}");
        assert_eq!(number(&wb, 3, 1), Some(3.0), "{edit}");
        wb.redo().unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(number(&wb, 3, 1), None, "{edit} redo");
    }
}
