//! A value or formula written by `Workbook::action` over a cell whose formula
//! is still staged as text (deferred graph building) replaces that formula,
//! as `Workbook::set_value` does outside an action: the next evaluation does
//! not reinstall the staged formula over the write.

use formualizer_common::LiteralValue;
use formualizer_workbook::{Workbook, WorkbookConfig};

fn staged_book() -> Workbook {
    let mut wb = Workbook::new_with_config(WorkbookConfig::interactive());
    wb.add_sheet("S").unwrap();
    wb.set_value("S", 1, 1, LiteralValue::Number(3.0)).unwrap();
    wb.set_formula("S", 1, 2, "A1*2").unwrap();
    wb.set_formula("S", 1, 3, "B1+1").unwrap();
    assert!(wb.has_staged_formulas(), "the formulas are staged");
    wb
}

#[test]
fn an_action_value_write_replaces_a_staged_formula() {
    let mut wb = staged_book();
    wb.action("override", |a| {
        a.set_value("S", 1, 2, LiteralValue::Number(100.0))
    })
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("S", 1, 2), Some(LiteralValue::Number(100.0)));
    assert_eq!(wb.get_value("S", 1, 3), Some(LiteralValue::Number(101.0)));
}

#[test]
fn an_action_formula_write_replaces_a_staged_formula() {
    let mut wb = staged_book();
    wb.action("rewrite", |a| a.set_formula("S", 1, 2, "A1*10"))
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("S", 1, 2), Some(LiteralValue::Number(30.0)));
    assert_eq!(wb.get_value("S", 1, 3), Some(LiteralValue::Number(31.0)));
}

#[test]
fn a_failed_action_keeps_the_staged_formula() {
    let mut wb = staged_book();
    let result: Result<(), _> = wb.action("fails", |a| {
        a.set_value("S", 1, 2, LiteralValue::Number(100.0))?;
        Err(formualizer_workbook::IoError::Unsupported {
            feature: "test".into(),
            context: "rollback".into(),
        })
    });
    assert!(result.is_err());
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("S", 1, 2), Some(LiteralValue::Number(6.0)));
    assert_eq!(wb.get_value("S", 1, 3), Some(LiteralValue::Number(7.0)));
}
