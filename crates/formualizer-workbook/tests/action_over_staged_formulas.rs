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

fn logged_book() -> Workbook {
    let mut wb = Workbook::new_with_config(WorkbookConfig::interactive().with_changelog(true));
    wb.add_sheet("S").unwrap();
    wb.begin_action("formula");
    wb.set_formula("S", 1, 1, "=2*3").unwrap();
    wb.end_action();
    assert!(wb.has_staged_formulas());
    wb
}

fn undo_original(wb: &mut Workbook) {
    assert_eq!(wb.get_formula("S", 1, 1).as_deref(), Some("=2 * 3"));
    wb.undo().unwrap();
    assert_eq!(wb.get_formula("S", 1, 1), None);
    assert!(matches!(
        wb.get_value("S", 1, 1),
        None | Some(LiteralValue::Empty)
    ));
    wb.redo().unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value("S", 1, 1), Some(LiteralValue::Number(6.)));
}

#[test]
fn undo_formula_after_unrelated_action() {
    let mut wb = logged_book();
    wb.action("other", |a| a.set_value("S", 2, 2, LiteralValue::Int(1)))
        .unwrap();
    wb.undo().unwrap();
    assert!(wb.has_staged_formulas());
    wb.evaluate_all().unwrap();
    undo_original(&mut wb);
}

#[test]
fn undo_formula_after_rolled_back_overwrite() {
    let mut wb = logged_book();
    let result: Result<(), _> = wb.action("overwrite", |a| {
        a.set_value("S", 1, 1, LiteralValue::Int(1))?;
        Err(formualizer_workbook::IoError::Unsupported {
            feature: "test".into(),
            context: "rollback".into(),
        })
    });
    assert!(result.is_err());
    undo_original(&mut wb);
}

#[test]
fn consecutive_redos_supersede_staged_text() {
    for formula in [false, true] {
        let mut wb = logged_book();
        wb.action("overwrite", |a| {
            if formula {
                a.set_formula("S", 1, 1, "=7*3")
            } else {
                a.set_value("S", 1, 1, LiteralValue::Number(21.))
            }
        })
        .unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(wb.get_value("S", 1, 1), Some(LiteralValue::Number(21.)));
        wb.undo().unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(wb.get_value("S", 1, 1), Some(LiteralValue::Number(6.)));
        wb.undo().unwrap();
        assert!(matches!(
            wb.get_value("S", 1, 1),
            None | Some(LiteralValue::Empty)
        ));
        wb.redo().unwrap();
        wb.redo().unwrap();
        assert!(!wb.has_staged_formulas());
        assert_eq!(
            wb.get_formula("S", 1, 1).as_deref(),
            formula.then_some("=7 * 3")
        );
        wb.evaluate_all().unwrap();
        assert_eq!(wb.get_value("S", 1, 1), Some(LiteralValue::Number(21.)));
    }
}

#[test]
fn strict_action_leaves_unrelated_invalid_text_staged() {
    let mut config = WorkbookConfig::interactive().with_changelog(true);
    config.eval.formula_parse_policy = formualizer_eval::engine::FormulaParsePolicy::Strict;
    let mut wb = Workbook::new_with_config(config);
    wb.add_sheet("S").unwrap();
    wb.add_sheet("Other").unwrap();
    wb.set_formula("S", 1, 1, "=2*3").unwrap();
    wb.set_formula("Other", 1, 1, "=SUM(").unwrap();
    wb.action("overwrite", |a| {
        a.set_value("S", 1, 1, LiteralValue::Number(21.))
    })
    .unwrap();
    assert_eq!(wb.get_value("S", 1, 1), Some(LiteralValue::Number(21.)));
    assert_eq!(wb.get_formula("Other", 1, 1).as_deref(), Some("=SUM("));
    assert!(wb.has_staged_formulas());
}
