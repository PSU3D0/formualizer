use formualizer_workbook::{LiteralValue, Workbook, WorkbookConfig};

#[test]
fn dynamic_if_guard_uses_the_same_text_equality_as_its_predicate() {
    let mut config = WorkbookConfig::ephemeral();
    config.eval.family_execution = true;
    config.eval.family_lift = true;
    let mut book = Workbook::new_with_config(config);
    let sheet = "Data";
    book.add_sheet(sheet).unwrap();
    for row in 1..=128 {
        let text = if row % 2 == 1 { "\u{ad}" } else { "\u{feff}" };
        book.set_value(sheet, row, 1, LiteralValue::Text(text.into()))
            .unwrap();
        book.set_value(sheet, row, 2, LiteralValue::Number(7.0))
            .unwrap();
        book.set_formula(sheet, row, 3, &format!(r#"=A{row}="""#))
            .unwrap();
        book.set_formula(
            sheet,
            row,
            4,
            &format!(r#"=IF(A{row}<>"",1,OFFSET(B{row},0,0))"#),
        )
        .unwrap();
    }
    book.evaluate_all().unwrap();
    for row in 1..=128 {
        assert_eq!(
            book.get_value(sheet, row, 3),
            Some(LiteralValue::Boolean(true))
        );
        assert_eq!(
            book.get_value(sheet, row, 4),
            Some(LiteralValue::Number(7.0))
        );
    }
    book.set_value(sheet, 1, 2, LiteralValue::Number(9.0))
        .unwrap();
    book.evaluate_all().unwrap();
    assert_eq!(book.get_value(sheet, 1, 4), Some(LiteralValue::Number(9.0)));
}

#[test]
fn resuming_after_builtin_override_drops_cached_guard_plans() {
    use formualizer_eval::engine::{EvaluationStop, StepPhase};
    use formualizer_workbook::CustomFnOptions;
    use std::{sync::Arc, time::Duration};

    let mut config = WorkbookConfig::ephemeral();
    config.eval.family_execution = true;
    config.eval.family_lift = true;
    let mut book = Workbook::new_with_config(config);
    let sheet = "Sheet1";
    for row in 1..=128 {
        book.set_value(sheet, row, 1, LiteralValue::Text(String::new()))
            .unwrap();
        book.set_formula(
            sheet,
            row,
            2,
            &format!(r#"=IF(A{row}="",7,OFFSET(A{row},0,0))"#),
        )
        .unwrap();
        book.set_formula(sheet, row, 3, &format!("=B{row}+1"))
            .unwrap();
    }
    book.prepare_graph_all().unwrap();
    book.begin_recalc(Default::default()).unwrap();
    for _ in 0..32 {
        let step = book
            .step_recalc(EvaluationStop::after(Duration::ZERO))
            .unwrap();
        assert_ne!(step.phase, StepPhase::Finished);
        if book.get_value(sheet, 1, 2) == Some(LiteralValue::Number(7.0)) {
            break;
        }
    }
    assert_eq!(book.get_value(sheet, 1, 2), Some(LiteralValue::Number(7.0)));
    book.register_custom_function(
        "IF",
        CustomFnOptions {
            allow_override_builtin: true,
            ..Default::default()
        },
        Arc::new(|_: &[LiteralValue]| Ok(LiteralValue::Number(42.0))),
    )
    .unwrap();
    book.set_value(sheet, 1, 1, LiteralValue::Text(String::new()))
        .unwrap();
    let step = book.step_recalc(EvaluationStop::none()).unwrap();
    assert_eq!(step.phase, StepPhase::Finished);
    assert_eq!(
        book.get_value(sheet, 1, 2),
        Some(LiteralValue::Number(42.0))
    );
    assert_eq!(
        book.get_value(sheet, 1, 3),
        Some(LiteralValue::Number(43.0))
    );
}

#[test]
fn isnumber_propagates_cancellation_from_a_computed_array() {
    use formualizer_common::{ExcelError, ExcelErrorKind};
    use std::sync::Arc;

    let mut book = Workbook::new_with_config(WorkbookConfig::ephemeral());
    book.register_custom_function(
        "TESTARR",
        Default::default(),
        Arc::new(|_: &[LiteralValue]| {
            Ok(LiteralValue::Array(vec![vec![
                LiteralValue::Number(1.0),
                LiteralValue::Error(ExcelError::new(ExcelErrorKind::Cancelled)),
            ]]))
        }),
    )
    .unwrap();
    book.set_formula("Sheet1", 1, 1, "=COUNT(ISNUMBER(TESTARR()))")
        .unwrap();
    book.evaluate_all().unwrap();
    assert!(matches!(
        book.get_value("Sheet1", 1, 1),
        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Cancelled
    ));
}
