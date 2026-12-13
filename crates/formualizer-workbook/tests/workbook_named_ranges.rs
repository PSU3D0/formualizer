use formualizer_common::{LiteralValue, RangeAddress, error::ExcelErrorKind};
use formualizer_workbook::{Workbook, traits::NamedRangeScope};

#[test]
fn workbook_named_range_crud() {
    let mut workbook = Workbook::new();
    workbook.add_sheet("Sheet1").unwrap();

    workbook
        .set_value("Sheet1", 1, 1, LiteralValue::Number(10.0))
        .expect("set seed value");

    let addr = RangeAddress::new("Sheet1", 1, 1, 1, 1).expect("address");
    workbook
        .define_named_range("Input", &addr, NamedRangeScope::Workbook)
        .expect("define named range");

    workbook
        .set_formula("Sheet1", 1, 2, "=Input*2")
        .expect("set formula");

    let initial = workbook.evaluate_cell("Sheet1", 1, 2).expect("evaluate");
    assert!(
        matches!(initial, LiteralValue::Number(n) if (n - 20.0).abs() < 1e-9),
        "expected 20, got {initial:?}"
    );

    workbook
        .set_value("Sheet1", 2, 1, LiteralValue::Number(25.0))
        .expect("set new input");
    let addr2 = RangeAddress::new("Sheet1", 2, 1, 2, 1).expect("address");
    workbook
        .update_named_range("Input", &addr2, NamedRangeScope::Workbook)
        .expect("update named range");

    let updated = workbook
        .evaluate_cell("Sheet1", 1, 2)
        .expect("evaluate updated");
    assert!(
        matches!(updated, LiteralValue::Number(n) if (n - 50.0).abs() < 1e-9),
        "expected 50, got {updated:?}"
    );

    workbook
        .delete_named_range("Input", NamedRangeScope::Workbook, None)
        .expect("delete named range");

    let missing = workbook
        .evaluate_cell("Sheet1", 1, 2)
        .expect("evaluate after delete");
    match missing {
        LiteralValue::Error(err) => assert_eq!(err.kind, ExcelErrorKind::Name),
        other => panic!("expected NAME error, got {other:?}"),
    }
}

/// Defined names used as `:` endpoints stand for the cells they refer to: the
/// range is their bounding range, as in Excel.
#[test]
fn defined_name_range_endpoints_bound_the_range() {
    let mut workbook = Workbook::new();
    workbook.add_sheet("Sheet1").unwrap();
    for row in 1..=10 {
        workbook
            .set_value("Sheet1", row, 2, LiteralValue::Number(row as f64))
            .unwrap();
    }
    for (name, row) in [("TopCell", 1), ("EndofRange", 5)] {
        let addr = RangeAddress::new("Sheet1", row, 2, row, 2).unwrap();
        workbook
            .define_named_range(name, &addr, NamedRangeScope::Workbook)
            .unwrap();
    }
    let cases = [
        (1, "=SUM(Sheet1!$B$2:EndofRange)", 14.0),
        (2, "=SUM(TopCell:B5)", 15.0),
        (3, "=SUM(TopCell:EndofRange)", 15.0),
        (4, "=SUM(TopCell:OFFSET(TopCell,4,0))", 15.0),
        (5, "=SUM(TopCell:INDEX(B:B,5))", 15.0),
    ];
    for (row, formula, _) in cases {
        workbook.set_formula("Sheet1", row, 4, formula).unwrap();
    }
    // Controls: a computed endpoint is supported; a deleted endpoint is #REF!.
    workbook
        .set_formula("Sheet1", 6, 4, "=SUM(B1:INDEX(B:B,5))")
        .unwrap();
    workbook
        .set_formula("Sheet1", 7, 4, "=SUM(B1:#REF!)")
        .unwrap();
    workbook.evaluate_all().unwrap();
    for (row, formula, expected) in cases {
        assert_eq!(
            workbook.get_value("Sheet1", row, 4),
            Some(LiteralValue::Number(expected)),
            "{formula}"
        );
        assert_eq!(
            workbook.evaluate_cell("Sheet1", row, 4).unwrap(),
            LiteralValue::Number(expected),
            "{formula}"
        );
    }
    assert_eq!(
        workbook.get_value("Sheet1", 6, 4),
        Some(LiteralValue::Number(15.0))
    );
    match workbook.get_value("Sheet1", 7, 4) {
        Some(LiteralValue::Error(err)) => assert_eq!(err.kind, ExcelErrorKind::Ref),
        other => panic!("expected #REF!, got {other:?}"),
    }
}

/// Names match case-insensitively, as formulas and Excel match them: the
/// address of `Rate` is found as `rate` and `RATE`, workbook- or sheet-scoped.
#[test]
fn named_range_address_matches_names_case_insensitively() {
    let mut workbook = Workbook::new();
    workbook.add_sheet("Sheet1").unwrap();
    let rate = RangeAddress::new("Sheet1", 3, 1, 3, 1).expect("address");
    workbook
        .define_named_range("Rate", &rate, NamedRangeScope::Workbook)
        .expect("define workbook name");
    let local = RangeAddress::new("Sheet1", 4, 2, 5, 3).expect("address");
    workbook
        .define_named_range("Local", &local, NamedRangeScope::Sheet)
        .expect("define sheet name");
    for name in ["Rate", "rate", "RATE"] {
        assert_eq!(
            workbook.named_range_address(name),
            Some(rate.clone()),
            "{name}"
        );
    }
    for name in ["Local", "local", "LOCAL"] {
        assert_eq!(
            workbook.named_range_address(name),
            Some(local.clone()),
            "{name}"
        );
    }
    assert_eq!(workbook.named_range_address("Missing"), None);
}

#[test]
fn named_range_address_respects_case_policy_and_scope() {
    for strict in [true, false] {
        let mut config = formualizer_workbook::WorkbookConfig::interactive();
        config.eval.case_sensitive_names = strict;
        let mut wb = Workbook::new_with_config(config);
        wb.add_sheet("First").unwrap();
        wb.add_sheet("Second").unwrap();
        let a = RangeAddress::new("First", 1, 1, 1, 1).unwrap();
        let b = RangeAddress::new("Second", 2, 2, 2, 2).unwrap();
        wb.define_named_range("Ångström", &a, NamedRangeScope::Sheet)
            .unwrap();
        assert_eq!(
            wb.named_range_address("ÅNGSTRÖM"),
            (!strict).then_some(a.clone())
        );

        // Two matching locals are ambiguous without a sheet context.
        wb.define_named_range("ÅNGSTRÖM", &b, NamedRangeScope::Sheet)
            .unwrap();
        assert_eq!(wb.named_range_address("Ångström"), strict.then_some(a));

        // A global definition wins the unqualified address lookup.
        wb.define_named_range("Ångström", &b, NamedRangeScope::Workbook)
            .unwrap();
        assert_eq!(wb.named_range_address("Ångström"), Some(b.clone()));
        assert_eq!(wb.named_range_address("ångström"), (!strict).then_some(b));
    }
}
