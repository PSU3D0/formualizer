use formualizer_common::LiteralValue;
use formualizer_workbook::{Workbook, WorkbookConfig};

fn num(wb: &Workbook, s: &str, r: u32, c: u32) -> f64 {
    match wb.get_value(s, r, c) {
        Some(LiteralValue::Number(n)) => n,
        Some(LiteralValue::Int(i)) => i as f64,
        o => panic!("{s}!{r},{c} = {o:?}"),
    }
}

// Src!B1:D1 = $A1*{1,2,3}; T!B2 spills =Src!B1:D1 (B2:D2); T!B1 is a formula; T!C3 reads SUM(C1:C2) (range over a spill child)
fn build(changelog: bool) -> Workbook {
    let cfg = WorkbookConfig::ephemeral().with_changelog(changelog);
    let mut wb = Workbook::new_with_config(cfg);
    wb.add_sheet("Src").unwrap();
    wb.add_sheet("T").unwrap();
    wb.set_value("Src", 1, 1, LiteralValue::Int(1)).unwrap();
    for (i, k) in [1, 2, 3].iter().enumerate() {
        wb.set_formula("Src", 1, 2 + i as u32, &format!("=$A$1*{k}"))
            .unwrap();
    }
    wb.set_value("T", 1, 1, LiteralValue::Int(0)).unwrap();
    for c in 2..=4 {
        wb.set_formula("T", 1, c, "=1").unwrap();
        wb.set_formula(
            "T",
            3,
            c,
            &format!("=SUM({0}1:{0}2)", ["", "", "B", "C", "D"][c as usize]),
        )
        .unwrap();
    }
    wb.set_formula("T", 2, 2, "=Src!B1:D1").unwrap();
    // D5 depends on the reader T!C3 and on a cell that is dirty from the edit itself
    wb.set_formula("T", 5, 3, "=C3+Src!B1").unwrap();
    wb
}

fn run(changelog: bool, baseline: bool, via_action: bool) {
    let mut wb = build(changelog);
    if baseline {
        wb.evaluate_all().unwrap();
    }
    if via_action {
        wb.action("a", |a| a.set_value("Src", 1, 1, LiteralValue::Int(10)))
            .unwrap();
    } else {
        wb.set_value("Src", 1, 1, LiteralValue::Int(10)).unwrap();
    }
    wb.evaluate_all().unwrap();
    let ctx = format!("changelog={changelog} baseline={baseline} action={via_action}");
    assert_eq!(num(&wb, "T", 2, 3), 20.0, "spill child {ctx}");
    assert_eq!(num(&wb, "T", 3, 3), 21.0, "reader of spill child {ctx}");
    assert_eq!(num(&wb, "T", 5, 3), 31.0, "dependent of reader {ctx}");
    assert_eq!(num(&wb, "T", 3, 4), 31.0, "reader of spill child D {ctx}");
}

#[test]
fn all_variants() {
    for cl in [false, true] {
        for b in [false, true] {
            for a in [false, true] {
                if a && !cl {
                    continue;
                }
                run(cl, b, a);
            }
        }
    }
}

/// Values of a workbook built with `Src!A1 = 10` and evaluated once (no baseline).
fn fresh(cell: (u32, u32)) -> f64 {
    let mut wb = build(false);
    wb.set_value("Src", 1, 1, LiteralValue::Int(10)).unwrap();
    wb.evaluate_all().unwrap();
    num(&wb, "T", cell.0, cell.1)
}

// Targeted requests end in the same FR5 step with `whole_workbook=false`;
// an Ok result also proves the targeted replan loop terminated (MAX_REPLAN errors).
#[test]
fn targeted_after_baseline() {
    for target in [(5, 3), (3, 3)] {
        for cl in [false, true] {
            let mut wb = build(cl);
            wb.evaluate_all().unwrap();
            wb.set_value("Src", 1, 1, LiteralValue::Int(10)).unwrap();
            let got = wb.evaluate_cell("T", target.0, target.1).unwrap();
            assert_eq!(
                got,
                LiteralValue::Number(fresh(target)),
                "target {target:?} changelog={cl}"
            );
            assert_eq!(num(&wb, "T", target.0, target.1), fresh(target));
            // The rest of the workbook converges afterwards.
            wb.evaluate_all().unwrap();
            assert_eq!(num(&wb, "T", 5, 3), 31.0);
            assert_eq!(num(&wb, "T", 3, 3), 21.0);
        }
    }
}

// Resumable job, one unit per step (zero soft deadline): every spill commit
// is followed by an interrupted-pass settlement.
#[test]
fn resumable_job_after_baseline() {
    use formualizer_eval::engine::{EvaluationStop, RecalcOutcome};
    for baseline in [false, true] {
        let mut wb = build(false);
        if baseline {
            wb.evaluate_all().unwrap();
        }
        wb.set_value("Src", 1, 1, LiteralValue::Int(10)).unwrap();
        let out = wb
            .recalc_with(
                Default::default(),
                EvaluationStop::after(std::time::Duration::ZERO),
                |_, _| std::ops::ControlFlow::Continue(()),
            )
            .unwrap();
        assert!(
            matches!(out, RecalcOutcome::Finished(_)),
            "baseline={baseline}"
        );
        assert_eq!(num(&wb, "T", 2, 3), 20.0, "spill child baseline={baseline}");
        assert_eq!(num(&wb, "T", 3, 3), 21.0, "reader baseline={baseline}");
        assert_eq!(
            num(&wb, "T", 5, 3),
            31.0,
            "dependent of reader baseline={baseline}"
        );
    }
}

#[test]
fn targeted_refresh_follows_a_chain_of_spill_children() {
    for formula in ["=SUM(B8:B8)", r#"=SUM(INDIRECT("B8:B8"))"#] {
        let mut wb = build(false);
        wb.set_formula("T", 7, 2, "=C1:C2").unwrap();
        wb.set_formula("T", 9, 2, formula).unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(num(&wb, "T", 9, 2), 2.0);
        wb.set_value("Src", 1, 1, LiteralValue::Int(10)).unwrap();
        let got = wb.evaluate_cell("T", 9, 2).unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(num(&wb, "T", 9, 2), 20.0);
        assert_eq!(got, LiteralValue::Number(20.0));
    }
}

#[test]
fn resumable_many_independent_spill_readers() {
    use formualizer_eval::engine::{EvaluationStop, RecalcOutcome};
    let mut wb = build(false);
    for block in 1..=8 {
        let r = 10 * block;
        wb.set_formula("T", r, 2, "=Src!B1:D1").unwrap();
        wb.set_formula("T", r + 1, 3, &format!("=SUM(C{}:C{r})", r - 1))
            .unwrap();
        wb.set_formula("T", r + 2, 3, &format!("=C{}+Src!B1", r + 1))
            .unwrap();
    }
    wb.evaluate_all().unwrap();
    wb.set_value("Src", 1, 1, LiteralValue::Int(10)).unwrap();
    let out = wb
        .recalc_with(
            Default::default(),
            EvaluationStop::after(std::time::Duration::ZERO),
            |wb, _| {
                // A step can leave the old value in place, but must never
                // publish a result mixing the old reader with the new input.
                for block in 1..=8 {
                    let result = num(wb, "T", 10 * block + 2, 3);
                    assert!(result == 3.0 || result == 30.0, "block {block}: {result}");
                }
                std::ops::ControlFlow::Continue(())
            },
        )
        .unwrap();
    assert!(matches!(out, RecalcOutcome::Finished(_)));
    for block in 1..=8 {
        assert_eq!(num(&wb, "T", 10 * block + 2, 3), 30.0);
    }
}
