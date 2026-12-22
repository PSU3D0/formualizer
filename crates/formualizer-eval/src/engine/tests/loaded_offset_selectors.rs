use super::*;

#[test]
fn imported_offset_in_inactive_probe_branch_uses_affine_selector() {
    let mut e = engine();
    set(&mut e, 1, 1, 1.0);
    formula(&mut e, 2, 1, "=SUM(A1,1)");
    formula(&mut e, 3, 1, "=A2+1");
    formula(&mut e, 4, 1, "=1+A3");
    formula(&mut e, 1, 4, "=4");
    e.declare_fixed_array_formula("Sheet1", 1, 4, 1, 1).unwrap();
    formula(&mut e, 1, 5, "=TRUE");
    formula(&mut e, 1, 2, "=IF(E1,MAX(OFFSET(A1,D1-1,0),0),0)");
    e.seed_loaded_offset_selectors([(e.sheet_id("Sheet1").unwrap(), 1, 4, 4.0)]);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(4.0));
    assert_eq!(e.freshness_counters_for_test().1, 0);
    assert_eq!(e.recalc_reuse_probe().loaded_offset_edges, 1);
}

#[test]
fn loaded_offset_selector_orders_a_cold_target_without_publishing_cache_values() {
    for saved in [Some(3.0), Some(0.0), None] {
        let mut e = engine();
        set(&mut e, 1, 1, 1.0);
        formula(&mut e, 2, 1, "=SUM(A1,1)");
        formula(&mut e, 3, 1, "=A2+1");
        formula(&mut e, 4, 1, "=1+A3");
        formula(&mut e, 1, 4, "=3");
        e.declare_fixed_array_formula("Sheet1", 1, 4, 1, 1).unwrap();
        formula(&mut e, 1, 2, "=@(OFFSET(A1,D1,0))");
        formula(&mut e, 1, 3, "=B1+1");
        let sheet = e.sheet_id("Sheet1").unwrap();
        e.seed_loaded_offset_selectors(saved.map(|n| (sheet, 1, 4, n)));
        assert_eq!(num(&e, 1, 4), None);
        e.evaluate_all().unwrap();
        assert_eq!(num(&e, 1, 4), Some(3.0));
        assert_eq!(num(&e, 1, 2), Some(4.0));
        assert_eq!(num(&e, 1, 3), Some(5.0));
        let (_, barriers) = e.freshness_counters_for_test();
        assert_eq!(barriers == 0, saved == Some(3.0), "saved={saved:?}");
        assert!(e.source_probe_hints.is_empty());
    }
}

#[test]
fn loaded_offset_selector_cannot_introduce_a_static_cycle() {
    use crate::engine::{CycleConfig, CycleDetection, CyclePolicy};
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig::default().with_cycle(CycleConfig {
            detection: CycleDetection::Static,
            policy: CyclePolicy::Error,
        }),
    );
    set(&mut e, 1, 1, 4.0);
    formula(&mut e, 1, 4, "=0");
    e.declare_fixed_array_formula("Sheet1", 1, 4, 1, 1).unwrap();
    formula(&mut e, 1, 2, "=OFFSET(A1,D1,0)");
    formula(&mut e, 2, 1, "=B1+1");
    let sheet = e.sheet_id("Sheet1").unwrap();
    // A separate cold chain needs a good hint to avoid a freshness stop.
    set(&mut e, 1, 6, 1.0);
    formula(&mut e, 2, 6, "=SUM(F1,1)");
    formula(&mut e, 3, 6, "=F2+1");
    formula(&mut e, 4, 6, "=1+F3");
    formula(&mut e, 1, 7, "=3");
    e.declare_fixed_array_formula("Sheet1", 1, 7, 1, 1).unwrap();
    formula(&mut e, 1, 8, "=OFFSET(F1,G1,0)");
    // A stale offset of 1 would order A2 before B1, closing a false cycle.
    e.seed_loaded_offset_selectors([(sheet, 1, 4, 1.0), (sheet, 1, 7, 3.0)]);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(4.0));
    assert_eq!(num(&e, 2, 1), Some(5.0));
    assert_eq!(num(&e, 1, 8), Some(4.0));
    assert_eq!(e.recalc_reuse_probe().loaded_offset_cycle_fallbacks, 1);
    assert_eq!(e.freshness_counters_for_test().1, 0);
    e.seed_loaded_offset_selectors([(sheet, 1, 4, 1.0)]);
    assert!(!e.source_probe_hints.is_empty());
    set(&mut e, 2, 3, 7.0);
    assert!(e.source_probe_hints.is_empty());
}

#[test]
fn loaded_dynamic_family_retains_template_and_reads_member_relative_targets() {
    use crate::engine::{FormulaIngestBatch, FormulaIngestRecord};

    let mut e = engine();
    for row in 1..=3 {
        set(&mut e, row, 2, 2.0);
        formula(&mut e, row, 3, &format!("={row}*10"));
        formula(&mut e, row, 4, &format!("={row}*100"));
    }
    let template = e.intern_formula_ast(&parse("=OFFSET(A1,0,B1)").unwrap());
    let formulas = vec![
        FormulaIngestRecord::new(1, 5, template, None),
        FormulaIngestRecord::member(2, 5, template, (0, 4)),
        FormulaIngestRecord::member(3, 5, template, (0, 4)),
    ];
    e.ingest_formula_batches(vec![FormulaIngestBatch::new("Sheet1", formulas)])
        .unwrap();
    let member = e
        .graph
        .get_vertex_id_for_address(&e.graph.make_cell_ref("Sheet1", 2, 5))
        .unwrap();
    let view = e.graph.formula_view(member).unwrap();
    assert_eq!(
        (view.template, view.row_delta, view.col_delta),
        (template, 1, 0)
    );
    assert!(e.graph.is_dynamic(member));
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 5), Some(10.0));
    assert_eq!(num(&e, 2, 5), Some(20.0));
    assert_eq!(num(&e, 3, 5), Some(30.0));

    set(&mut e, 2, 2, 3.0);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 2, 5), Some(200.0));
    assert_eq!(num(&e, 3, 5), Some(30.0));
}
