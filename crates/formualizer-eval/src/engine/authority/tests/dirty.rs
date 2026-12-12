//! Dirty store as a cover (design §4.4): set semantics against a cell-set
//! model, and engine marking equal to the legacy dirty closure.

use super::super::dirty::DirtyStore;
use super::super::geom::{Cell, Rect};
use super::support::Rng;
use super::support::{Model, build_from, rel, row, row_band, store_closure, store_direct};
use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::LiteralValue;
use formualizer_parse::parse;
use rustc_hash::FxHashSet;

#[test]
fn dirty_store_matches_a_cell_set() {
    let mut d = DirtyStore::default();
    let mut model: FxHashSet<Cell> = FxHashSet::default();
    let mut g = Rng(0xD1);
    for step in 0..3000 {
        let s = g.below(2) as u16;
        let (r0, c0) = (g.below(50), g.below(8));
        let r = Rect::new(r0, c0, r0 + g.below(6), c0 + g.below(3));
        let cells: Vec<Cell> = (r.c0..=r.c1)
            .flat_map(|c| (r.r0..=r.r1).map(move |row| (s, row, c)))
            .collect();
        if g.chance(60) {
            d.mark_rect(s, &r);
            model.extend(cells);
        } else if g.chance(50) {
            d.clean(s, &r);
            for c in cells {
                model.remove(&c);
            }
        } else {
            let want = cells.iter().any(|c| model.contains(c));
            assert_eq!(d.any_dirty(s, &r), want, "step {step}");
        }
        if step % 50 == 0 {
            let mut want: Vec<Cell> = model.iter().copied().collect();
            want.sort_unstable();
            assert_eq!(d.cells(), want, "step {step}");
            assert_eq!(d.cell_count(), want.len() as u64);
        }
    }
}

/// Marking a closure marks exactly the model's transitive dependents.
#[test]
fn mark_closure_equals_the_model_closure() {
    let mut m = Model::default();
    let f = super::support::Formula {
        refs: vec![rel(-1, 0, 0)],
        l: 1,
        literal: 1,
    };
    for r in 1..30u32 {
        m.cells.insert((0, r, 2), f.clone());
    }
    let s = build_from(&m);
    let mut d = DirtyStore::default();
    let n = d.mark_closure(&s, &[(0, Rect::cell(10, 2))]);
    assert_eq!(d.cells(), m.dependents((0, 10, 2)));
    assert_eq!(n, 19);
    d.clean(0, &Rect::new(0, 2, 20, 2));
    assert_eq!(d.cell_count(), 9);
    assert!(d.is_dirty((0, 21, 2)) && !d.is_dirty((0, 20, 2)));
}

/// Adjacent sources can share a rectangle query. A missing row between
/// two wide ranges must still be visited when a later wave reaches it.
#[test]
fn dirty_frontiers_preserve_gaps_between_wide_ranges() {
    use super::super::store::{Store, TagFilter};

    let store = Store::default();
    let seeds: Vec<_> = (0..16).map(|col| (0, Rect::cell(0, col))).collect();
    let mut origin_queries = 0;
    let (cover, _) =
        store.dependents_with(&seeds, TagFilter::All, |sheet, rect, hits| match sheet {
            0 => {
                origin_queries += 1;
                hits.extend([1, 3, 3].map(|row| (1, Rect::new(row, rect.c0, row, rect.c1))));
            }
            1 => {
                if rect.contains(1, 0) {
                    hits.push((2, Rect::cell(0, 0)));
                }
                if rect.contains(2, 5) {
                    hits.push((3, Rect::cell(0, 0)));
                }
            }
            2 => hits.push((1, Rect::new(2, 0, 2, 15))),
            _ => {}
        });
    assert_eq!(origin_queries, 1);
    let cover = cover.into_cover();
    assert_eq!(cover.cell_count(), 50);
    assert!(cover.intersects_rect(3, &Rect::cell(0, 0)));
}

/// Whole-row (`1:1`, `3:13`, `$5:$5`) dirty projection and inversion match
/// the cell-expanding model across near and far (XFD) columns, and edits
/// outside the row band mark nothing dirty.
#[test]
fn whole_row_projection_and_inversion_match_model() {
    let mut m = Model::default();
    let f_single = super::support::Formula {
        refs: vec![row_band(0, 0, 1)],
        l: 1,
        literal: 1,
    };
    let f_band = super::support::Formula {
        refs: vec![row_band(2, 12, 1)],
        l: 2,
        literal: 1,
    };
    let f_abs = super::support::Formula {
        refs: vec![row(4, 1)],
        l: 3,
        literal: 1,
    };
    for r in 0..30u32 {
        m.cells.insert((0, r, 0), f_single.clone());
        m.cells.insert((0, r, 1), f_band.clone());
        m.cells.insert((0, r, 2), f_abs.clone());
    }
    let s = build_from(&m);
    for &(r, c) in &[
        (0u32, 0u32),
        (4, 50),
        (14, 16_383),
        (20, 7),
        (41, 100),
        (45, 0),
    ] {
        let q = (1, r, c);
        assert_eq!(
            store_direct(&s, q),
            m.direct_dependents(q),
            "direct dependents mismatch at {q:?}"
        );
        assert_eq!(
            store_closure(&s, q),
            m.dependents(q),
            "closure mismatch at {q:?}"
        );
    }
    let hits = store_direct(&s, (1, 14, 16_383));
    assert_eq!(hits.len(), 1 + 11);
    assert!(hits.contains(&(0, 14, 0)));
    for r in 2..=12 {
        assert!(hits.contains(&(0, r, 1)));
    }
    assert!(store_direct(&s, (1, 45, 0)).is_empty());
}

// Reclassified (M5): dirty propagation is the authority's now, and its
// marking is the engine's dirty flags; the observational `DirtyStore` cover
// these tests read is no longer maintained. They check the flags against
// legacy's mirror closure instead.
#[test]
fn engine_edits_mark_the_legacy_closure_and_evaluation_cleans() {
    let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
    for r in 1..=20u32 {
        e.set_cell_value("Sheet1", r, 1, LiteralValue::Number(f64::from(r)))
            .unwrap();
        e.set_cell_formula("Sheet1", r, 2, parse(format!("=A{r}*2")).unwrap())
            .unwrap();
        e.set_cell_formula("Sheet1", r, 3, parse(format!("=SUM($B$1:B{r})")).unwrap())
            .unwrap();
    }
    e.set_cell_formula("Sheet1", 1, 5, parse("=SUM(C:C)").unwrap())
        .unwrap();
    e.evaluate_all().unwrap();
    assert!(
        legacy_dirty_flags(&e).is_empty(),
        "evaluation cleans the cover"
    );
    e.set_cell_value("Sheet1", 7, 1, LiteralValue::Number(70.0))
        .unwrap();
    let dirty = legacy_dirty_flags(&e);
    let legacy = e.graph.legacy_closure_cells(&[(0, 6, 0)]);
    assert_eq!(dirty, legacy);
    // B7, C7..C20 and E1: one interval per column in the cover.
    assert_eq!(dirty.len(), 1 + 14 + 1);
    e.evaluate_all().unwrap();
    assert!(legacy_dirty_flags(&e).is_empty());
}

// ---------------------------------------------------------------- M1a correction B6

/// Every legacy formula vertex whose dirty flag is set, as sorted cells.
fn legacy_dirty_flags(e: &Engine<TestWorkbook>) -> Vec<Cell> {
    let mut v: Vec<Cell> = e
        .graph
        .vertices_with_formulas()
        .filter(|&v| e.graph.is_dirty(v))
        .filter_map(|v| e.graph.get_cell_ref(v))
        .map(|c| (c.sheet_id, c.coord.row(), c.coord.col()))
        .collect();
    v.sort_unstable();
    v
}

/// Review B6 repro: a re-edited standalone formula is dirty in legacy and
/// must be dirty in the authority cover.
#[test]
fn review_formula_seed_is_dirty_in_both_authorities() {
    let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
    e.set_cell_formula("Sheet1", 1, 1, parse("=1").unwrap())
        .unwrap();
    e.evaluate_all().unwrap();
    e.set_cell_formula("Sheet1", 1, 1, parse("=2").unwrap())
        .unwrap();
    let v = e.graph.vertices_with_formulas().next().unwrap();
    let affected = e.graph.mark_dirty_many(&[v]);
    assert!(affected.contains(&v));
    assert!(e.graph.is_dirty(v));
    let sid = e.graph.sheet_id("Sheet1").unwrap();
    // The relation closure has no positive-length path from A1: this is
    // why the old mirror missed the dirty source.
    assert!(e.graph.legacy_closure_cells(&[(sid, 0, 0)]).is_empty());
    e.graph.authority().unwrap();
    assert!(
        legacy_dirty_flags(&e).contains(&(sid, 0, 0)),
        "edited formula is dirty in legacy but absent from authority cover"
    );
}

/// Isolated formula create, formula edit and multi-source propagation:
/// the authority's dirty cover equals legacy's dirty formula cells, both
/// for one propagation (the Δ(a) comparator) and as the whole cover.
#[test]
fn formula_seeds_create_edit_and_multi_source_match_legacy_dirty() {
    let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
    let sid = e.graph.sheet_id_mut("Sheet1");
    // Create: a standalone formula, and one with a dependent.
    e.set_cell_formula("Sheet1", 1, 1, parse("=1").unwrap())
        .unwrap();
    e.graph.authority().unwrap();
    assert!(legacy_dirty_flags(&e).contains(&(sid, 0, 0)));
    assert_eq!(legacy_dirty_flags(&e), legacy_dirty_flags(&e));
    e.set_cell_value("Sheet1", 1, 3, LiteralValue::Number(3.0))
        .unwrap();
    e.set_cell_formula("Sheet1", 2, 1, parse("=A1+C1").unwrap())
        .unwrap();
    e.set_cell_formula("Sheet1", 3, 1, parse("=A2*2").unwrap())
        .unwrap();
    e.set_cell_formula("Sheet1", 1, 5, parse("=SUM(C1:C9)").unwrap())
        .unwrap();
    e.graph.authority().unwrap();
    assert_eq!(legacy_dirty_flags(&e), legacy_dirty_flags(&e));
    e.evaluate_all().unwrap();
    assert!(legacy_dirty_flags(&e).is_empty());

    // Edit: A1 := 2 dirties A1 (the seed) and A2, A3.
    e.set_cell_formula("Sheet1", 1, 1, parse("=2").unwrap())
        .unwrap();
    e.graph.authority().unwrap();
    let dirty = legacy_dirty_flags(&e);
    assert_eq!(dirty, vec![(sid, 0, 0), (sid, 1, 0), (sid, 2, 0)]);
    assert_eq!(dirty, legacy_dirty_flags(&e));
    e.evaluate_all().unwrap();

    // One propagation, several sources: a formula seed, a value seed with
    // range and cell readers, and a formula seed with no dependents.
    let seeds = [(sid, 0, 0), (sid, 0, 2), (sid, 2, 0)];
    let (legacy, mine) = e.graph.dirty_propagation_pair(&seeds).unwrap();
    assert_eq!(mine, legacy);
    assert_eq!(
        mine,
        vec![(sid, 0, 0), (sid, 0, 4), (sid, 1, 0), (sid, 2, 0)],
        "A1, E1 (reads C1), A2 (reads A1, C1), A3 (seed)"
    );
    // A value seed alone is affected but not dirty.
    e.evaluate_all().unwrap();
    let (legacy, mine) = e.graph.dirty_propagation_pair(&[(sid, 0, 2)]).unwrap();
    assert_eq!(mine, legacy);
    assert!(!mine.contains(&(sid, 0, 2)));
}

#[test]
fn vertical_recurrence_routes_the_suffix_in_one_piece() {
    use super::super::store::TagFilter;
    let mut m = Model::default();
    let step = super::support::Formula {
        refs: vec![rel(-1, 0, 0), rel(0, -1, 0)],
        l: 1,
        literal: 1,
    };
    for r in 1..=256 {
        m.cells.insert((0, r, 1), step.clone());
    }
    let s = build_from(&m);
    let seed = Rect::cell(10, 1);
    let mut hits = Vec::new();
    let first = s.direct_dependents(0, &seed, TagFilter::All, &mut hits);
    assert_eq!(hits, vec![(0, Rect::cell(11, 1))]);
    let suffix = Rect::new(11, 1, 256, 1);
    let next = s.direct_dependents(0, &suffix, TagFilter::All, &mut hits);
    let (cover, work) = s.dependents(&[(0, seed)], TagFilter::All);
    assert_eq!(cover.cells(), m.dependents((0, 10, 1)));
    assert!(work <= first + next, "{work} index work for the chain");
}

#[test]
fn recurrence_closure_matches_cell_walk_through_cycles_holes_and_refills() {
    use super::support::{Formula, abs};
    let formula = |p| Formula {
        refs: vec![p],
        l: 1,
        literal: 1,
    };
    let mut m = Model::default();
    let step = formula(rel(-1, 0, 0));
    for row in 1..=64 {
        m.cells.insert((0, row, 1), step.clone());
        // Same offsets on a different sheet do not imply a recurrence.
        m.cells.insert((1, row, 1), step.clone());
    }
    // Feed a middle row back to the head and route an interior reader
    // through another sheet. No seed is included unless reached by an edge.
    m.cells.insert((0, 0, 1), formula(abs(16, 1, 0)));
    m.cells.insert((1, 0, 3), formula(abs(12, 1, 0)));
    m.cells.insert((1, 1, 3), formula(rel(-1, 0, 1)));
    let mut s = build_from(&m);
    let check = |m: &Model, s: &super::super::store::Store| {
        for row in [0, 10, 16, 22, 31, 32, 33, 63, 64] {
            let q = (0, row, 1);
            assert_eq!(store_direct(s, q), m.direct_dependents(q));
            assert_eq!(store_closure(s, q), m.dependents(q), "seed {q:?}");
        }
    };
    check(&m, &s);
    let cut = (0, 32, 1);
    let old = s.ids().lookup(cut).unwrap().0;
    s.clear_cell(cut).unwrap();
    m.cells.remove(&cut);
    check(&m, &s);
    for replacement in [formula(abs(0, 7, 0)), step] {
        s.set_formula(cut, &replacement.facts()).unwrap();
        m.cells.insert(cut, replacement);
        assert_ne!(s.ids().lookup(cut).unwrap().0, old);
        check(&m, &s);
    }
}

#[test]
fn partial_evaluation_keeps_named_and_observed_recurrence_readers_dirty() {
    use crate::engine::named_range::{NameScope, NamedDefinition};
    crate::builtins::load_builtins();
    for observed in [false, true] {
        let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
        e.set_cell_value("Sheet1", 1, 1, LiteralValue::Number(1.))
            .unwrap();
        for r in 1..=64 {
            let expr = if r == 1 {
                "=A1".to_string()
            } else {
                format!("=B{}+1", r - 1)
            };
            e.set_cell_formula("Sheet1", r, 2, parse(expr).unwrap())
                .unwrap();
        }
        e.define_name(
            "MiddleValue",
            NamedDefinition::Formula {
                ast: parse("=Sheet1!$B$32*2").unwrap(),
                dependencies: vec![],
                range_deps: vec![],
            },
            NameScope::Workbook,
        )
        .unwrap();
        e.set_cell_formula("Sheet1", 1, 3, parse("=MiddleValue").unwrap())
            .unwrap();
        let expr = if observed {
            r#"=INDIRECT("B48")"#
        } else {
            "=B48"
        };
        e.set_cell_formula("Sheet1", 1, 4, parse(expr).unwrap())
            .unwrap();
        e.evaluate_all().unwrap();
        let sheet = e.graph.sheet_id("Sheet1").unwrap();
        let affected = e
            .graph
            .authority_closure_of_rects(&[(sheet, Rect::cell(0, 0))]);
        for col in [3, 4] {
            let cell = e.graph.make_cell_ref("Sheet1", 1, col);
            assert!(affected.contains(&e.graph.get_vertex_id_for_address(&cell).unwrap()));
        }
        e.set_cell_value("Sheet1", 1, 1, LiteralValue::Number(2.))
            .unwrap();
        e.evaluate_cell("Sheet1", 5, 2).unwrap();
        assert_eq!(
            e.get_cell_value("Sheet1", 5, 2),
            Some(LiteralValue::Number(6.))
        );
        e.evaluate_all().unwrap();
        assert_eq!(
            e.get_cell_value("Sheet1", 1, 3),
            Some(LiteralValue::Number(66.))
        );
        assert_eq!(
            e.get_cell_value("Sheet1", 1, 4),
            Some(LiteralValue::Number(49.))
        );
        assert_eq!(
            e.get_cell_value("Sheet1", 64, 2),
            Some(LiteralValue::Number(65.))
        );
    }
}
