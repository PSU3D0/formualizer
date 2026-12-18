use super::compute_criteria_mask;
use super::criteria_mask_cache::CriteriaMaskCache;
use crate::args::{CriteriaPredicate, parse_criteria};
use crate::arrow_store::{ArrowSheet, IngestBuilder, OverlayFragment, OverlayValue};
use crate::engine::{CancelToken, DateSystem};
use arrow_array::BooleanArray;
use formualizer_common::LiteralValue;
use std::cell::Cell;
use std::sync::Arc;

fn engine_mask(
    engine: &super::Engine<crate::test_workbook::TestWorkbook>,
    name: &str,
) -> Arc<BooleanArray> {
    use crate::traits::EvaluationContext;
    let sheet = engine.arrow_sheets.sheet(name);
    assert!(sheet.is_some());
    sheet
        .and_then(|sheet| {
            engine.build_criteria_mask(
                &sheet.range_view(0, 0, 0, 0),
                0,
                &CriteriaPredicate::Eq(LiteralValue::Number(1.0)),
            )
        })
        .unwrap_or_else(|| Arc::new(BooleanArray::from(Vec::<bool>::new())))
}

#[test]
fn engine_structural_edits_and_sheet_lifecycle_invalidate_masks() {
    let mut engine = super::Engine::new(
        crate::test_workbook::TestWorkbook::new(),
        crate::engine::EvalConfig::default(),
    );
    let id = engine.add_sheet("S");
    assert!(id.is_ok());
    if let Some(sheet) = engine.arrow_sheets.sheet_mut("S") {
        *sheet = fixture(&[LiteralValue::Number(1.0), LiteralValue::Number(2.0)]);
    }
    let before = engine_mask(&engine, "S");
    assert_eq!(before.true_count(), 1);
    assert!(Arc::ptr_eq(&before, &engine_mask(&engine, "S")));
    assert!(engine.insert_rows("S", 1, 1).is_ok());
    assert_eq!(engine_mask(&engine, "S").true_count(), 0);
    assert!(engine.delete_rows("S", 1, 1).is_ok());
    let before_add = engine_mask(&engine, "S");
    assert_eq!(before_add.true_count(), 1);
    let other = engine.add_sheet("T");
    assert!(other.is_ok());
    let after_add = engine_mask(&engine, "S");
    assert!(!Arc::ptr_eq(&before_add, &after_add));
    if let Ok(other) = other {
        assert!(engine.remove_sheet(other).is_ok());
    }
    let after_remove = engine_mask(&engine, "S");
    assert!(!Arc::ptr_eq(&after_add, &after_remove));
    if let Ok(id) = id {
        assert!(engine.rename_sheet(id, "R").is_ok());
        let renamed = engine_mask(&engine, "R");
        assert!(!Arc::ptr_eq(&after_remove, &renamed));
        assert_eq!(renamed.true_count(), 1);
        assert!(engine.remove_sheet(id).is_ok());
    }
    assert!(engine.add_sheet("S").is_ok());
    if let Some(sheet) = engine.arrow_sheets.sheet_mut("S") {
        *sheet = fixture(&[LiteralValue::Number(2.0)]);
    }
    assert_eq!(engine_mask(&engine, "S").true_count(), 0);
}

fn fixture(values: &[LiteralValue]) -> ArrowSheet {
    let mut ingest = IngestBuilder::new("S", 1, 131_072, DateSystem::Excel1900);
    for value in values {
        assert!(ingest.append_row(std::slice::from_ref(value)).is_ok());
    }
    ingest.finish()
}

fn verdict(
    cache: &CriteriaMaskCache,
    sheet: &ArrowSheet,
    builds: &Cell<usize>,
) -> Arc<BooleanArray> {
    let view = sheet.range_view(0, 0, sheet.nrows as usize - 1, 0);
    let pred = CriteriaPredicate::Eq(LiteralValue::Number(1.0));
    cache
        .get_or_build(&view, 0, &pred, (0, 0, 0), || {
            builds.set(builds.get() + 1);
            compute_criteria_mask(&view, 0, &pred)
        })
        .unwrap_or_else(|| Arc::new(BooleanArray::from(Vec::<bool>::new())))
}

#[test]
fn exact_masks_share_1000_formulas_as_97_builds() {
    let sheet = fixture(
        &(0..1000)
            .map(|r| LiteralValue::Text(format!("key{}", r % 97)))
            .collect::<Vec<_>>(),
    );
    let cache = CriteriaMaskCache::default();
    let builds = Cell::new(0);
    for r in 0..1000 {
        let view = sheet.range_view(0, 0, 999, 0);
        let pred = CriteriaPredicate::Eq(LiteralValue::Text(format!("key{}", r % 97)));
        let result = cache.get_or_build(&view, 0, &pred, (0, 0, 0), || {
            builds.set(builds.get() + 1);
            compute_criteria_mask(&view, 0, &pred)
        });
        assert!(result.is_some());
    }
    assert_eq!(builds.get(), 97);
}

#[test]
fn user_computed_and_same_layer_writes_invalidate_exact_masks() {
    let mut sheet = fixture(&[LiteralValue::Number(1.0)]);
    let cache = CriteriaMaskCache::default();
    let builds = Cell::new(0);
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 1);
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 1);
    assert_eq!(builds.get(), 1);
    if let Some(chunk) = sheet.columns.first_mut().and_then(|c| c.chunks.first_mut()) {
        chunk.computed_overlay.set(0, OverlayValue::Number(2.0));
    }
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 0);
    // A second publication in the same recalc/layer must not reuse the first mask.
    if let Some(chunk) = sheet.columns.first_mut().and_then(|c| c.chunks.first_mut()) {
        chunk.computed_overlay.set(0, OverlayValue::Number(1.0));
    }
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 1);
    if let Some(chunk) = sheet.columns.first_mut().and_then(|c| c.chunks.first_mut()) {
        chunk.overlay.set(0, OverlayValue::Empty);
    }
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 0);
    assert_eq!(builds.get(), 4);
}

#[test]
fn spill_fragment_replacement_and_clear_invalidate_exact_masks() {
    let mut sheet = fixture(&[LiteralValue::Number(1.0)]);
    let cache = CriteriaMaskCache::default();
    let builds = Cell::new(0);
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 1);
    if let Some(chunk) = sheet.columns.first_mut().and_then(|c| c.chunks.first_mut()) {
        let fragment = OverlayFragment::dense_range(0, vec![OverlayValue::Number(2.0)]);
        assert!(fragment.is_some());
        if let Some(fragment) = fragment {
            chunk.computed_overlay.apply_fragment(fragment);
        }
    }
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 0);
    if let Some(chunk) = sheet.columns.first_mut().and_then(|c| c.chunks.first_mut()) {
        chunk.computed_overlay.clear();
    }
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 1);
    assert_eq!(builds.get(), 3);
}

#[test]
fn base_replacement_and_sheet_recreation_do_not_reuse_masks() {
    let cache = CriteriaMaskCache::default();
    let builds = Cell::new(0);
    let mut sheet = fixture(&[LiteralValue::Number(1.0)]);
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 1);
    // Replace base lanes while retaining both overlay objects, as structural
    // re-encoding can do. Epochs alone are insufficient.
    let replacement = fixture(&[LiteralValue::Number(2.0)]);
    if let (Some(old), Some(new)) = (
        sheet.columns.first_mut().and_then(|c| c.chunks.first_mut()),
        replacement.columns.first().and_then(|c| c.chunks.first()),
    ) {
        old.numbers = new.numbers.clone();
    }
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 0);
    drop(sheet);
    let sheet = fixture(&[LiteralValue::Number(1.0)]);
    assert_eq!(verdict(&cache, &sheet, &builds).true_count(), 1);
    assert_eq!(builds.get(), 3);
}

#[test]
fn typed_criteria_match_uncached_results_and_cancelled_hits_bypass() {
    let sheet = fixture(&[
        LiteralValue::Text("MiXeD".into()),
        LiteralValue::Text("5".into()),
        LiteralValue::Number(5.0),
        LiteralValue::Boolean(true),
        LiteralValue::Empty,
        LiteralValue::Text("".into()),
        LiteralValue::Text("a*".into()),
        LiteralValue::Text("İ".into()),
        LiteralValue::Text("é".into()),
        LiteralValue::Text("a ".into()),
        LiteralValue::Text("%_\\~".into()),
    ]);
    let cache = CriteriaMaskCache::default();
    let view = sheet.range_view(0, 0, 10, 0);
    for criterion in [
        "mixed", "5", "TRUE", "", "=", "<>", "a~*", "*", "?", "İ", "é", "a ", "%_\\~", "<>a*",
    ] {
        let pred = parse_criteria(&LiteralValue::Text(criterion.into()));
        assert!(pred.is_ok());
        if let Ok(pred) = pred {
            let oracle = compute_criteria_mask(&view, 0, &pred);
            for _ in 0..2 {
                let cached = cache.get_or_build(&view, 0, &pred, (0, 0, 0), || {
                    compute_criteria_mask(&view, 0, &pred)
                });
                assert_eq!(
                    cached.as_deref(),
                    oracle.as_deref(),
                    "criterion {criterion:?}"
                );
            }
        }
    }
    let token = CancelToken::new();
    let cancelled_view = view.with_cancel_token(Some(token.clone()));
    token.cancel();
    let pred = CriteriaPredicate::Eq(LiteralValue::Text("mixed".into()));
    let called = Cell::new(false);
    let result = cache.get_or_build(&cancelled_view, 0, &pred, (0, 0, 0), || {
        called.set(true);
        None
    });
    assert!(called.get());
    assert!(result.is_none());
}

#[test]
fn write_built_lazy_column_keeps_dense_prefix_and_hits_criteria_mask_cache() {
    let mut engine = super::Engine::new(
        crate::test_workbook::TestWorkbook::new(),
        crate::engine::EvalConfig::default(),
    );
    engine.add_sheet("S").unwrap();

    // Build a sheet purely through cell writes (no bulk ingest), leaving
    // untouched neighbor columns lazy.
    for r in 1..=200u32 {
        engine
            .set_cell_value("S", r, 1, LiteralValue::Text(format!("k{}", r % 10)))
            .unwrap();
        engine
            .set_cell_value("S", r, 2, LiteralValue::Number(r as f64))
            .unwrap();
    }
    engine
        .set_cell_value("S", 1, 50, LiteralValue::Number(1.0))
        .unwrap();

    let sheet = engine.arrow_sheets.sheet("S").expect("arrow sheet exists");
    assert!(
        !sheet.columns[0].chunks.is_empty() && sheet.columns[0].sparse_chunks.is_empty(),
        "written column 0 must maintain a dense prefix with no sparse chunks"
    );
    assert!(
        !sheet.columns[1].chunks.is_empty() && sheet.columns[1].sparse_chunks.is_empty(),
        "written column 1 must maintain a dense prefix with no sparse chunks"
    );
    for col in &sheet.columns[2..49] {
        assert_eq!(
            col.total_chunk_count(),
            0,
            "untouched neighbor column {} must stay lazy",
            col.index
        );
    }

    let cache = CriteriaMaskCache::default();
    let builds = Cell::new(0);
    let view = sheet.range_view(0, 0, 199, 0);
    let pred = CriteriaPredicate::Eq(LiteralValue::Text("k3".into()));
    let first = cache
        .get_or_build(&view, 0, &pred, (0, 0, 0), || {
            builds.set(builds.get() + 1);
            compute_criteria_mask(&view, 0, &pred)
        })
        .expect("mask should build");
    let second = cache
        .get_or_build(&view, 0, &pred, (0, 0, 0), || {
            builds.set(builds.get() + 1);
            compute_criteria_mask(&view, 0, &pred)
        })
        .expect("mask should hit cache");

    assert_eq!(first.true_count(), 20);
    assert_eq!(
        builds.get(),
        1,
        "second lookup on write-built column must hit CriteriaMaskCache"
    );
    assert!(Arc::ptr_eq(&first, &second));
}

#[test]
fn criteria_masks_use_original_values_for_numeric_coercion_and_wide_equality() {
    let values = ["²", "2", "２", "T\u{308}"].map(|s| LiteralValue::Text(s.into()));
    let sheet = fixture(&values);
    let view = sheet.range_view(0, 0, values.len() - 1, 0);
    for pred in [
        CriteriaPredicate::Eq(LiteralValue::Number(2.0)),
        CriteriaPredicate::Ne(LiteralValue::Number(2.0)),
        CriteriaPredicate::Eq(values[3].clone()),
    ] {
        let mask = compute_criteria_mask(&view, 0, &pred).unwrap();
        for (i, cell) in values.iter().enumerate() {
            assert_eq!(
                mask.value(i),
                crate::builtins::utils::criteria_match(&pred, cell),
                "{pred:?}, {cell:?}"
            );
        }
    }
}

#[test]
fn wildcard_masks_do_not_fold_astral_letters() {
    let values = ["𐐀", "𐐨"].map(|s| LiteralValue::Text(s.into()));
    let sheet = fixture(&values);
    let view = sheet.range_view(0, 0, values.len() - 1, 0);
    let pred = parse_criteria(&LiteralValue::Text("𐐀*".into())).unwrap();
    let mask = compute_criteria_mask(&view, 0, &pred).unwrap();
    for (i, cell) in values.iter().enumerate() {
        assert_eq!(
            mask.value(i),
            crate::builtins::utils::criteria_match(&pred, cell),
            "{pred:?}, {cell:?}"
        );
    }
}

#[test]
fn wildcard_mask_cancelled_mid_scan_returns_no_partial_result_and_retries() {
    use std::sync::mpsc;
    use std::time::Duration;

    let (result_tx, result_rx) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        // Two chunks, well within the cache's byte and row limits.
        let values = vec![LiteralValue::Text("a".into()); 4_096];
        let mut ingest = IngestBuilder::new("S", 1, 2048, DateSystem::Excel1900);
        for value in &values {
            ingest.append_row(std::slice::from_ref(value)).unwrap();
        }
        let sheet = ingest.finish();
        let cache = CriteriaMaskCache::default();
        let view = sheet.range_view(0, 0, values.len() - 1, 0);
        let token = CancelToken::new();
        let cancelled = view.clone().with_cancel_token(Some(token.clone()));
        let pred = parse_criteria(&LiteralValue::Text("?".into())).unwrap();
        super::criteria_mask_test_hooks::CANCEL_AFTER_WILDCARD_CHUNK.set(Some(token.clone()));
        let result = cache.get_or_build(&cancelled, 0, &pred, (0, 0, 0), || {
            compute_criteria_mask(&cancelled, 0, &pred)
        });
        assert!(token.is_cancelled());
        assert!(result.is_none());
        result_tx.send(()).unwrap();
        let retry = cache
            .get_or_build(&view, 0, &pred, (0, 0, 0), || {
                compute_criteria_mask(&view, 0, &pred)
            })
            .unwrap();
        assert_eq!(retry.true_count(), values.len());
        let hit = cache
            .get_or_build(&view, 0, &pred, (0, 0, 0), || {
                panic!("retry was not cached")
            })
            .unwrap();
        assert!(Arc::ptr_eq(&hit, &retry));
    });
    result_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("the wildcard scan must return promptly");
    worker.join().unwrap();
}

/// A data-table projection neither hits, fills nor keys the mask cache or
/// the lookup-index cache (keying must not build its public sheet); its
/// mask is still computed, and plain views keep their cache hits.
#[test]
fn trial_projections_bypass_the_mask_and_lookup_caches() {
    use crate::engine::eval::data_table::TrialRecycle;
    use crate::engine::eval::trial_range_work::TrialRangeCounter;
    use crate::engine::lookup_index_cache::LookupAxis;
    use crate::engine::range_view::TrialPatch;
    use crate::engine::{Engine, EvalConfig};
    use crate::interpreter::VectorPredicate;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::BinaryOperator;
    use std::sync::atomic::Ordering::Relaxed;

    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    for row in 1..=100 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    let id = engine.graph.sheet_id_mut("Sheet1");
    let base = engine.arrow_sheet_by_id(id).unwrap();
    let work = Arc::new(TrialRangeCounter::default());
    let trial = base.range_view(0, 0, 99, 0).with_trial_overlay(
        vec![TrialPatch {
            row: 5,
            col: 0,
            value: OverlayValue::Number(-1.),
        }],
        TrialRecycle {
            snapshots: Default::default(),
            id,
        },
        Some(Arc::clone(&work)),
    );
    let plain = base.range_view(0, 0, 99, 0);

    // Masks: every projection request computes; the plain view's first
    // request then misses too (the projection stored nothing under its key)
    // and its second one hits.
    let cache = CriteriaMaskCache::default();
    let mask = Arc::new(BooleanArray::from(vec![true; 100]));
    let builds = Cell::new(0);
    let build = || {
        builds.set(builds.get() + 1);
        Some(Arc::clone(&mask))
    };
    let pred = CriteriaPredicate::Gt(1.);
    let rhs = LiteralValue::Number(1.);
    for _ in 0..2 {
        assert!(
            cache
                .get_or_build(&trial, 0, &pred, (0, 0, 0), build)
                .is_some()
        );
        let mut vector_build = build;
        let vector = VectorPredicate::Compare(BinaryOperator::Greater, &rhs);
        assert!(
            cache
                .vector(&trial, vector, (0, 0, 0), &mut vector_build)
                .is_some()
        );
    }
    assert_eq!(
        builds.get(),
        4,
        "every projection request computes its mask"
    );
    for _ in 0..2 {
        assert!(
            cache
                .get_or_build(&plain, 0, &pred, (0, 0, 0), build)
                .is_some()
        );
    }
    assert_eq!(builds.get(), 5, "a plain view hits after one build");

    // Lookup index: a live index for the same rectangle exists; the
    // projection must not be served it, and must not replace it.
    let axis = LookupAxis::ColumnInView(0);
    // The cache admits a key once it is requested again: warm it.
    let live = (0..4)
        .find_map(|_| engine.build_lookup_index_with_scc(&plain, axis, None))
        .expect("a live index over 100 rows");
    assert!(
        engine
            .build_lookup_index_with_scc(&trial, axis, None)
            .is_none()
    );
    let again = engine
        .build_lookup_index_with_scc(&plain, axis, None)
        .unwrap();
    assert!(Arc::ptr_eq(&live, &again), "the live index is still cached");

    assert_eq!(work.lazy_sheet_materializations.load(Relaxed), 0);
}
