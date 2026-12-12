//! Growing SUM runs must have exactly the scalar's values across edits.
use super::common::arrow_eval_config;
use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue as V};
use formualizer_parse::parser::parse;
use std::sync::atomic::Ordering;

fn sums(input: &[V], family: bool, parallel: bool, parenthesized: bool) -> Engine<TestWorkbook> {
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_execution: family,
            enable_parallel: parallel,
            max_threads: Some(4),
            ..arrow_eval_config()
        },
    );
    let mut ingest = e.begin_bulk_ingest_arrow();
    ingest.add_sheet("Sheet1", 2, 31);
    for value in input {
        ingest
            .append_row("Sheet1", &[value.clone(), V::Empty])
            .unwrap();
    }
    ingest.finish().unwrap();
    // Ingest a single family. Incremental formula creation may leave a
    // short tail of independent cells outside the schedule's run.
    let mut builder = e.begin_bulk_ingest();
    let sheet = builder.add_sheet("Sheet1");
    let formulas: Vec<_> = (1..=input.len() as u32)
        .map(|r| {
            let f = if parenthesized {
                format!("=(SUM(A$1:A{r}))")
            } else {
                format!("=SUM(A$1:A{r})")
            };
            (r, 2, parse(f).unwrap())
        })
        .collect();
    builder.add_formulas(sheet, formulas);
    builder.finish().unwrap();
    e
}

fn rows(e: &Engine<TestWorkbook>) -> u64 {
    e.growing_sum_rows_for_test.load(Ordering::Relaxed)
}

#[test]
fn adaptive_probe_keeps_short_scans_inline_and_long_scans_parallel() {
    use crate::engine::eval::PARALLEL_LAYER_DISPATCHES;

    for n in [2, 4, 12, 256, 257] {
        let mut e = sums(&vec![V::Number(1.); n], true, true, false);
        assert!(e.thread_pool().is_some());
        e.evaluate_all().unwrap();
        e.set_cell_value("Sheet1", 1, 1, V::Number(2.)).unwrap();
        let before = rows(&e);
        PARALLEL_LAYER_DISPATCHES.set(0);
        e.evaluate_all().unwrap();
        assert_eq!(
            PARALLEL_LAYER_DISPATCHES.get(),
            usize::from(n > 256),
            "n={n}"
        );
        assert_eq!(rows(&e) - before, n as u64);
        assert_eq!(
            e.get_cell_value("Sheet1", n as u32, 2),
            Some(V::Number(n as f64 + 1.))
        );
    }
}

#[test]
fn one_pass_across_probe_and_parallel_chunks() {
    for parallel in [false, true] {
        for n in [255u32, 256, 257, 1025] {
            let input: Vec<_> = (1..=n).map(|i| V::Number(i as f64)).collect();
            let mut e = sums(&input, true, parallel, false);
            assert_eq!(e.thread_pool().is_some(), parallel);
            e.evaluate_all().unwrap();
            assert_eq!(rows(&e), u64::from(n), "n={n} parallel={parallel}");
            for r in [1, n / 2, n - 1, n] {
                let before = rows(&e);
                e.set_cell_value("Sheet1", r, 1, V::Number(r as f64 + 1.))
                    .unwrap();
                let (_, delta) = e.evaluate_all_with_delta().unwrap();
                let mut changed: Vec<_> = delta
                    .changed_cells
                    .iter()
                    .map(|c| {
                        let (_, row, col) = c.to_excel_1based();
                        (row, col)
                    })
                    .collect();
                changed.sort_unstable();
                assert_eq!(changed, (r..=n).map(|i| (i, 2)).collect::<Vec<_>>());
                if r < n {
                    assert_eq!(
                        rows(&e) - before,
                        u64::from(n),
                        "n={n} r={r} parallel={parallel}"
                    );
                }
            }
            assert_eq!(
                e.get_cell_value("Sheet1", n, 2),
                Some(V::Number((n * (n + 1) / 2 + 4) as f64))
            );
            assert_eq!(e.evaluate_all().unwrap().computed_vertices, 0);
        }
    }
}

#[test]
fn edits_match_fresh_scalar_by_bits_and_error_order() {
    for (parallel, parenthesized) in [(false, false), (true, false), (true, true)] {
        let mut input = vec![V::Empty; 270];
        // A visible zero still has a nonzero running total. Blanks and text
        // must not change the last addition that caused cancellation.
        input[0] = V::Number(-0.);
        input[1] = V::Number(1.);
        input[2] = V::Number(-1. + f64::EPSILON);
        input[4] = V::Text("53".into());
        input[5] = V::Boolean(true);
        input[6] = V::Number(1.);
        input[30] = V::Number(1e16);
        input[31] = V::Number(1.);
        input[32] = V::Number(-1e16);
        input[33] = V::Number(1.);
        input[256] = V::Error(ExcelError::new(ExcelErrorKind::Na));
        let mut e = sums(&input, true, parallel, parenthesized);
        e.debug_record_derived_format_0based("Sheet1", 1, 1, Some(crate::format::FormatId(5)));
        for edit in [
            None,
            Some((1, V::Number(2.))),
            Some((126, V::Error(ExcelError::new(ExcelErrorKind::Div)))),
            Some((126, V::Number(-0.))),
            Some((257, V::Number(0.25))),
            Some((270, V::Number(-1.))),
        ] {
            if let Some((r, value)) = edit {
                input[r as usize - 1] = value.clone();
                e.set_cell_value("Sheet1", r, 1, value).unwrap();
            }
            e.evaluate_all().unwrap();
            let mut oracle = sums(&input, false, false, parenthesized);
            oracle.evaluate_all().unwrap();
            for row in 1..=input.len() as u32 {
                let got = e.get_cell_value("Sheet1", row, 2);
                let want = oracle.get_cell_value("Sheet1", row, 2);
                match (&got, &want) {
                    (Some(V::Number(a)), Some(V::Number(b))) => {
                        assert_eq!(a.to_bits(), b.to_bits(), "row {row}")
                    }
                    _ => assert_eq!(got, want, "row {row}"),
                }
                assert_eq!(
                    e.debug_derived_format_0based("Sheet1", row - 1, 1),
                    oracle.debug_derived_format_0based("Sheet1", row - 1, 1)
                );
            }
        }
        assert!(rows(&e) > 0);
    }
}

#[test]
fn only_growing_single_column_sums_scan_computed_overlays() {
    const N: u32 = 263;
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            enable_parallel: true,
            max_threads: Some(4),
            ..arrow_eval_config()
        },
    );
    e.set_cell_value("Sheet1", 1, 1, V::Number(1.)).unwrap();
    let mut builder = e.begin_bulk_ingest();
    let sheet = builder.add_sheet("Sheet1");
    let mut batch = Vec::new();
    for r in 1..=N {
        for (i, f) in [
            "=$A$1*2".to_owned(),
            "=$A$1*3".to_owned(),
            format!("=SUM(B$1:B{r})"),
            format!("=SUM(C$1:C{r})"),
            format!("=SUM(B$1:C{r})"),
            format!("=SUM(B$1:B{r},C{r})"),
            format!("=AVERAGE(C$1:C{r})"),
        ]
        .into_iter()
        .enumerate()
        {
            batch.push((r, i as u32 + 2, parse(f).unwrap()));
        }
    }
    builder.add_formulas(sheet, batch);
    builder.finish().unwrap();
    for factor in [1., -2.] {
        if factor != 1. {
            e.set_cell_value("Sheet1", 1, 1, V::Number(factor)).unwrap();
        }
        let before = rows(&e);
        e.evaluate_all().unwrap();
        assert_eq!(rows(&e) - before, u64::from(N) * 2);
        for r in 1..=N {
            for (i, expected) in [2 * r, 3 * r, 5 * r, 2 * r + 3, 3].into_iter().enumerate() {
                assert_eq!(
                    e.get_cell_value("Sheet1", r, 4 + i as u32),
                    Some(V::Number(factor * expected as f64))
                );
            }
        }
    }
}

#[test]
fn injected_panic_discards_partial_scan() {
    let mut e = sums(&vec![V::Number(1.); 257], true, true, false);
    e.panic_kernel_after_member.store(255, Ordering::SeqCst);
    e.evaluate_all().unwrap();
    assert_eq!(
        e.panic_kernel_after_member.load(Ordering::SeqCst),
        usize::MAX
    );
    for row in 1..=257 {
        let Some(V::Error(err)) = e.get_cell_value("Sheet1", row, 2) else {
            panic!("partial value at {row}")
        };
        assert!(
            matches!(err.extra(), formualizer_common::ExcelErrorExtra::FunctionPanicked { function, .. } if function == "SUM")
        );
    }
    e.set_cell_value("Sheet1", 1, 1, V::Number(2.)).unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 257, 2), Some(V::Number(258.)));
}
