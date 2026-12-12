//! Lifted arithmetic must publish exactly what a fresh scalar evaluation sees.
use super::common::arrow_eval_config;
use crate::engine::{CancelToken, Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue as V};
use formualizer_parse::parser::parse;
use std::sync::atomic::Ordering;

fn fixture(
    input: &[V],
    factor: f64,
    parallel: bool,
    family: bool,
    second: &str,
) -> Engine<TestWorkbook> {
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
    ingest.add_sheet("Sheet1", 4, 31);
    for (i, x) in input.iter().enumerate() {
        let d = if i == 0 { V::Number(factor) } else { V::Empty };
        ingest
            .append_row("Sheet1", &[x.clone(), V::Empty, V::Empty, d])
            .unwrap();
    }
    ingest.finish().unwrap();
    let mut builder = e.begin_bulk_ingest();
    let sheet = builder.add_sheet("Sheet1");
    for (col, formula) in [(2, "=A?*$D$1+1"), (3, second)] {
        let formulas = (1..=input.len() as u32)
            .map(|r| (r, col, parse(formula.replace('?', &r.to_string())).unwrap()))
            .collect::<Vec<_>>();
        builder.add_formulas(sheet, formulas);
    }
    builder.finish().unwrap();
    e
}

fn count(e: &Engine<TestWorkbook>) -> u64 {
    e.numeric_commits_for_test.load(Ordering::Relaxed)
}

fn check(e: &Engine<TestWorkbook>, input: &[V], factor: f64, second: &str) {
    let mut scalar = fixture(input, factor, false, false, second);
    scalar.evaluate_all().unwrap();
    for r in 1..=input.len() as u32 {
        for col in 2..=3 {
            let got = e.get_cell_value("Sheet1", r, col);
            let want = scalar.get_cell_value("Sheet1", r, col);
            match (&got, &want) {
                (Some(V::Number(a)), Some(V::Number(b))) => {
                    assert_eq!(a.to_bits(), b.to_bits(), "cell {r},{col}")
                }
                _ => assert_eq!(got, want, "cell {r},{col}"),
            }
            assert_eq!(
                e.debug_derived_format_0based("Sheet1", r - 1, col - 1),
                scalar.debug_derived_format_0based("Sheet1", r - 1, col - 1)
            );
            assert_eq!(
                e.debug_computed_overlay_format_0based("Sheet1", r - 1, col - 1),
                scalar.debug_computed_overlay_format_0based("Sheet1", r - 1, col - 1)
            );
        }
    }
}

#[test]
fn numeric_runs_publish_and_invalidate_successive_layers() {
    let second = "=B?*-2";
    for parallel in [false, true] {
        let mut input: Vec<_> = (1..=1024).map(|r| V::Number(r as f64)).collect();
        // Exact cancellation followed by multiplication by a negative.
        input[0] = V::Number(-0.5);
        input[1] = V::Number(-0.5 + f64::EPSILON);
        let mut e = fixture(&input, 2., parallel, true, second);
        e.debug_record_derived_format_0based("Sheet1", 101, 1, Some(crate::format::FormatId(5)));
        e.evaluate_all_cancellable(CancelToken::new()).unwrap();
        assert_eq!(count(&e), 2048, "parallel={parallel}");
        check(&e, &input, 2., second);
        assert_eq!(e.evaluate_all().unwrap().computed_vertices, 0);

        e.set_cell_value("Sheet1", 1, 4, V::Number(-3.)).unwrap();
        let cancelled = CancelToken::new();
        cancelled.cancel();
        assert!(e.evaluate_all_cancellable(cancelled).is_err());
        assert_eq!(count(&e), 2048);
        e.evaluate_all().unwrap();
        assert!(count(&e) > 2048);
        check(&e, &input, -3., second);

        // Active delta capture needs the ordinary effects path.
        let before = count(&e);
        e.set_cell_value("Sheet1", 1, 4, V::Number(4.)).unwrap();
        let (_, delta) = e.evaluate_all_with_delta().unwrap();
        assert_eq!(count(&e), before);
        assert_eq!(delta.changed_cells.len(), 2048);
        check(&e, &input, 4., second);

        input[510] = V::Number(-0.);
        e.set_cell_value("Sheet1", 511, 1, input[510].clone())
            .unwrap();
        assert_eq!(
            e.evaluate_cell("Sheet1", 511, 3).unwrap(),
            Some(V::Number(-2.))
        );
        e.evaluate_all().unwrap();
        check(&e, &input, 4., second);
        assert_eq!(e.evaluate_all().unwrap().computed_vertices, 0);
    }
}

#[test]
fn mixed_chunks_and_independent_units_keep_member_order() {
    for parallel in [false, true] {
        let mut input: Vec<_> = (1..=512).map(|r| V::Number(r as f64)).collect();
        let mut independent = fixture(&input, 2., parallel, true, "=A?>1");
        independent.evaluate_all().unwrap();
        check(&independent, &input, 2., "=A?>1");

        input[17] = V::Number(-0.);
        input[22] = V::Number(-0.5 + f64::EPSILON);
        input[32] = V::Number(f64::from_bits(1));
        input[40] = V::Number(f64::MAX);
        input[200] = V::Text("no".into());
        input[201] = V::Error(ExcelError::new(ExcelErrorKind::Div));
        input[302] = V::Empty;
        input[311] = V::Boolean(true);
        for second in ["=B?*2", "=A?>1"] {
            let mut e = fixture(&input, 2., parallel, true, second);
            e.evaluate_all_cancellable(CancelToken::new()).unwrap();
            assert_eq!(count(&e), 0);
            check(&e, &input, 2., second);
            e.set_cell_value("Sheet1", 1, 4, V::Number(-0.)).unwrap();
            e.evaluate_all().unwrap();
            check(&e, &input, -0., second);
        }
    }
}
