//! With `EvalConfig::skip_unchanged_literal_writes`, re-sending an input a cell
//! already holds is a no-op end to end: nothing is journalled, no dependent is dirtied, and undo history is
//! unaffected. See `Engine::is_unchanged_literal_write`.

use formualizer_common::ExcelError;
use formualizer_workbook::{
    BulkCellTag, CellBatch, ColumnData, CustomFnOptions, LiteralValue, Workbook, WorkbookConfig,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const SHEET: &str = "Sheet1";

fn workbook(changelog: bool) -> (Workbook, Arc<AtomicUsize>) {
    let mut config = WorkbookConfig::ephemeral();
    config.enable_changelog = changelog;
    config.eval.skip_unchanged_literal_writes = true;
    let mut wb = Workbook::new_with_config(config);

    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    wb.register_custom_function(
        "myfn",
        CustomFnOptions::default(),
        Arc::new(
            move |args: &[LiteralValue]| -> Result<LiteralValue, ExcelError> {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(args.first().cloned().unwrap_or(LiteralValue::Empty))
            },
        ),
    )
    .unwrap();

    (wb, calls)
}

/// A1 literal, B1 `=A1*2`, C1 `=MYFN(B1)` — evaluated once.
fn build(wb: &mut Workbook) {
    wb.set_value(SHEET, 1, 1, LiteralValue::Number(3.0))
        .unwrap();
    wb.set_formula(SHEET, 1, 2, "=A1*2").unwrap();
    wb.set_formula(SHEET, 1, 3, "=MYFN(B1)").unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value(SHEET, 1, 2), Some(LiteralValue::Number(6.0)));
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(6.0)));
}

fn unchanged_write_does_not_recompute(changelog: bool) {
    let (mut wb, calls) = workbook(changelog);
    build(&mut wb);
    let baseline = calls.load(Ordering::SeqCst);
    assert_eq!(baseline, 1);

    wb.set_value(SHEET, 1, 1, LiteralValue::Number(3.0))
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline);
    assert_eq!(wb.get_value(SHEET, 1, 2), Some(LiteralValue::Number(6.0)));
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(6.0)));

    wb.set_value(SHEET, 1, 1, LiteralValue::Number(4.0))
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline + 1);
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(8.0)));
}

#[test]
fn unchanged_set_value_is_a_no_op_without_changelog() {
    unchanged_write_does_not_recompute(false);
}

#[test]
fn unchanged_set_value_is_a_no_op_with_changelog() {
    unchanged_write_does_not_recompute(true);
}

#[test]
fn unchanged_write_inside_an_action_is_a_no_op() {
    let (mut wb, calls) = workbook(true);
    build(&mut wb);
    let baseline = calls.load(Ordering::SeqCst);

    wb.action("rewrite-inputs", |action| {
        action.set_value(SHEET, 1, 1, LiteralValue::Number(3.0))
    })
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline);
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(6.0)));

    wb.action("change-inputs", |action| {
        action.set_value(SHEET, 1, 1, LiteralValue::Number(5.0))
    })
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline + 1);
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(10.0)));
}

#[test]
fn unchanged_batch_cells_are_dropped_from_set_values() {
    let (mut wb, calls) = workbook(true);
    build(&mut wb);
    let baseline = calls.load(Ordering::SeqCst);

    // A1 keeps its value; A2 is new, and feeds nothing.
    wb.set_values(
        SHEET,
        1,
        1,
        &[
            vec![LiteralValue::Number(3.0)],
            vec![LiteralValue::Number(9.0)],
        ],
    )
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline);
    assert_eq!(wb.get_value(SHEET, 2, 1), Some(LiteralValue::Number(9.0)));
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(6.0)));
}

/// An unchanged write between a real change and an undo must leave history
/// intact. One undo reaches the last real edit.
#[test]
fn undo_after_an_unchanged_write_keeps_history_intact() {
    let (mut wb, _calls) = workbook(true);
    build(&mut wb);

    wb.action("change", |action| {
        action.set_value(SHEET, 1, 1, LiteralValue::Number(5.0))
    })
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value(SHEET, 1, 1), Some(LiteralValue::Number(5.0)));

    wb.action("rewrite-same", |action| {
        action.set_value(SHEET, 1, 1, LiteralValue::Number(5.0))
    })
    .unwrap();

    wb.undo().unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value(SHEET, 1, 1), Some(LiteralValue::Number(3.0)));
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(6.0)));

    wb.redo().unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value(SHEET, 1, 1), Some(LiteralValue::Number(5.0)));
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(10.0)));
}

/// The fast path keys on the vertex kind, so a formula cell overwritten with a
/// literal equal to its own cached result must still become a literal.
#[test]
fn overwriting_a_formula_with_its_cached_result_is_not_skipped() {
    let (mut wb, _calls) = workbook(true);
    build(&mut wb);

    wb.set_value(SHEET, 1, 2, LiteralValue::Number(6.0))
        .unwrap();
    wb.set_value(SHEET, 1, 1, LiteralValue::Number(10.0))
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.get_value(SHEET, 1, 2),
        Some(LiteralValue::Number(6.0)),
        "B1 must be a literal now, not =A1*2"
    );
}

#[test]
fn unchanged_set_values_without_changelog_keeps_dependents_clean() {
    let (mut wb, calls) = workbook(false);
    build(&mut wb);
    let baseline = calls.load(Ordering::SeqCst);

    wb.set_values(SHEET, 1, 1, &[vec![LiteralValue::Number(3.0)]])
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline);

    wb.set_values(SHEET, 1, 1, &[vec![LiteralValue::Number(7.0)]])
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline + 1);
    assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(14.0)));
}

#[test]
fn unchanged_write_range_cells_are_dropped() {
    use formualizer_workbook::traits::CellData;
    use std::collections::BTreeMap;
    for changelog in [false, true] {
        let (mut wb, calls) = workbook(changelog);
        build(&mut wb);
        let baseline = calls.load(Ordering::SeqCst);

        let mut cells = BTreeMap::new();
        cells.insert((1, 1), CellData::from_value(3.0));
        wb.write_range(SHEET, (1, 1), cells).unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            baseline,
            "changelog={changelog}"
        );

        let mut cells = BTreeMap::new();
        cells.insert((1, 1), CellData::from_value(4.0));
        wb.write_range(SHEET, (1, 1), cells).unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            baseline + 1,
            "changelog={changelog}"
        );
        assert_eq!(wb.get_value(SHEET, 1, 3), Some(LiteralValue::Number(8.0)));
    }
}

/// Text and booleans take the fast path too; errors and dates never do.
#[test]
fn only_plain_scalar_literals_are_skipped() {
    let (mut wb, calls) = workbook(true);
    wb.set_value(SHEET, 1, 1, LiteralValue::Text("x".into()))
        .unwrap();
    wb.set_formula(SHEET, 1, 3, "=MYFN(A1)").unwrap();
    wb.evaluate_all().unwrap();
    let baseline = calls.load(Ordering::SeqCst);

    wb.set_value(SHEET, 1, 1, LiteralValue::Text("x".into()))
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline);

    wb.set_value(SHEET, 1, 1, LiteralValue::Boolean(true))
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline + 1);
    wb.set_value(SHEET, 1, 1, LiteralValue::Boolean(true))
        .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), baseline + 1);
}

#[test]
fn registered_function_refreshes_on_same_input() {
    let (mut wb, _) = workbook(false);
    wb.set_value(SHEET, 1, 1, LiteralValue::Number(4.)).unwrap();
    wb.set_formula(SHEET, 1, 2, "=FRESH_FN(A1)").unwrap();
    wb.evaluate_all().unwrap();
    assert!(
        matches!(wb.get_value(SHEET,1,2),Some(LiteralValue::Error(e)) if e.kind==formualizer_common::ExcelErrorKind::Name)
    );
    wb.register_custom_function(
        "FRESH_FN",
        CustomFnOptions::default(),
        Arc::new(|_: &[LiteralValue]| Ok(LiteralValue::Number(42.))),
    )
    .unwrap();
    wb.set_value(SHEET, 1, 1, LiteralValue::Number(4.)).unwrap();
    let (_, delta) = wb.evaluate_all_with_delta().unwrap();
    assert!(!delta.is_empty());
    assert_eq!(wb.get_value(SHEET, 1, 2), Some(LiteralValue::Number(42.)));
}

#[test]
fn identical_resend_preserves_redo_and_audit_log() {
    for logged in [false, true] {
        for action in [false, true] {
            let (mut wb, _) = workbook(logged);
            for n in [1., 2.] {
                wb.action("change", |a| {
                    a.set_value(SHEET, 1, 1, LiteralValue::Number(n))
                })
                .unwrap();
            }
            wb.undo().unwrap();
            let seq = wb.changelog().next_seq();
            let len = wb.changelog().len();
            if action {
                wb.action("resend", |a| {
                    a.set_value(SHEET, 1, 1, LiteralValue::Number(1.))
                })
                .unwrap();
            } else {
                wb.set_value(SHEET, 1, 1, LiteralValue::Number(1.)).unwrap();
            }
            assert_eq!(wb.changelog().len(), len);
            assert_eq!(wb.changelog().next_seq(), seq);
            wb.redo().unwrap();
            assert_eq!(wb.get_value(SHEET, 1, 1), Some(LiteralValue::Number(2.)));
        }
    }
}

/// By default a rewrite reruns a stateful callback and is an edit in history.
#[test]
fn default_rewrites_refresh_dependents_and_are_logged() {
    for logged in [false, true] {
        let config = WorkbookConfig::ephemeral().with_changelog(logged);
        let mut wb = Workbook::new_with_config(config);
        let calls = AtomicUsize::new(0);
        wb.register_custom_function(
            "READ_STATE",
            CustomFnOptions {
                deterministic: false,
                ..Default::default()
            },
            Arc::new(move |_: &[LiteralValue]| {
                let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(LiteralValue::Number(call as f64))
            }),
        )
        .unwrap();
        wb.set_value(SHEET, 1, 1, LiteralValue::Number(4.)).unwrap();
        wb.set_formula(SHEET, 1, 2, "=READ_STATE(A1)").unwrap();
        wb.evaluate_all().unwrap();

        let resends: [fn(&mut Workbook); 3] = [
            |wb| wb.set_value(SHEET, 1, 1, LiteralValue::Number(4.)).unwrap(),
            |wb| {
                wb.set_values(SHEET, 1, 1, &[vec![LiteralValue::Number(4.)]])
                    .unwrap();
            },
            |wb| {
                wb.action("resend", |a| {
                    a.set_value(SHEET, 1, 1, LiteralValue::Number(4.))
                })
                .unwrap()
            },
        ];
        for (i, resend) in resends.into_iter().enumerate() {
            let len = wb.changelog().len();
            resend(&mut wb);
            assert_eq!(wb.changelog().len() > len, logged);
            let (_, delta) = wb.evaluate_all_with_delta().unwrap();
            assert!(!delta.is_empty());
            assert_eq!(
                wb.get_value(SHEET, 1, 2),
                Some(LiteralValue::Number(i as f64 + 2.))
            );
        }

        // A rewrite is an edit, so it drops redo.
        for n in [1., 2.] {
            wb.action("change", |a| {
                a.set_value(SHEET, 1, 1, LiteralValue::Number(n))
            })
            .unwrap();
        }
        wb.undo().unwrap();
        wb.action("resend", |a| {
            a.set_value(SHEET, 1, 1, LiteralValue::Number(1.))
        })
        .unwrap();
        wb.redo().unwrap();
        assert_eq!(wb.get_value(SHEET, 1, 1), Some(LiteralValue::Number(1.)));
    }
}

fn number_batch<'a>(
    rows: &'a [u32],
    cols: &'a [u32],
    tags: &'a [u8],
    numbers: &'a [f64],
) -> CellBatch<'a> {
    CellBatch {
        rows,
        cols,
        tags,
        numbers,
        text_bytes: &[],
        text_offsets: &[],
    }
}

/// Every bulk method leaves history alone when it changes nothing, and still
/// clears redo when it changes something.
#[test]
fn bulk_resends_follow_the_same_history_rule() {
    /// Writes a number to A1 and returns whether history was cleared.
    type Send = fn(&mut Workbook, f64) -> bool;
    const NUMBER: u8 = BulkCellTag::Number as u8;
    let sends: [(&str, Send); 3] = [
        ("set_values", |wb, n| {
            wb.set_values(SHEET, 1, 1, &[vec![LiteralValue::Number(n)]])
                .unwrap()
                .history_cleared
        }),
        ("set_columns", |wb, n| {
            let column = ColumnData::Float64 {
                values: &[n],
                validity: None,
            };
            wb.set_columns(SHEET, 1, 1, &[column])
                .unwrap()
                .history_cleared
        }),
        ("set_cells", |wb, n| {
            wb.set_cells(SHEET, &number_batch(&[1], &[1], &[NUMBER], &[n]))
                .unwrap()
                .history_cleared
        }),
    ];
    for logged in [false, true] {
        for (name, send) in sends {
            for (value, after_redo) in [(1., 2.), (3., 3.)] {
                let (mut wb, calls) = workbook(logged);
                build(&mut wb);
                for n in [1., 2.] {
                    wb.action("change", |a| {
                        a.set_value(SHEET, 1, 1, LiteralValue::Number(n))
                    })
                    .unwrap();
                }
                wb.undo().unwrap();
                wb.evaluate_all().unwrap();
                let (seq, called) = (wb.changelog().next_seq(), calls.load(Ordering::SeqCst));

                let cleared = send(&mut wb, value);
                wb.evaluate_all().unwrap();
                let context = format!("{name}, value={value}, logged={logged}");
                let changed = value != 1.;
                assert_eq!(cleared, changed && !logged, "{context}");
                assert_eq!(
                    wb.changelog().next_seq() != seq,
                    changed && logged,
                    "{context}"
                );
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    called + usize::from(changed),
                    "{context}"
                );
                // A cleared history refuses redo; an empty one does nothing.
                let _ = wb.redo();
                assert_eq!(
                    wb.get_value(SHEET, 1, 1),
                    Some(LiteralValue::Number(after_redo)),
                    "{context}"
                );
            }
        }
    }
}

/// The last write to a repeated cell wins even when it matches the old value.
#[test]
fn repeated_cells_in_a_batch_keep_the_last_write() {
    const NUMBER: u8 = BulkCellTag::Number as u8;
    for logged in [false, true] {
        for (first, last) in [(2., 1.), (1., 2.), (1., 1.)] {
            let (mut wb, _) = workbook(logged);
            wb.set_value(SHEET, 1, 1, LiteralValue::Number(1.)).unwrap();
            wb.set_cells(
                SHEET,
                &number_batch(&[1, 1], &[1, 1], &[NUMBER; 2], &[first, last]),
            )
            .unwrap();
            assert_eq!(
                wb.get_value(SHEET, 1, 1),
                Some(LiteralValue::Number(last)),
                "{first} then {last}, logged={logged}"
            );
        }
    }
}

/// An action that writes nothing clears redo in both logging modes. One whose
/// only writes were skipped does not (`identical_resend_preserves_redo_and_audit_log`).
#[test]
fn explicitly_empty_action_clears_redo() {
    for logged in [false, true] {
        let (mut wb, _) = workbook(logged);
        for n in [1., 2.] {
            wb.action("change", |a| {
                a.set_value(SHEET, 1, 1, LiteralValue::Number(n))
            })
            .unwrap();
        }
        wb.undo().unwrap();
        wb.action("empty", |_| Ok(())).unwrap();
        wb.redo().unwrap();
        assert_eq!(
            wb.get_value(SHEET, 1, 1),
            Some(LiteralValue::Number(1.)),
            "logged={logged}"
        );
    }
}
