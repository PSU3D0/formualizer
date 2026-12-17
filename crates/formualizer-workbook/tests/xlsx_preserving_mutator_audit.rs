//! The mutation contract of a source-preserving workbook, method by method.
//!
//! Every public method of `Workbook` and `WorkbookAction` that takes
//! `&mut self` is in exactly one bucket, and is called here on a workbook
//! opened with `Workbook::open_preserving` to show that it behaves as its
//! bucket says:
//!
//! - **write**: a cell-content write. It is checked against the source
//!   before the engine sees it; accepted, the overlay and the engine agree;
//!   refused, neither changed.
//! - **refuse**: not available while the source is attached. Nothing changes.
//! - **invalidate**: something the package cannot express. The call works as
//!   on any workbook, the source is released with a reason, and the
//!   synthesized export still writes the workbook's values.
//! - **pass**: a full evaluation. The workbook can be saved afterwards.
//! - **partial**: an evaluation of some cells. It never makes the workbook
//!   saveable.
//! - **dirty**: a setting results depend on. A full pass is needed again.
//! - **neutral**: nothing a save depends on.
//!
//! The list is checked against `public-api/formualizer-workbook.txt`: a new
//! `&mut self` method fails this test until it is classified and exercised.
#![cfg(feature = "xlsx-recalc")]
mod support {
    pub mod source_xlsx;
}
use formualizer_common::{LiteralValue, RangeAddress};
use formualizer_eval::engine::{
    CancelToken, DeterministicMode, EvalDeltaCompatibilityPolicy, EvaluationStop, EvaluationTarget,
    TemporalEgress,
};
use formualizer_workbook::traits::NamedRangeScope;
use formualizer_workbook::{
    CellBatch, CellData, ColumnData, CustomFnOptions, IoError, LoadStrategy, NativeXlsxAdapter,
    PreservationState, SpreadsheetReader, SpreadsheetWriter, WasmFunctionSpec, Workbook,
    WorkbookConfig, XlsxCellContent, XlsxCellEdit,
};
use std::collections::{BTreeMap, BTreeSet};
use support::source_xlsx::*;

const SNAPSHOT: &str = include_str!("../../../public-api/formualizer-workbook.txt");
const SHEET_NAME: &str = "Data";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bucket {
    Write,
    Refuse,
    Invalidate,
    Pass,
    Partial,
    Dirty,
    Neutral,
    /// The call itself ends preservation, by design.
    Detach,
    /// A provided trait method `Workbook` does not implement: it panics on
    /// any workbook, before it could change one.
    Unimplemented,
}
use Bucket::*;

/// Which `impl` a method is in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Owner {
    Workbook,
    Action,
    Writer,
}

/// A table with a header, a defined name and three formulas: something for
/// every kind of call to act on.
fn fixture() -> Vec<u8> {
    book(
        &[Ws::new(
            SHEET_NAME,
            vec![
                text("A1", "Item"),
                text("B1", "Amount"),
                text("A2", "a"),
                num("B2", 2.0),
                text("A3", "b"),
                num("B3", 3.0),
                num("D1", 10.0),
                formula("E1", "D1*2"),
                formula("E2", "SUM(Sales[Amount])"),
                formula("E3", "Rate+1"),
                num("D5", 7.0),
            ],
        )
        .table(table_xml(1, "Sales", "A1:B3", &["Item", "Amount"], false))],
        "<definedName name=\"Rate\">Data!$D$5</definedName>",
    )
}
fn n(v: f64) -> LiteralValue {
    LiteralValue::Number(v)
}
/// A clean workbook, two passes in, with one cell edited.
fn fresh() -> Workbook {
    let mut wb = Workbook::open_preserving(fixture(), Default::default()).expect("opened");
    wb.evaluate_all().unwrap();
    wb.set_value(SHEET_NAME, 1, 4, n(11.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(wb.preservation_status().state, PreservationState::Clean);
    wb
}
fn cell(value: f64) -> CellData {
    CellData {
        value: Some(n(value)),
        formula: None,
        style: None,
    }
}
fn formula_cell(text: &str) -> CellData {
    CellData {
        value: None,
        formula: Some(text.into()),
        style: None,
    }
}
fn target() -> Vec<EvaluationTarget> {
    vec![EvaluationTarget::Cell {
        sheet: SHEET_NAME.into(),
        row: 1,
        col: 5,
    }]
}
fn values(wb: &Workbook) -> Vec<Option<LiteralValue>> {
    (1..=6)
        .flat_map(|row| (1..=6).map(move |col| (row, col)))
        .map(|(row, col)| wb.get_value(SHEET_NAME, row, col))
        .collect()
}
/// What a save depends on.
#[derive(Debug, PartialEq)]
struct Standing {
    state: PreservationState,
    pass: u32,
    edits: usize,
    blocked: Option<String>,
    values: Vec<Option<LiteralValue>>,
    attached: bool,
}
fn standing(wb: &Workbook) -> Standing {
    let status = wb.preservation_status();
    Standing {
        state: status.state,
        pass: status.pass,
        edits: status.edits,
        blocked: status.save_blocked_by,
        values: values(wb),
        attached: wb.has_preserving_sink(),
    }
}
/// Every edited cell holds in the engine what the overlay says it holds.
#[track_caller]
fn assert_overlay_is_engine(wb: &Workbook, method: &str) {
    for edit in wb.preserving_edits() {
        let held = wb
            .get_value(&edit.sheet, edit.row, edit.col)
            .unwrap_or(LiteralValue::Empty);
        let expected = match &edit.content {
            XlsxCellContent::Number(v) => n(*v),
            XlsxCellContent::Text(v) => LiteralValue::Text(v.clone()),
            XlsxCellContent::Boolean(v) => LiteralValue::Boolean(*v),
            XlsxCellContent::Clear => LiteralValue::Empty,
            other => panic!("{method}: unexpected overlay content {other:?}"),
        };
        assert_eq!(held, expected, "{method}: R{}C{}", edit.row, edit.col);
    }
}

type Call = fn(&mut Workbook);
struct Method {
    owner: Owner,
    name: &'static str,
    bucket: Bucket,
    /// The call, on a clean preserving workbook.
    call: Option<Call>,
    /// For a write: the same call on a cell the source refuses.
    refused: Option<Call>,
}
const fn m(owner: Owner, name: &'static str, bucket: Bucket, call: Call) -> Method {
    Method {
        owner,
        name,
        bucket,
        call: Some(call),
        refused: None,
    }
}
const fn write(owner: Owner, name: &'static str, call: Call, refused: Call) -> Method {
    Method {
        owner,
        name,
        bucket: Write,
        call: Some(call),
        refused: Some(refused),
    }
}
/// A method this build does not compile (its feature is off).
#[allow(dead_code)] // every feature on: nothing is absent
const fn absent(owner: Owner, name: &'static str, bucket: Bucket) -> Method {
    Method {
        owner,
        name,
        bucket,
        call: None,
        refused: None,
    }
}
fn expect_unsupported<T: std::fmt::Debug>(result: Result<T, IoError>) {
    assert!(
        matches!(result, Err(IoError::Unsupported { .. })),
        "expected a refusal, got {result:?}"
    );
}
fn missing_function(_: &[LiteralValue]) -> Result<LiteralValue, formualizer_common::ExcelError> {
    Ok(n(1.0))
}
fn wasm_spec() -> WasmFunctionSpec {
    WasmFunctionSpec::new("module", "export", 1)
}

/// B2 is a table body cell (editable); B1 is the table's header (refused).
fn methods() -> Vec<Method> {
    use Owner::{Action, Workbook as Wb, Writer};
    vec![
        // ---- cell-content writes
        write(
            Wb,
            "set_value",
            |wb| wb.set_value(SHEET_NAME, 2, 2, n(5.0)).unwrap(),
            |wb| expect_unsupported(wb.set_value(SHEET_NAME, 1, 2, n(5.0))),
        ),
        write(
            Wb,
            "set_values",
            |wb| {
                wb.set_values(SHEET_NAME, 2, 2, &[vec![n(5.0)], vec![n(6.0)]])
                    .unwrap();
            },
            |wb| expect_unsupported(wb.set_values(SHEET_NAME, 1, 2, &[vec![n(5.0)], vec![n(6.0)]])),
        ),
        write(
            Wb,
            "write_range",
            |wb| {
                Workbook::write_range(wb, SHEET_NAME, (2, 2), [((2, 2), cell(5.0))].into()).unwrap()
            },
            |wb| {
                let cells: BTreeMap<_, _> = [((2, 2), cell(5.0)), ((1, 2), cell(6.0))].into();
                expect_unsupported(Workbook::write_range(wb, SHEET_NAME, (1, 2), cells));
                let cells: BTreeMap<_, _> =
                    [((2, 2), cell(5.0)), ((6, 6), formula_cell("=1"))].into();
                expect_unsupported(Workbook::write_range(wb, SHEET_NAME, (2, 2), cells));
            },
        ),
        write(
            Wb,
            "set_columns",
            |wb| {
                let column = [ColumnData::Float64 {
                    values: &[5.0, 6.0],
                    validity: None,
                }];
                wb.set_columns(SHEET_NAME, 2, 2, &column).unwrap();
            },
            |wb| {
                let column = [ColumnData::Float64 {
                    values: &[5.0, 6.0],
                    validity: None,
                }];
                expect_unsupported(wb.set_columns(SHEET_NAME, 1, 2, &column));
            },
        ),
        write(
            Wb,
            "set_cells",
            |wb| {
                let batch = CellBatch {
                    rows: &[2, 3],
                    cols: &[2, 2],
                    tags: &[1, 1],
                    numbers: &[5.0, 6.0],
                    text_bytes: &[],
                    text_offsets: &[0],
                };
                wb.set_cells(SHEET_NAME, &batch).unwrap();
            },
            |wb| {
                let batch = CellBatch {
                    rows: &[2, 1],
                    cols: &[2, 2],
                    tags: &[1, 1],
                    numbers: &[5.0, 6.0],
                    text_bytes: &[],
                    text_offsets: &[0],
                };
                expect_unsupported(wb.set_cells(SHEET_NAME, &batch));
            },
        ),
        #[cfg(feature = "arrow")]
        write(
            Wb,
            "set_record_batches",
            record_batches::accepted,
            record_batches::refused,
        ),
        #[cfg(not(feature = "arrow"))]
        absent(Wb, "set_record_batches", Write),
        write(
            Wb,
            "action",
            |wb| {
                wb.action("audit", |tx| tx.set_value(SHEET_NAME, 2, 2, n(5.0)))
                    .unwrap()
            },
            |wb| {
                expect_unsupported(wb.action("audit", |tx| tx.set_value(SHEET_NAME, 1, 2, n(5.0))))
            },
        ),
        write(
            Wb,
            "apply_preserving_edits",
            |wb| {
                wb.apply_preserving_edits(&[XlsxCellEdit {
                    sheet: SHEET_NAME.into(),
                    row: 2,
                    col: 2,
                    content: XlsxCellContent::Number(5.0),
                }])
                .unwrap()
            },
            |wb| {
                expect_unsupported(wb.apply_preserving_edits(&[
                    XlsxCellEdit {
                        sheet: SHEET_NAME.into(),
                        row: 2,
                        col: 2,
                        content: XlsxCellContent::Number(5.0),
                    },
                    XlsxCellEdit {
                        sheet: SHEET_NAME.into(),
                        row: 1,
                        col: 2,
                        content: XlsxCellContent::Number(6.0),
                    },
                ]))
            },
        ),
        write(
            Wb,
            "revert_preserving_cell",
            // The edit `fresh` made is undone: the overlay shrinks with the
            // engine, and a cell that was not edited is not touched.
            |wb| assert!(wb.revert_preserving_cell(SHEET_NAME, 1, 4).unwrap()),
            |wb| {
                assert!(!wb.revert_preserving_cell(SHEET_NAME, 2, 2).unwrap());
                expect_unsupported(wb.set_value(SHEET_NAME, 1, 2, n(5.0)));
            },
        ),
        write(
            Action,
            "set_value",
            |wb| {
                wb.action("audit", |tx| tx.set_value(SHEET_NAME, 3, 2, n(8.0)))
                    .unwrap()
            },
            |wb| {
                // Nothing of an action that fails is kept, in the engine or
                // in the overlay.
                expect_unsupported(wb.action("audit", |tx| {
                    tx.set_value(SHEET_NAME, 3, 2, n(8.0))?;
                    tx.set_value(SHEET_NAME, 1, 2, n(5.0))
                }));
                wb.evaluate_all().unwrap();
            },
        ),
        write(
            Action,
            "set_values",
            |wb| {
                wb.action("audit", |tx| {
                    tx.set_values(SHEET_NAME, 2, 2, &[vec![n(5.0)], vec![n(6.0)]])
                })
                .unwrap()
            },
            |wb| {
                expect_unsupported(wb.action("audit", |tx| {
                    tx.set_values(SHEET_NAME, 1, 2, &[vec![n(5.0)], vec![n(6.0)]])
                }))
            },
        ),
        write(
            Action,
            "write_range",
            |wb| {
                wb.action("audit", |tx| {
                    tx.write_range(SHEET_NAME, (2, 2), [((2, 2), cell(5.0))].into())
                })
                .unwrap()
            },
            |wb| {
                expect_unsupported(wb.action("audit", |tx| {
                    tx.write_range(SHEET_NAME, (1, 2), [((1, 2), cell(5.0))].into())
                }));
                expect_unsupported(wb.action("audit", |tx| {
                    tx.write_range(SHEET_NAME, (6, 6), [((6, 6), formula_cell("=1"))].into())
                }));
            },
        ),
        write(
            Writer,
            "write_cell",
            |wb| wb.write_cell(SHEET_NAME, 2, 2, cell(5.0)).unwrap(),
            |wb| {
                expect_unsupported(wb.write_cell(SHEET_NAME, 1, 2, cell(5.0)));
                expect_unsupported(wb.write_cell(SHEET_NAME, 6, 6, formula_cell("=1")));
            },
        ),
        write(
            Writer,
            "write_range",
            |wb| {
                SpreadsheetWriter::write_range(wb, SHEET_NAME, [((2, 2), cell(5.0))].into())
                    .unwrap()
            },
            |wb| {
                expect_unsupported(SpreadsheetWriter::write_range(
                    wb,
                    SHEET_NAME,
                    [((1, 2), cell(5.0))].into(),
                ))
            },
        ),
        write(
            Writer,
            "clear_range",
            |wb| wb.clear_range(SHEET_NAME, (2, 2), (3, 2)).unwrap(),
            |wb| expect_unsupported(wb.clear_range(SHEET_NAME, (1, 2), (1, 2))),
        ),
        // ---- refused while the source is attached
        m(Wb, "set_formula", Refuse, |wb| {
            expect_unsupported(wb.set_formula(SHEET_NAME, 6, 6, "=D1+1"))
        }),
        m(Wb, "set_formulas", Refuse, |wb| {
            expect_unsupported(wb.set_formulas(SHEET_NAME, 6, 6, &[vec!["=D1+1".to_string()]]))
        }),
        m(Action, "set_formula", Refuse, |wb| {
            expect_unsupported(wb.action("audit", |tx| tx.set_formula(SHEET_NAME, 6, 6, "=D1+1")))
        }),
        m(Wb, "undo", Refuse, |wb| expect_unsupported(wb.undo())),
        m(Wb, "redo", Refuse, |wb| expect_unsupported(wb.redo())),
        m(Wb, "begin_recalc", Refuse, |wb| {
            assert!(wb.begin_recalc(Default::default()).is_err());
            assert!(!wb.has_active_recalc_job());
        }),
        m(Wb, "recalc_with", Refuse, |wb| {
            let outcome = wb.recalc_with(Default::default(), EvaluationStop::default(), |_, _| {
                std::ops::ControlFlow::Continue(())
            });
            assert!(outcome.is_err());
        }),
        // ---- what the package cannot express
        m(Wb, "engine_mut", Invalidate, |wb| {
            wb.engine_mut();
        }),
        m(Wb, "add_sheet", Invalidate, |wb| {
            wb.add_sheet("Extra").unwrap()
        }),
        m(Wb, "duplicate_sheet", Invalidate, |wb| {
            wb.duplicate_sheet(SHEET_NAME, "Copy").unwrap()
        }),
        m(Wb, "delete_sheet", Invalidate, |wb| {
            wb.add_sheet("Extra").unwrap();
            Workbook::delete_sheet(wb, "Extra").unwrap()
        }),
        m(Wb, "rename_sheet", Invalidate, |wb| {
            wb.add_sheet("Extra").unwrap();
            Workbook::rename_sheet(wb, "Extra", "Other").unwrap()
        }),
        m(Wb, "set_row_hidden", Invalidate, |wb| {
            wb.set_row_hidden(SHEET_NAME, 5, true).unwrap()
        }),
        m(Wb, "set_rows_hidden", Invalidate, |wb| {
            wb.set_rows_hidden(SHEET_NAME, 5, 6, true).unwrap()
        }),
        m(Wb, "define_named_range", Invalidate, |wb| {
            let address = RangeAddress::new(SHEET_NAME, 1, 4, 1, 4).unwrap();
            wb.define_named_range("Input", &address, NamedRangeScope::Workbook)
                .unwrap()
        }),
        m(Wb, "update_named_range", Invalidate, |wb| {
            let address = RangeAddress::new(SHEET_NAME, 1, 4, 1, 4).unwrap();
            wb.update_named_range("Rate", &address, NamedRangeScope::Workbook)
                .unwrap()
        }),
        m(Wb, "delete_named_range", Invalidate, |wb| {
            let address = RangeAddress::new(SHEET_NAME, 6, 6, 6, 6).unwrap();
            wb.define_named_range("Spare", &address, NamedRangeScope::Workbook)
                .unwrap();
            wb.delete_named_range("Spare", NamedRangeScope::Workbook, None)
                .unwrap()
        }),
        m(Wb, "define_table", Invalidate, |wb| {
            wb.define_table(
                "Other",
                SHEET_NAME,
                (1, 4, 5, 4),
                vec!["Ten".into()],
                false,
                false,
            )
            .unwrap()
        }),
        m(Wb, "resize_table", Invalidate, |wb| {
            wb.resize_table("Sales", 4).unwrap();
        }),
        m(Wb, "ensure_sheet_capacity", Invalidate, |wb| {
            wb.ensure_sheet_capacity("Created", 4, 4)
        }),
        m(Action, "resize_table", Invalidate, |wb| {
            wb.action("audit", |tx| tx.resize_table("Sales", 4))
                .unwrap();
        }),
        m(Action, "resize_table_body", Invalidate, |wb| {
            wb.action("audit", |tx| tx.resize_table_body("Sales", 2, false))
                .unwrap();
        }),
        m(Action, "set_row_hidden", Invalidate, |wb| {
            wb.action("audit", |tx| tx.set_row_hidden(SHEET_NAME, 5, true))
                .unwrap()
        }),
        m(Action, "set_rows_hidden", Invalidate, |wb| {
            wb.action("audit", |tx| tx.set_rows_hidden(SHEET_NAME, 5, 6, true))
                .unwrap()
        }),
        m(Writer, "create_sheet", Invalidate, |wb| {
            wb.create_sheet("Extra").unwrap()
        }),
        m(Writer, "delete_sheet", Invalidate, |wb| {
            wb.create_sheet("Extra").unwrap();
            SpreadsheetWriter::delete_sheet(wb, "Extra").unwrap()
        }),
        m(Writer, "rename_sheet", Invalidate, |wb| {
            wb.create_sheet("Extra").unwrap();
            SpreadsheetWriter::rename_sheet(wb, "Extra", "Other").unwrap()
        }),
        m(Wb, "detach_preserving", Detach, |wb| {
            assert!(wb.detach_preserving())
        }),
        // ---- full passes
        m(Wb, "evaluate_all", Pass, |wb| {
            wb.evaluate_all().unwrap();
        }),
        m(Wb, "evaluate_all_cancellable", Pass, |wb| {
            wb.evaluate_all_cancellable(CancelToken::new()).unwrap();
        }),
        m(Wb, "evaluate_all_with_delta", Pass, |wb| {
            wb.evaluate_all_with_delta().unwrap();
        }),
        m(Wb, "evaluate_all_with_delta_policy", Pass, |wb| {
            wb.evaluate_all_with_delta_policy(EvalDeltaCompatibilityPolicy::Unlimited)
                .unwrap();
        }),
        m(Wb, "evaluate_all_with_target_delta", Pass, |wb| {
            wb.evaluate_all_with_target_delta().unwrap();
        }),
        m(Wb, "with_progress", Pass, |wb| {
            wb.with_progress(None, |wb| wb.evaluate_all()).unwrap();
        }),
        // ---- partial evaluations
        m(Wb, "evaluate_targets", Partial, |wb| {
            wb.evaluate_targets(&target()).unwrap();
        }),
        m(Wb, "evaluate_targets_with_options", Partial, |wb| {
            wb.evaluate_targets_with_options(&target(), Default::default())
                .unwrap();
        }),
        m(Wb, "evaluate_targets_cancellable", Partial, |wb| {
            wb.evaluate_targets_cancellable(&target(), CancelToken::new())
                .unwrap();
        }),
        m(Wb, "evaluate_targets_with_delta", Partial, |wb| {
            wb.evaluate_targets_with_delta(&target()).unwrap();
        }),
        m(Wb, "evaluate_cell", Partial, |wb| {
            wb.evaluate_cell(SHEET_NAME, 1, 5).unwrap();
        }),
        m(Wb, "evaluate_cells", Partial, |wb| {
            wb.evaluate_cells(&[(SHEET_NAME, 1, 5)]).unwrap();
        }),
        m(Wb, "evaluate_cells_cancellable", Partial, |wb| {
            wb.evaluate_cells_cancellable(&[(SHEET_NAME, 1, 5)], CancelToken::new())
                .unwrap();
        }),
        m(Wb, "evaluate_cells_with_delta", Partial, |wb| {
            wb.evaluate_cells_with_delta(&[(SHEET_NAME, 1, 5)]).unwrap();
        }),
        m(Wb, "evaluate_cells_with_delta_policy", Partial, |wb| {
            wb.evaluate_cells_with_delta_policy(
                &[(SHEET_NAME, 1, 5)],
                EvalDeltaCompatibilityPolicy::Unlimited,
            )
            .unwrap();
        }),
        m(Wb, "evaluate_cells_with_target_delta", Partial, |wb| {
            wb.evaluate_cells_with_target_delta(&[(SHEET_NAME, 1, 5)])
                .unwrap();
        }),
        m(Wb, "evaluate_all_until", Partial, |wb| {
            wb.evaluate_all_until(EvaluationStop::default()).unwrap();
        }),
        m(Wb, "evaluate_with_plan", Partial, |wb| {
            let plan = wb.build_recalc_plan().unwrap();
            wb.evaluate_with_plan(&plan).unwrap();
        }),
        m(Wb, "evaluate_with_plan_controls", Partial, |wb| {
            let plan = wb.build_recalc_plan().unwrap();
            wb.evaluate_with_plan_controls(&plan, None, None).unwrap();
        }),
        m(Wb, "evaluate_with_plan_cancellable", Partial, |wb| {
            let plan = wb.build_recalc_plan().unwrap();
            wb.evaluate_with_plan_cancellable(&plan, CancelToken::new())
                .unwrap();
        }),
        // ---- settings results depend on
        m(Wb, "set_deterministic_mode", Dirty, |wb| {
            wb.set_deterministic_mode(DeterministicMode::Disabled {
                timezone: formualizer_eval::timezone::TimeZoneSpec::Utc,
            })
            .unwrap()
        }),
        m(Wb, "set_workbook_path", Dirty, |wb| {
            wb.set_workbook_path(Some("/tmp/book.xlsx".into()))
        }),
        m(Wb, "set_workbook_seed", Dirty, |wb| wb.set_workbook_seed(7)),
        m(Wb, "set_volatile_level", Dirty, |wb| {
            wb.set_volatile_level(formualizer_eval::traits::VolatileLevel::OnRecalc)
        }),
        m(Wb, "register_custom_function", Dirty, |wb| {
            wb.register_custom_function(
                "AUDIT_FN",
                CustomFnOptions::default(),
                std::sync::Arc::new(missing_function),
            )
            .unwrap()
        }),
        m(Wb, "unregister_custom_function", Dirty, |wb| {
            // Registered before the workbook was clean, removed after.
            wb.register_custom_function(
                "AUDIT_FN",
                CustomFnOptions::default(),
                std::sync::Arc::new(missing_function),
            )
            .unwrap();
            wb.evaluate_all().unwrap();
            wb.unregister_custom_function("AUDIT_FN").unwrap();
            // One more pass than `fresh` made: undo it for the comparison.
            assert_eq!(wb.preservation_status().state, PreservationState::Dirty);
        }),
        // ---- nothing a save depends on
        m(Wb, "step_recalc", Neutral, |wb| {
            assert!(wb.step_recalc(EvaluationStop::default()).is_err());
        }),
        m(Wb, "prioritize_recalc", Neutral, |wb| {
            assert!(wb.prioritize_recalc(&target()).is_err());
        }),
        m(Wb, "cancel_recalc", Neutral, |wb| {
            assert!(wb.cancel_recalc().is_none())
        }),
        m(Wb, "set_changelog_enabled", Neutral, |wb| {
            wb.set_changelog_enabled(true);
            wb.set_changelog_enabled(false);
        }),
        m(Wb, "set_history_limit", Neutral, |wb| {
            wb.set_history_limit(Some(8))
        }),
        m(Wb, "set_actor_id", Neutral, |wb| {
            wb.set_actor_id(Some("audit".into()))
        }),
        m(Wb, "set_correlation_id", Neutral, |wb| {
            wb.set_correlation_id(Some("audit".into()))
        }),
        m(Wb, "set_reason", Neutral, |wb| {
            wb.set_reason(Some("audit".into()))
        }),
        m(Wb, "begin_action", Neutral, |wb| wb.begin_action("audit")),
        m(Wb, "end_action", Neutral, |wb| wb.end_action()),
        m(Wb, "prepare_graph_all", Neutral, |wb| {
            wb.prepare_graph_all().unwrap()
        }),
        m(Wb, "prepare_graph_for_sheets", Neutral, |wb| {
            wb.prepare_graph_for_sheets([SHEET_NAME]).unwrap()
        }),
        m(Wb, "prepare_graph_for_targets", Neutral, |wb| {
            wb.prepare_graph_for_targets(&target(), Default::default())
                .unwrap();
        }),
        m(Wb, "prepare_graph_for_cells", Neutral, |wb| {
            wb.prepare_graph_for_cells(&[(SHEET_NAME, 1, 5)]).unwrap();
        }),
        m(Wb, "prepare_graph_for_ranges", Neutral, |wb| {
            let range = RangeAddress::new(SHEET_NAME, 1, 5, 3, 5).unwrap();
            wb.prepare_graph_for_ranges(&[range]).unwrap();
        }),
        m(Wb, "build_recalc_plan_for_targets", Neutral, |wb| {
            wb.build_recalc_plan_for_targets(&target()).unwrap();
        }),
        m(
            Wb,
            "build_recalc_plan_for_targets_with_options",
            Neutral,
            |wb| {
                wb.build_recalc_plan_for_targets_with_options(&target(), Default::default())
                    .unwrap();
            },
        ),
        m(Wb, "get_eval_plan_with_options", Neutral, |wb| {
            wb.get_eval_plan_with_options(&[(SHEET_NAME, 1, 5)], true)
                .unwrap();
        }),
        m(Wb, "set_evaluation_resource_budgets", Neutral, |wb| {
            wb.set_evaluation_resource_budgets(Default::default())
        }),
        m(Wb, "set_temporal_egress", Neutral, |wb| {
            // Serial is what the workbook reads already; native is refused.
            wb.set_temporal_egress(TemporalEgress::Serial).unwrap();
            expect_unsupported(wb.set_temporal_egress(TemporalEgress::Native));
        }),
        m(Wb, "begin_tx", Neutral, |wb| {
            let mut other = Workbook::new();
            let _transaction = wb.begin_tx(&mut other);
        }),
        m(Writer, "flush", Neutral, |wb| wb.flush().unwrap()),
        // The WASM registry: without the feature every call is an error
        // that changes nothing; with it, a function that binds makes the
        // workbook dirty like any other registration.
        m(Wb, "register_wasm_module_bytes", Neutral, |wb| {
            assert!(
                wb.register_wasm_module_bytes("module", b"not wasm")
                    .is_err()
            );
        }),
        m(Wb, "attach_wasm_module_bytes", Neutral, |wb| {
            assert!(wb.attach_wasm_module_bytes("module", b"not wasm").is_err());
        }),
        m(Wb, "attach_wasm_module_file", Neutral, |wb| {
            assert!(
                wb.attach_wasm_module_file(std::path::Path::new("/nonexistent/module.wasm"))
                    .is_err()
            );
        }),
        m(Wb, "attach_wasm_modules_dir", Neutral, |wb| {
            assert!(
                wb.attach_wasm_modules_dir(std::path::Path::new("/nonexistent/modules"))
                    .is_err()
            );
        }),
        m(Wb, "register_wasm_function", Dirty, |wb| {
            assert!(
                wb.register_wasm_function("AUDIT_WASM", CustomFnOptions::default(), wasm_spec())
                    .is_err()
            );
        }),
        m(Wb, "bind_wasm_function", Dirty, |wb| {
            assert!(
                wb.bind_wasm_function("AUDIT_WASM", CustomFnOptions::default(), wasm_spec())
                    .is_err()
            );
        }),
        m(Wb, "unregister_wasm_module", Dirty, |wb| {
            assert!(wb.unregister_wasm_module("module").is_err());
        }),
        #[cfg(feature = "wasm_plugins")]
        m(Wb, "set_wasm_runtime", Neutral, wasm::set_runtime),
        #[cfg(not(feature = "wasm_plugins"))]
        absent(Wb, "set_wasm_runtime", Neutral),
        #[cfg(all(feature = "wasm_runtime_wasmtime", not(target_arch = "wasm32")))]
        m(Wb, "use_wasmtime_runtime", Neutral, |wb| {
            wb.use_wasmtime_runtime()
        }),
        #[cfg(not(all(feature = "wasm_runtime_wasmtime", not(target_arch = "wasm32"))))]
        absent(Wb, "use_wasmtime_runtime", Neutral),
        // Persistence defaults of the writer trait, which `Workbook` leaves
        // unimplemented.
        m(Writer, "save", Unimplemented, |wb| {
            let _ = wb.save();
        }),
        m(Writer, "save_to", Unimplemented, |wb| {
            let _ = wb.save_to(formualizer_workbook::traits::SaveDestination::Bytes);
        }),
        m(Writer, "save_as_path", Unimplemented, |wb| {
            let _ = wb.save_as_path("/nonexistent/out.xlsx");
        }),
        m(Writer, "save_to_bytes", Unimplemented, |wb| {
            let _ = wb.save_to_bytes();
        }),
        m(Writer, "write_to", Unimplemented, |wb| {
            let _ = wb.write_to(&mut Vec::new());
        }),
    ]
}

#[cfg(feature = "arrow")]
mod record_batches {
    use super::*;
    use arrow_array::{Float64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    fn batch() -> RecordBatch {
        let schema = Schema::new(vec![Field::new("Amount", DataType::Float64, false)]);
        RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![std::sync::Arc::new(Float64Array::from(vec![5.0, 6.0]))],
        )
        .unwrap()
    }
    pub fn accepted(wb: &mut Workbook) {
        wb.set_record_batches::<_, std::convert::Infallible>(
            SHEET_NAME,
            2,
            2,
            [Ok(batch())],
            false,
        )
        .unwrap();
    }
    pub fn refused(wb: &mut Workbook) {
        expect_unsupported(wb.set_record_batches::<_, std::convert::Infallible>(
            SHEET_NAME,
            1,
            2,
            [Ok(batch())],
            false,
        ));
    }
}
#[cfg(feature = "wasm_plugins")]
mod wasm {
    use super::*;
    struct Runtime;
    impl formualizer_workbook::WasmUdfRuntime for Runtime {
        fn invoke(
            &self,
            _module_id: &str,
            _export_name: &str,
            _function_name: &str,
            _codec_version: u32,
            _args: &[LiteralValue],
            _runtime_hint: Option<&formualizer_workbook::WasmRuntimeHint>,
        ) -> Result<LiteralValue, formualizer_common::ExcelError> {
            Ok(n(1.0))
        }
    }
    pub fn set_runtime(wb: &mut Workbook) {
        wb.set_wasm_runtime(std::sync::Arc::new(Runtime));
    }
}

/// The `&mut self` methods of `Workbook` and `WorkbookAction` the public API
/// snapshot lists, by the `impl` they are in.
fn snapshot_mutators() -> BTreeSet<(Owner, String)> {
    let mut owner = None;
    let mut found = BTreeSet::new();
    for line in SNAPSHOT.lines() {
        if line.starts_with("impl") {
            owner = match line {
                "impl formualizer_workbook::workbook::Workbook" => Some(Owner::Workbook),
                "impl formualizer_workbook::workbook::WorkbookAction<'_>" => Some(Owner::Action),
                "impl formualizer_workbook::traits::SpreadsheetWriter for formualizer_workbook::workbook::Workbook" => {
                    Some(Owner::Writer)
                }
                _ => None,
            };
            continue;
        }
        let Some(rest) = line
            .strip_prefix("pub fn formualizer_workbook::workbook::Workbook::")
            .or_else(|| {
                line.strip_prefix("pub fn formualizer_workbook::workbook::WorkbookAction<'_>::")
            })
        else {
            // An `impl` group ends at the first line that is not one of its
            // functions.
            if !line.starts_with("pub type formualizer_workbook::workbook::Workbook::") {
                owner = None;
            }
            continue;
        };
        let name: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        // The receiver is the first parameter: after the name and any
        // generic parameters.
        let receiver = rest.split_once('(').map_or("", |(generics, parameters)| {
            // A generic bound may itself hold a parenthesis (`Fn(..)`).
            if generics.contains('<') {
                rest.split_once(">(").map_or(parameters, |(_, p)| p)
            } else {
                parameters
            }
        });
        if receiver.starts_with("&mut self") || receiver.starts_with("&'a mut self") {
            let owner = owner.unwrap_or_else(|| panic!("a method outside an impl group: {line}"));
            found.insert((owner, name));
        }
    }
    found
}

#[test]
fn every_public_mutator_is_classified() {
    let listed = snapshot_mutators();
    // The parse sees what it is meant to see.
    for known in [
        (Owner::Workbook, "set_value"),
        (Owner::Workbook, "begin_tx"),
        (Owner::Workbook, "prepare_graph_for_sheets"),
        (Owner::Workbook, "recalc_with"),
        (Owner::Workbook, "apply_preserving_edits"),
        (Owner::Action, "resize_table_body"),
        (Owner::Writer, "write_cell"),
    ] {
        assert!(
            listed.contains(&(known.0, known.1.to_owned())),
            "the snapshot parse lost {known:?}"
        );
    }
    let classified: BTreeSet<(Owner, String)> = methods()
        .iter()
        .map(|method| (method.owner, method.name.to_owned()))
        .collect();
    assert_eq!(
        classified.len(),
        methods().len(),
        "a method is classified twice"
    );
    let unclassified: Vec<_> = listed.difference(&classified).collect();
    assert!(
        unclassified.is_empty(),
        "public &mut self methods without a preservation bucket: {unclassified:?}\n\
         Decide what each does to a source-preserving workbook, wire it, and add it to `methods()`."
    );
    // Classified but not in the snapshot: only methods of features the
    // snapshot leaves out.
    let unlisted: Vec<_> = classified
        .difference(&listed)
        .map(|(_, name)| name.as_str())
        .collect();
    assert_eq!(unlisted, ["set_record_batches", "set_wasm_runtime"]);
}

/// The synthesized export of `wb` reloads to the values `wb` holds.
#[track_caller]
fn assert_export_reloads(wb: &mut Workbook, method: &str) {
    wb.evaluate_all().unwrap();
    let exported = wb
        .to_xlsx_bytes()
        .unwrap_or_else(|e| panic!("{method}: {e:?}"));
    let adapter = NativeXlsxAdapter::open_bytes(exported).unwrap();
    let mut reloaded =
        Workbook::from_reader(adapter, LoadStrategy::EagerAll, WorkbookConfig::ephemeral())
            .unwrap_or_else(|e| panic!("{method}: {e:?}"));
    reloaded.evaluate_all().unwrap();
    for sheet in wb.sheet_names() {
        for row in 1..=6 {
            for col in 1..=6 {
                let empty =
                    |value: Option<LiteralValue>| value.filter(|v| *v != LiteralValue::Empty);
                assert_eq!(
                    empty(reloaded.get_value(&sheet, row, col)),
                    empty(wb.get_value(&sheet, row, col)),
                    "{method}: {sheet}!R{row}C{col}"
                );
            }
        }
    }
}

#[test]
fn every_public_mutator_behaves_as_its_bucket_says() {
    let methods = methods();
    let mut exercised = 0usize;
    let mut skipped = Vec::new();
    for method in &methods {
        let label = format!("{:?}::{}", method.owner, method.name);
        let Some(call) = method.call else {
            skipped.push(method.name);
            continue;
        };
        exercised += 1;
        let mut wb = fresh();
        let before = standing(&wb);
        let saved = wb.to_preserved_xlsx_bytes().unwrap().bytes;
        if method.bucket == Unimplemented {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| call(&mut wb)));
            assert!(outcome.is_err(), "{label}: implemented now, classify it");
            assert_eq!(standing(&wb), before, "{label}");
            continue;
        }
        call(&mut wb);
        let after = standing(&wb);
        match method.bucket {
            Write => {
                assert!(after.attached, "{label}");
                assert_eq!(after.state, PreservationState::Dirty, "{label}");
                assert_ne!(
                    after.edits, before.edits,
                    "{label}: the overlay did not change"
                );
                assert_eq!(after.pass, before.pass, "{label}");
                assert_overlay_is_engine(&wb, &label);
                // The write is part of the next save.
                wb.evaluate_all().unwrap();
                assert!(
                    wb.to_preserved_xlsx_bytes().unwrap().bytes != saved,
                    "{label}"
                );
                // Refused, the same call leaves the overlay and the engine
                // as they were.
                let refused = method
                    .refused
                    .unwrap_or_else(|| panic!("{label}: no refusal"));
                let mut wb = fresh();
                refused(&mut wb);
                let after = standing(&wb);
                assert_eq!(
                    (after.edits, &after.values, after.attached),
                    (before.edits, &before.values, true),
                    "{label}: a refusal changed the workbook"
                );
                assert_overlay_is_engine(&wb, &label);
                wb.evaluate_all().unwrap();
                assert!(
                    wb.to_preserved_xlsx_bytes().unwrap().bytes == saved,
                    "{label}"
                );
            }
            Refuse => {
                assert_eq!(after, before, "{label}");
                assert!(
                    wb.to_preserved_xlsx_bytes().unwrap().bytes == saved,
                    "{label}"
                );
            }
            Invalidate => {
                assert!(!after.attached, "{label}");
                assert_eq!(after.state, PreservationState::Invalidated, "{label}");
                let reason = after.blocked.clone().unwrap_or_default();
                assert!(reason.len() > 8, "{label}: no reason ({reason:?})");
                match wb.to_preserved_xlsx_bytes() {
                    Err(IoError::Backend { backend, message }) => {
                        assert_eq!((backend.as_str(), &message), ("xlsx-preserving", &reason));
                    }
                    other => panic!("{label}: saved after invalidation: {:?}", other.map(|_| ())),
                }
                // The call itself worked, and the workbook is one like any
                // other: it takes a formula and exports what it holds.
                wb.set_formula(SHEET_NAME, 6, 6, "=D1+1")
                    .unwrap_or_else(|e| panic!("{label}: {e:?}"));
                assert_export_reloads(&mut wb, &label);
            }
            Detach => {
                assert!(!after.attached, "{label}");
                assert_eq!(after.state, PreservationState::None, "{label}");
                assert_eq!(after.values, before.values, "{label}");
                assert_export_reloads(&mut wb, &label);
            }
            Pass => {
                assert_eq!(
                    (after.state, after.pass, after.edits, after.attached),
                    (
                        PreservationState::Clean,
                        before.pass + 1,
                        before.edits,
                        true
                    ),
                    "{label}"
                );
                assert!(
                    wb.to_preserved_xlsx_bytes().unwrap().bytes == saved,
                    "{label}"
                );
            }
            Partial => {
                assert_eq!(
                    (after.state, after.pass, after.edits, after.attached),
                    (PreservationState::Dirty, before.pass, before.edits, true),
                    "{label}"
                );
                assert!(wb.to_preserved_xlsx_bytes().is_err(), "{label}");
                // Again, and it is still not a pass.
                call(&mut wb);
                assert_eq!(
                    wb.preservation_status().state,
                    PreservationState::Dirty,
                    "{label}"
                );
                wb.evaluate_all().unwrap();
                assert!(
                    wb.to_preserved_xlsx_bytes().unwrap().bytes == saved,
                    "{label}"
                );
            }
            Dirty => {
                assert!(after.attached, "{label}");
                assert_eq!(after.edits, before.edits, "{label}");
                // A registration that failed (a WASM function without the
                // runtime) changed nothing.
                let changed = !matches!(
                    method.name,
                    "register_wasm_function" | "bind_wasm_function" | "unregister_wasm_module"
                );
                if changed {
                    assert_eq!(after.state, PreservationState::Dirty, "{label}");
                    assert!(wb.to_preserved_xlsx_bytes().is_err(), "{label}");
                } else {
                    assert_eq!(after, before, "{label}");
                }
                wb.evaluate_all().unwrap();
                assert_eq!(
                    wb.preservation_status().state,
                    PreservationState::Clean,
                    "{label}"
                );
            }
            Neutral => {
                assert_eq!(after, before, "{label}");
                assert!(
                    wb.to_preserved_xlsx_bytes().unwrap().bytes == saved,
                    "{label}"
                );
            }
            Unimplemented => unreachable!(),
        }
    }
    let count = |bucket: Bucket| methods.iter().filter(|m| m.bucket == bucket).count();
    eprintln!(
        "mutator audit: {} classified ({} in the public API snapshot), {exercised} exercised, {} not compiled in this build {skipped:?}; \
         write {}, refuse {}, invalidate {}, detach {}, pass {}, partial {}, dirty {}, neutral {}, unimplemented {}",
        methods.len(),
        snapshot_mutators().len(),
        skipped.len(),
        count(Write),
        count(Refuse),
        count(Invalidate),
        count(Detach),
        count(Pass),
        count(Partial),
        count(Dirty),
        count(Neutral),
        count(Unimplemented),
    );
    // Only methods of features this build leaves out are not exercised.
    for name in skipped {
        assert!(
            [
                "set_record_batches",
                "set_wasm_runtime",
                "use_wasmtime_runtime"
            ]
            .contains(&name),
            "{name} was not exercised"
        );
    }
}

#[test]
fn a_table_write_that_keeps_the_row_count_keeps_the_source() {
    // SheetPort writes a table port by resizing it, even to the size it has.
    let mut wb = fresh();
    let before = standing(&wb);
    let table = wb
        .action("sheetport.write_inputs", |tx| {
            tx.set_value(SHEET_NAME, 2, 2, n(20.0))?;
            tx.resize_table("Sales", 3)
        })
        .unwrap();
    assert_eq!(table.end_row, 3);
    assert!(wb.has_preserving_sink());
    assert_eq!(wb.preservation_status().edits, before.edits + 1);
    wb.resize_table("Sales", 3).unwrap();
    assert!(wb.has_preserving_sink());
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value(SHEET_NAME, 2, 5), Some(n(23.0)));
    wb.to_preserved_xlsx_bytes().unwrap();
    // A resize that changes the table names it, and the action that did it.
    wb.action("sheetport.write_inputs", |tx| tx.resize_table("Sales", 5))
        .unwrap();
    assert_eq!(
        wb.preservation_status().save_blocked_by.as_deref(),
        Some("table \"Sales\" resized: 2 to 4 body rows (action sheetport.write_inputs)")
    );
    // An action that fails after a resize keeps the source: the resize was
    // rolled back with it.
    let mut wb = fresh();
    let failed: Result<(), IoError> = wb.action("audit", |tx| {
        tx.resize_table("Sales", 5)?;
        tx.set_row_hidden(SHEET_NAME, 2, true)?;
        Err(IoError::Backend {
            backend: "audit".into(),
            message: "stop".into(),
        })
    });
    assert!(failed.is_err());
    assert!(wb.has_preserving_sink());
    assert_eq!(wb.table_metadata("Sales").unwrap().end_row, 3);
    wb.evaluate_all().unwrap();
    wb.to_preserved_xlsx_bytes().unwrap();
}
