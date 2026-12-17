#![cfg(feature = "xlsx-recalc")]
mod support {
    pub mod source_xlsx;
}
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_eval::engine::{CancelToken, ProgressCallback};
use formualizer_workbook::{Workbook, WorkbookConfig};
use std::sync::{Arc, Mutex};
use support::source_xlsx::*;

type Calls = Arc<Mutex<Vec<(u64, u64)>>>;

fn recording_callback() -> (ProgressCallback, Calls) {
    let calls: Calls = Arc::new(Mutex::new(Vec::new()));
    let sink = calls.clone();
    (
        Box::new(move |done, total| {
            sink.lock().unwrap().push((done, total));
            Ok(())
        }),
        calls,
    )
}

fn workbook_with_formulas(rows: u32) -> Workbook {
    let mut config = WorkbookConfig::interactive();
    config.eval.defer_graph_building = true;
    let mut wb = Workbook::new_with_config(config);
    wb.add_sheet("S").unwrap();
    for row in 1..=rows {
        wb.set_value("S", row, 1, LiteralValue::Number(f64::from(row)))
            .unwrap();
        wb.set_formula("S", row, 2, &format!("=A{row}*2")).unwrap();
    }
    wb
}

fn preserved_workbook() -> Workbook {
    let bytes = book(
        &[Ws::new(
            "Data",
            vec![
                num("D1", 10.0),
                formula("E1", "D1*2"),
                formula("E2", "D1+1"),
            ],
        )],
        "",
    );
    Workbook::open_preserving(bytes, Default::default()).expect("opened")
}

#[test]
fn workbook_reports_progress_and_ends_at_total() {
    let mut workbook = workbook_with_formulas(2_000);
    let (callback, calls) = recording_callback();
    workbook
        .with_progress(Some(callback), |wb| {
            wb.evaluate_all_cancellable(CancelToken::new())
        })
        .unwrap();
    let calls = calls.lock().unwrap();
    let last = calls.last().unwrap();
    assert_eq!(last.0, last.1);
    assert_eq!(
        workbook.get_value("S", 2_000, 2),
        Some(LiteralValue::Number(4_000.0))
    );
}

#[test]
fn a_source_preserving_workbook_reports_progress() {
    let mut workbook = preserved_workbook();
    let (callback, calls) = recording_callback();
    workbook
        .with_progress(Some(callback), |wb| {
            wb.evaluate_all_cancellable(CancelToken::new())
        })
        .unwrap();
    let calls = calls.lock().unwrap();
    let last = calls.last().unwrap();
    assert_eq!(last.0, last.1);
    assert_eq!(
        workbook.get_value("Data", 1, 5),
        Some(LiteralValue::Number(20.0))
    );
}

#[test]
fn a_throwing_callback_raises_after_the_workbook_is_complete() {
    let mut workbook = workbook_with_formulas(2_000);
    let callback: ProgressCallback = Box::new(|_, _| {
        Err(ExcelError::new(ExcelErrorKind::Value).with_message("host threw".to_string()))
    });
    let error = workbook
        .with_progress(Some(callback), |wb| wb.evaluate_all())
        .unwrap_err();
    assert!(format!("{error}").contains("host threw"), "{error}");
    assert_eq!(
        workbook.get_value("S", 2_000, 2),
        Some(LiteralValue::Number(4_000.0))
    );
    assert!(workbook.evaluate_all().is_ok());
}
