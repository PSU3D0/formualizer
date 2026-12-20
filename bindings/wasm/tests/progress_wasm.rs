#![cfg(target_arch = "wasm32")]
use formualizer_wasm::Workbook;
use js_sys::{Function, Reflect};
use std::cell::RefCell;
use std::rc::Rc;
use wasm_bindgen::{JsCast, closure::Closure};
use wasm_bindgen_test::*;

fn big_workbook() -> Workbook {
    let wb = Workbook::new(None).unwrap();
    wb.add_sheet("S".into()).unwrap();
    wb.set_value("S".into(), 1, 1, 1.0.into()).unwrap();
    for row in 2..=2000 {
        wb.set_formula("S".into(), row, 1, format!("=A{}+1", row - 1))
            .unwrap();
    }
    wb
}

#[wasm_bindgen_test]
fn progress_reports_and_ends_at_total() {
    let wb = big_workbook();
    let calls: Rc<RefCell<Vec<(f64, f64)>>> = Rc::default();
    let sink = calls.clone();
    let closure = Closure::<dyn FnMut(f64, f64)>::new(move |done, total| {
        sink.borrow_mut().push((done, total));
    });
    wb.evaluate_all_with_progress(Some(closure.as_ref().unchecked_ref::<Function>().clone()))
        .unwrap();
    let calls = calls.borrow();
    assert!(calls.len() >= 2, "start and finish: {calls:?}");
    let last = calls.last().unwrap();
    assert_eq!(last.0, last.1);
    assert!(calls.windows(2).all(|pair| pair[0].0 <= pair[1].0));
}

#[wasm_bindgen_test]
fn a_throwing_callback_is_thrown_after_the_evaluation_and_the_workbook_stays_usable() {
    let wb = big_workbook();
    let thrower = Function::new_with_args("done, total", "throw new Error('host threw')");
    let error = wb.evaluate_all_with_progress(Some(thrower)).unwrap_err();
    let message = Reflect::get(&error, &"message".into())
        .unwrap()
        .as_string()
        .unwrap();
    assert!(message.contains("host threw"), "{message}");
    assert_eq!(
        wb.sheet("S".into())
            .unwrap()
            .get_value(2000, 1)
            .unwrap()
            .as_f64(),
        Some(2000.0)
    );
    wb.evaluate_all().unwrap();
}

#[wasm_bindgen_test]
fn re_entering_the_workbook_from_the_callback_is_refused() {
    let wb = Rc::new(big_workbook());
    let inner = wb.clone();
    let seen: Rc<RefCell<Option<String>>> = Rc::default();
    let sink = seen.clone();
    let closure = Closure::<dyn FnMut(f64, f64)>::new(move |_, _| {
        if let Err(error) = inner.evaluate_all() {
            *sink.borrow_mut() = Reflect::get(&error, &"code".into())
                .ok()
                .and_then(|code| code.as_string());
        }
    });
    wb.evaluate_all_with_progress(Some(closure.as_ref().unchecked_ref::<Function>().clone()))
        .unwrap();
    assert_eq!(seen.borrow().as_deref(), Some("REENTRANT_CALL"));
}
