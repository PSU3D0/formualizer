//! Engines without an explicit thread count share one rayon pool.
use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use std::sync::Arc;

fn engine(enable_parallel: bool, max_threads: Option<usize>) -> Engine<TestWorkbook> {
    let config = EvalConfig {
        enable_parallel,
        max_threads,
        ..EvalConfig::default()
    };
    Engine::new(TestWorkbook::new(), config)
}

#[test]
fn default_sized_engines_share_one_pool() {
    let a = engine(true, None);
    let b = engine(true, None);
    let pa = a.thread_pool().expect("default-sized pool");
    let pb = b.thread_pool().expect("default-sized pool");
    assert!(Arc::ptr_eq(pa, pb), "default-sized engines share a pool");
}

#[test]
fn explicit_thread_count_gets_a_dedicated_pool() {
    let shared = engine(true, None);
    let sized = engine(true, Some(2));
    let other_sized = engine(true, Some(2));
    let ps = shared.thread_pool().expect("default-sized pool");
    let p2 = sized.thread_pool().expect("dedicated pool");
    let q2 = other_sized.thread_pool().expect("dedicated pool");
    assert_eq!(p2.current_num_threads(), 2);
    assert!(!Arc::ptr_eq(ps, p2));
    assert!(!Arc::ptr_eq(p2, q2));
}

#[test]
fn sequential_engines_have_no_pool() {
    assert!(engine(false, None).thread_pool().is_none());
    assert!(engine(false, Some(2)).thread_pool().is_none());
}
