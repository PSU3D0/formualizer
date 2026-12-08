use crate::engine::inspect::{SnapshotOptions, Staleness};
use crate::engine::{Engine, EvalConfig};
use crate::reference::{CellRef, Coord};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{CellAddress, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn fresh_engine() -> Engine<TestWorkbook> {
    let cfg = EvalConfig {
        family_execution: false,
        ..Default::default()
    };
    let mut engine = Engine::new(TestWorkbook::new(), cfg);
    engine.add_sheet("Sheet1").unwrap();
    engine
}

fn fixture_engine() -> Engine<TestWorkbook> {
    let mut engine = fresh_engine();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=B1+1").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 3, parse("=A1*2").unwrap())
        .unwrap();
    engine
}

// Test 1
#[test]
fn panic_inside_declaration_window_turns_the_skip_off_and_later_edits_walk() {
    let mut engine = fixture_engine();

    // Unwind while the invariant is temporarily broken (a deferred scope opened
    // inside the window leaves A1 missing from `formula_dirty`). Drop must turn
    // the token off first and skip the close-time check while unwinding.
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: Result<(), _> = engine.with_declaration_window(|engine| {
            assert!(engine.graph.declaration_window_skips_closures());
            engine.begin_deferred_dirty();
            engine.set_cell_value("Sheet1", 1, 1, LiteralValue::Empty)?;
            engine.set_cell_formula("Sheet1", 1, 1, parse("=B1+1").unwrap())?;
            panic!("simulated panic inside declaration window");
        });
    }));
    let payload = caught.expect_err("simulated panic must unwind");
    let msg = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert_eq!(msg, "simulated panic inside declaration window");
    assert!(!engine.is_poisoned());
    assert!(!engine.graph.declaration_window_skips_closures());
    assert!(!engine.graph.declaration_window_open());

    // End the inner deferred scope, evaluate, and verify later edits walk.
    engine.end_deferred_dirty();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(11.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(22.0))
    );

    let visits_before = engine.dirty_propagation_visits();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(25.0))
        .unwrap();
    assert!(
        engine.dirty_propagation_visits() > visits_before,
        "later edits must walk after unwind turns the skip off"
    );
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(26.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(52.0))
    );
}

// Test 2
#[cfg(debug_assertions)]
#[test]
fn normal_close_asserts_invariant_after_turning_the_skip_off() {
    let mut engine = fixture_engine();

    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine
            .with_declaration_window(|engine| {
                engine.begin_deferred_dirty();
                engine.set_cell_value("Sheet1", 1, 1, LiteralValue::Empty)?;
                engine.set_cell_formula("Sheet1", 1, 1, parse("=B1+1").unwrap())?;
                Ok(())
            })
            .unwrap();
    }));
    let payload = caught.expect_err("normal close must debug-assert formula_dirty invariant");
    let msg = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(
        msg.contains("declaration window close requires every live formula in formula_dirty"),
        "unexpected panic message: {msg}"
    );
    assert!(
        !engine.graph.declaration_window_skips_closures(),
        "skip must be turned off before the debug check asserts"
    );
    assert!(
        !engine.graph.declaration_window_open(),
        "window token must be turned off and removed before the debug check asserts"
    );
    engine.end_deferred_dirty();
}

// Test 3
#[test]
fn typed_error_inside_declaration_window_preserves_error_and_closes_window() {
    let mut engine = fixture_engine();

    // Declaring a fixed array on a non-formula cell returns #REF!.
    let err = engine
        .with_declaration_window(|engine| {
            assert!(engine.graph.declaration_window_skips_closures());
            engine.declare_fixed_array_formula("Sheet1", 9, 9, 1, 1)?;
            Ok(())
        })
        .unwrap_err();
    assert_eq!(err.kind, ExcelErrorKind::Ref);
    assert!(!engine.graph.declaration_window_skips_closures());
    assert!(!engine.graph.declaration_window_open());

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(11.0))
    );

    let visits_before = engine.dirty_propagation_visits();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(7.0))
        .unwrap();
    assert!(engine.dirty_propagation_visits() > visits_before);
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(8.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(16.0))
    );
}

// Test 4
#[test]
fn poisoned_engine_turns_the_window_off_and_touches_nothing_else() {
    // Case 1: an internal panic inside the window poisons the engine and unwinds.
    {
        let mut engine = fixture_engine();
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = engine.with_declaration_window(|engine| {
                assert!(engine.graph.declaration_window_open());
                engine.panic_internal_once = true;
                let _ = engine.evaluate_all();
                Ok(())
            });
        }));
        assert!(caught.is_err());
        assert!(engine.is_poisoned());
        assert!(
            !engine.graph.declaration_window_open(),
            "token must be turned off even when unwinding from a poisoned engine"
        );
        assert!(
            engine.evaluate_all().is_err(),
            "poisoned engine must refuse later work"
        );
    }

    // Case 2: the closure catches the internal panic and returns normally.
    {
        let mut engine = fixture_engine();
        let res = engine.with_declaration_window(|engine| {
            assert!(engine.graph.declaration_window_open());
            engine.panic_internal_once = true;
            let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = engine.evaluate_all();
            }));
            assert!(caught.is_err());
            assert!(engine.is_poisoned());
            Ok(())
        });
        assert!(res.is_ok());
        assert!(engine.is_poisoned());
        assert!(
            !engine.graph.declaration_window_open(),
            "token must be turned off on normal return from a poisoned engine"
        );
        assert!(
            engine.evaluate_all().is_err(),
            "poisoned engine must refuse later work"
        );

        // Case 3: a call on an engine already poisoned runs `declare` as is and returns its error.
        let mut ran = false;
        let err = engine
            .with_declaration_window(|engine| {
                ran = true;
                assert!(!engine.graph.declaration_window_open());
                engine.evaluate_all().map(|_| ())
            })
            .unwrap_err();
        assert!(ran);
        assert_eq!(err.kind, ExcelErrorKind::Value);
        assert!(!engine.graph.declaration_window_open());
    }
}

// Test 5
#[test]
fn diff_mode_preserves_dirty_propagation_walks_inside_declaration_window() {
    const CHILD_MARKER: &str = "FZ_DECLARATION_WINDOW_DIFF_CHILD";
    if std::env::var_os(CHILD_MARKER).is_none() {
        let exe = std::env::current_exe().expect("current test binary path");
        let output = std::process::Command::new(exe)
            .args([
                "--exact",
                "engine::tests::declaration_window::diff_mode_preserves_dirty_propagation_walks_inside_declaration_window",
                "--nocapture",
            ])
            .env(CHILD_MARKER, "1")
            .env("FZ_AUTHORITY_DIFF", "count")
            .output()
            .expect("spawn child test with FZ_AUTHORITY_DIFF=count");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "child test failed (status={:?})\nstdout:\n{stdout}\nstderr:\n{stderr}",
            output.status
        );
        assert!(
            stdout.contains("DIFF_MODE_WALK_VERIFIED"),
            "child test did not execute inner assertions\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        return;
    }

    // Child process with FZ_AUTHORITY_DIFF=count active.
    let mut engine = fixture_engine();
    engine
        .with_declaration_window(|engine| {
            assert!(
                engine.graph.declaration_window_open(),
                "child must actually open the declaration window"
            );
            assert!(
                engine.graph.declaration_window_skips_closures(),
                "declaration window skip precondition must hold in child"
            );

            // 1. Value edit (authority_mark_dirty_rects): editing B1 must still walk to A1 -> C1.
            let v0 = engine.dirty_propagation_visits();
            engine.set_cell_value("Sheet1", 1, 2, LiteralValue::Number(2.0))?;
            let v1 = engine.dirty_propagation_visits();
            assert!(
                v1 > v0,
                "authority_mark_dirty_rects must still walk under FZ_AUTHORITY_DIFF (before={v0}, after={v1})"
            );

            // 2. Formula edit (authority_mark_dirty): updating A1 must still walk to C1.
            engine.set_cell_formula("Sheet1", 1, 1, parse("=B1+2").unwrap())?;
            let v2 = engine.dirty_propagation_visits();
            assert!(
                v2 > v1,
                "authority_mark_dirty must still walk under FZ_AUTHORITY_DIFF (before={v1}, after={v2})"
            );
            Ok(())
        })
        .unwrap();
    println!("DIFF_MODE_WALK_VERIFIED");
}

// Test 6
#[test]
fn nested_call_keeps_the_outer_window_open() {
    let mut engine = fixture_engine();
    engine
        .with_declaration_window(|engine| {
            assert!(engine.graph.declaration_window_skips_closures());
            engine.with_declaration_window(|inner| {
                assert!(inner.graph.declaration_window_skips_closures());
                Ok(())
            })?;
            // Outer window must remain open after the nested call returns.
            assert!(engine.graph.declaration_window_skips_closures());
            let visits_before = engine.dirty_propagation_visits();
            engine.set_cell_value("Sheet1", 1, 2, LiteralValue::Number(20.0))?;
            assert_eq!(
                engine.dirty_propagation_visits(),
                visits_before,
                "edit inside outer window after nested call must still skip walks"
            );
            Ok(())
        })
        .unwrap();

    assert!(!engine.graph.declaration_window_skips_closures());
    let visits_before = engine.dirty_propagation_visits();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(30.0))
        .unwrap();
    assert!(
        engine.dirty_propagation_visits() > visits_before,
        "edit after outer window closes must walk"
    );
}

// Test 7
#[test]
fn deleting_a_formula_keeps_the_engine_unevaluated() {
    let mut engine = fixture_engine();
    assert!(!engine.graph.dirty_ever_cleared());

    // Replacing a formula with a value tombstones its vertex; no live formula became clean.
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(42.0))
        .unwrap();
    assert!(
        !engine.graph.dirty_ever_cleared(),
        "deleting a formula must not mark the engine as having cleared a dirty flag"
    );

    // Commit 2 extension: a declaration window opened afterwards still skips closures.
    engine
        .with_declaration_window(|engine| {
            assert!(
                engine.graph.declaration_window_skips_closures(),
                "window opened after formula deletion on unevaluated engine must skip closures"
            );
            Ok(())
        })
        .unwrap();
}

// Test 8
#[test]
fn declaration_window_checks_eligibility_itself() {
    // (a) Evaluated engine: token itself must NOT be opened, and an edit walks.
    {
        let mut engine = fixture_engine();
        engine.evaluate_all().unwrap();
        engine
            .with_declaration_window(|engine| {
                assert!(
                    !engine.graph.declaration_window_open(),
                    "evaluated engine must not open a declaration window"
                );
                let visits_before = engine.dirty_propagation_visits();
                engine.set_cell_value("Sheet1", 1, 2, LiteralValue::Number(20.0))?;
                assert!(
                    engine.dirty_propagation_visits() > visits_before,
                    "edit on evaluated engine inside with_declaration_window must walk"
                );
                Ok(())
            })
            .unwrap();
    }

    // (b) New engine inside a caller's open deferred-dirty scope: token must NOT be opened,
    // and edits queue into the caller's scope.
    {
        let mut engine = fixture_engine();
        engine.begin_deferred_dirty();
        let visits_before = engine.dirty_propagation_visits();
        engine
            .with_declaration_window(|engine| {
                assert!(
                    !engine.graph.declaration_window_open(),
                    "engine with an open deferred-dirty scope must not open a declaration window"
                );
                engine.set_cell_value("Sheet1", 1, 2, LiteralValue::Number(20.0))?;
                assert_eq!(
                    engine.dirty_propagation_visits(),
                    visits_before,
                    "edit must remain queued in the caller's deferred-dirty scope"
                );
                Ok(())
            })
            .unwrap();
        assert!(engine.deferred_dirty_active());
        engine.end_deferred_dirty();
        assert!(
            engine.dirty_propagation_visits() > visits_before,
            "ending the caller's deferred-dirty scope must flush the queued edit"
        );
    }

    // (c) New engine with no scope: both declaration_window_open() and skip() are true.
    {
        let mut engine = fixture_engine();
        engine
            .with_declaration_window(|engine| {
                assert!(engine.graph.declaration_window_open());
                assert!(engine.graph.declaration_window_skips_closures());
                Ok(())
            })
            .unwrap();
    }
}

// Test 9
#[test]
fn swapping_the_engine_out_of_the_window_turns_its_skip_off() {
    let mut slot = fixture_engine();
    let mut original = slot
        .with_declaration_window(|engine| {
            assert!(engine.graph.declaration_window_skips_closures());
            let replacement = fresh_engine();
            Ok(std::mem::replace(engine, replacement))
        })
        .unwrap();

    // The window turned the shared token off, so the moved-out original stops skipping
    // even though nothing was ever evaluated on it.
    assert!(!original.graph.dirty_ever_cleared());
    assert!(!original.graph.declaration_window_open());
    assert!(!original.graph.declaration_window_skips_closures());

    let visits_before = original.dirty_propagation_visits();
    original
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(99.0))
        .unwrap();
    assert!(
        original.dirty_propagation_visits() > visits_before,
        "swapped-out original engine must walk after the window call ends"
    );

    // The replacement left in the slot holds no token.
    assert!(!slot.graph.declaration_window_open());
    assert!(!slot.graph.declaration_window_skips_closures());
}

// Test 10
#[test]
fn evaluation_inside_a_window_then_edit_then_normal_close() {
    let mut engine = fixture_engine();
    // Unrelated F1 and G1 = F1 + 1: neither reads nor is read by A1, B1, or C1.
    engine
        .set_cell_value("Sheet1", 1, 6, LiteralValue::Number(100.0))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 7, parse("=F1+1").unwrap())
        .unwrap();

    let sid = engine.sheet_id("Sheet1").unwrap();
    let g1_vertex = engine
        .vertex_for_cell(&CellRef::new(sid, Coord::from_excel(1, 7, true, true)))
        .expect("G1 vertex");
    let g1_addr = CellAddress::new("Sheet1", 1, 7).unwrap();
    let a1_addr = CellAddress::new("Sheet1", 1, 1).unwrap();
    let c1_addr = CellAddress::new("Sheet1", 1, 3).unwrap();

    engine
        .with_declaration_window(|engine| {
            // (a) evaluate_all cleans every formula.
            engine.evaluate_all()?;
            assert!(engine.graph.dirty_ever_cleared());
            assert!(!engine.graph.declaration_window_skips_closures());

            // (b) Editing B1 adds visits because a flag was cleared, dirtying A1 and C1.
            let visits_before = engine.dirty_propagation_visits();
            engine.set_cell_value("Sheet1", 1, 2, LiteralValue::Number(20.0))?;
            assert!(
                engine.dirty_propagation_visits() > visits_before,
                "edit after evaluation inside window must walk"
            );
            assert_eq!(
                engine
                    .inspect_cell(&a1_addr, &SnapshotOptions::default())
                    .unwrap()
                    .cell
                    .staleness,
                Staleness::Dirty
            );
            assert_eq!(
                engine
                    .inspect_cell(&c1_addr, &SnapshotOptions::default())
                    .unwrap()
                    .cell
                    .staleness,
                Staleness::Dirty
            );

            // (c) Just before returning, unrelated G1 is still Current and not in
            // get_evaluation_vertices().
            assert_eq!(
                engine
                    .inspect_cell(&g1_addr, &SnapshotOptions::default())
                    .unwrap()
                    .cell
                    .staleness,
                Staleness::Current
            );
            assert!(
                !engine.graph.get_evaluation_vertices().contains(&g1_vertex),
                "unrelated clean formula G1 must not be in get_evaluation_vertices()"
            );
            Ok(())
        })
        .unwrap();

    // Normal close did not panic; re-evaluating updates C1 to (20 + 1) * 2 = 42.
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(42.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 7),
        Some(LiteralValue::Number(101.0))
    );
}
