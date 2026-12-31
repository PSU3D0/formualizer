//! #904–#907: spills that block each other, whole-column readers of second
//! level spills, replaced anchors, and the delta of a removed spill.

use crate::engine::{CancelToken, EvalConfig, eval::Engine};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

const S: &str = "Sheet1";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Entry {
    All,
    Cancellable,
    Delta,
    Logged,
}

fn run(e: &mut Engine<TestWorkbook>, entry: Entry) -> Vec<(u32, u32)> {
    match entry {
        Entry::All => {
            e.evaluate_all().unwrap();
        }
        Entry::Cancellable => {
            e.evaluate_all_cancellable(CancelToken::new()).unwrap();
        }
        Entry::Delta => return delta(e),
        Entry::Logged => {
            let mut log = crate::engine::ChangeLog::new();
            e.evaluate_all_logged(&mut log).unwrap();
        }
    }
    Vec::new()
}

/// Changed cells of a delta evaluation, 1-based and sorted.
fn delta(e: &mut Engine<TestWorkbook>) -> Vec<(u32, u32)> {
    let (_, delta) = e.evaluate_all_with_delta().unwrap();
    let mut cells: Vec<_> = delta
        .changed_cells
        .iter()
        .map(|c| (c.row0() + 1, c.col0() + 1))
        .collect();
    cells.sort_unstable();
    cells
}

fn for_each_mode(f: impl Fn(&mut Engine<TestWorkbook>, Entry, &str)) {
    for parallel in [false, true] {
        for entry in [Entry::All, Entry::Cancellable, Entry::Delta, Entry::Logged] {
            let mut e = Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    enable_parallel: parallel,
                    ..Default::default()
                },
            );
            f(&mut e, entry, &format!("parallel={parallel} {entry:?}"));
        }
    }
}

fn set(e: &mut Engine<TestWorkbook>, row: u32, col: u32, f: &str) {
    e.set_cell_formula(S, row, col, parse(f).unwrap()).unwrap();
}

fn val(e: &Engine<TestWorkbook>, row: u32, col: u32) -> Option<LiteralValue> {
    match e.get_cell_value(S, row, col) {
        Some(LiteralValue::Int(i)) => Some(LiteralValue::Number(i as f64)),
        Some(LiteralValue::Empty) => None,
        other => other,
    }
}

fn n(x: f64) -> Option<LiteralValue> {
    Some(LiteralValue::Number(x))
}

fn is_spill(e: &Engine<TestWorkbook>, row: u32, col: u32) -> bool {
    matches!(val(e, row, col), Some(LiteralValue::Error(x)) if x.kind == ExcelErrorKind::Spill)
}

// ── #904 ────────────────────────────────────────────────────────────────

#[test]
fn a_formula_that_blocks_the_spill_it_reads_settles() {
    for_each_mode(|e, entry, ctx| {
        set(e, 4, 1, "=SEQUENCE(2,2)");
        set(e, 5, 1, "=A2:B4*2");
        set(e, 20, 5, "=1+1");
        for round in 0..2 {
            run(e, entry);
            assert!(is_spill(e, 4, 1), "A4 {ctx} {round}: {:?}", val(e, 4, 1));
            // A5 doubles A2:B4: blanks, then the #SPILL! of A4.
            assert_eq!(val(e, 5, 1), n(0.0), "A5 {ctx} {round}");
            assert_eq!(val(e, 6, 2), n(0.0), "B6 {ctx} {round}");
            assert!(is_spill(e, 7, 1), "A7 {ctx} {round}");
            assert_eq!(val(e, 7, 2), n(0.0), "B7 {ctx} {round}");
            assert_eq!(val(e, 20, 5), n(2.0), "E20 {ctx} {round}");
        }
        // The blocker goes away: A4 spills.
        e.set_cell_value(S, 5, 1, LiteralValue::Empty).unwrap();
        run(e, entry);
        assert_eq!(val(e, 4, 1), n(1.0), "A4 freed {ctx}");
        assert_eq!(val(e, 5, 2), n(4.0), "B5 freed {ctx}");
        assert_eq!(val(e, 6, 1), None, "A6 freed {ctx}");
    });
}

#[test]
fn a_spill_that_blocks_the_spill_it_reads_settles() {
    for_each_mode(|e, entry, ctx| {
        set(e, 4, 2, "=SEQUENCE(2)"); // B4, wants B4:B5
        set(e, 5, 1, "=B4:C4"); // A5, spills A5:B5 and comes first
        set(e, 20, 5, "=1+1");
        for round in 0..2 {
            run(e, entry);
            assert!(is_spill(e, 4, 2), "B4 {ctx} {round}: {:?}", val(e, 4, 2));
            assert!(is_spill(e, 5, 1), "A5 {ctx} {round}: {:?}", val(e, 5, 1));
            assert_eq!(val(e, 20, 5), n(2.0), "E20 {ctx} {round}");
        }
        e.set_cell_value(S, 5, 1, LiteralValue::Empty).unwrap();
        run(e, entry);
        assert_eq!(val(e, 4, 2), n(1.0), "B4 freed {ctx}");
        assert_eq!(val(e, 5, 2), n(2.0), "B5 freed {ctx}");
    });
}

#[test]
fn a_blocked_anchor_wakes_when_the_blocking_spill_shrinks() {
    for_each_mode(|e, entry, ctx| {
        e.set_cell_value(S, 1, 5, LiteralValue::Int(3)).unwrap();
        set(e, 3, 1, "=SEQUENCE(1,E1)"); // A3:C3
        set(e, 1, 3, "=SEQUENCE(3)"); // C1:C3, later than A3
        run(e, entry);
        assert!(is_spill(e, 1, 3), "C1 {ctx}: {:?}", val(e, 1, 3));
        e.set_cell_value(S, 1, 5, LiteralValue::Int(2)).unwrap();
        run(e, entry);
        assert_eq!(val(e, 1, 3), n(1.0), "C1 {ctx}");
        assert_eq!(val(e, 3, 3), n(3.0), "C3 {ctx}");
    });
}

// ── #905 ────────────────────────────────────────────────────────────────

#[test]
fn whole_column_and_row_readers_see_second_level_spills() {
    for_each_mode(|e, entry, ctx| {
        e.set_cell_value(S, 2, 2, LiteralValue::Int(4)).unwrap();
        set(e, 8, 1, "=SEQUENCE(2,2)"); // A8:B9
        set(e, 12, 1, "=UNIQUE(A7:B9)"); // A12:B14
        set(e, 7, 6, "=COUNTA(B:B)");
        set(e, 7, 7, "=COUNTA(B1:B20)");
        set(e, 1, 8, "=SEQUENCE(1,2)"); // H1:I1
        set(e, 1, 12, "=TRANSPOSE(H1:I1)*1"); // L1:L2
        set(e, 2, 14, "=L1:L2"); // N2:N3
        set(e, 9, 9, "=COUNTA(3:3)"); // N3 and nothing else
        for round in 0..2 {
            run(e, entry);
            assert_eq!(val(e, 7, 7), n(6.0), "B1:B20 {ctx} {round}");
            assert_eq!(val(e, 7, 6), n(6.0), "B:B {ctx} {round}");
            assert_eq!(val(e, 9, 9), n(1.0), "3:3 {ctx} {round}");
        }
    });
}

#[test]
fn whole_column_readers_follow_a_spill_that_grows_and_shrinks() {
    for_each_mode(|e, entry, ctx| {
        e.set_cell_value(S, 1, 1, LiteralValue::Int(2)).unwrap();
        set(e, 1, 2, "=SEQUENCE(A1)");
        set(e, 1, 3, "=COUNTA(B:B)");
        set(e, 1, 4, "=ROWS(B:B)+SUM(B:B)-1048576");
        for (size, sum) in [(2, 3.0), (40, 820.0), (3, 6.0), (1, 1.0), (90, 4095.0)] {
            e.set_cell_value(S, 1, 1, LiteralValue::Int(size)).unwrap();
            run(e, entry);
            assert_eq!(val(e, 1, 3), n(size as f64), "count {size} {ctx}");
            assert_eq!(val(e, 1, 4), n(sum), "sum {size} {ctx}");
        }
    });
}

/// A literal typed over the last corner takes that cell out of the spill, so
/// the rest of the last column has to be found without it.
#[test]
fn whole_column_readers_follow_a_spill_with_a_user_value_in_its_corner() {
    for_each_mode(|e, entry, ctx| {
        set(e, 1, 1, "=SEQUENCE(4,2)");
        set(e, 1, 4, "=COUNTA(B:B)");
        set(e, 2, 4, "=COUNTA(A:A)");
        run(e, entry);
        assert_eq!(val(e, 1, 4), n(4.0), "B {ctx}");
        e.set_cell_value(S, 4, 2, LiteralValue::Int(9)).unwrap();
        run(e, entry);
        assert!(is_spill(e, 1, 1), "A1 {ctx}");
        assert_eq!(val(e, 1, 4), n(1.0), "B blocked {ctx}");
        assert_eq!(val(e, 2, 4), n(1.0), "A blocked {ctx}");
        e.set_cell_value(S, 4, 2, LiteralValue::Empty).unwrap();
        run(e, entry);
        assert_eq!(val(e, 1, 4), n(4.0), "B freed {ctx}");
        assert_eq!(val(e, 2, 4), n(4.0), "A freed {ctx}");
    });
}

// ── #906 ────────────────────────────────────────────────────────────────

#[test]
fn a_replaced_anchor_does_not_read_its_old_spill() {
    // (first formula, replacement, expected anchor), all in A3.
    let cases = [
        ("=SEQUENCE(3)", "=A5", 0.0),
        ("=SEQUENCE(2,2)", "=COUNTA(B:B)", 0.0),
        ("=SEQUENCE(3)", "=SUM(A4:A5)", 0.0),
        ("=SEQUENCE(3)", "=INDIRECT(\"A5\")+0", 0.0),
        ("=SEQUENCE(3)", "=OFFSET(A1,4,0)+0", 0.0),
        ("=SEQUENCE(3)", "=D1", 0.0), // D1 = A5
        ("=SEQUENCE(3)", "=SEQUENCE(2)+A5", 1.0),
    ];
    for (first, second, expected) in cases {
        for_each_mode(|e, entry, ctx| {
            set(e, 3, 1, first);
            set(e, 1, 4, "=A5");
            run(e, entry);
            set(e, 3, 1, second);
            for round in 0..2 {
                run(e, entry);
                let ctx = format!("{first} -> {second} {ctx} {round}");
                assert_eq!(val(e, 3, 1), n(expected), "A3 {ctx}");
                assert_eq!(val(e, 5, 1), None, "A5 {ctx}");
                assert_eq!(val(e, 1, 4), n(0.0), "D1 {ctx}");
            }
        });
    }
}

#[test]
fn replaced_anchors_that_read_each_others_old_spill() {
    for_each_mode(|e, entry, ctx| {
        set(e, 1, 1, "=SEQUENCE(3)");
        set(e, 1, 3, "=SEQUENCE(3)");
        run(e, entry);
        set(e, 1, 1, "=C3");
        set(e, 1, 3, "=A3");
        run(e, entry);
        assert_eq!(val(e, 1, 1), n(0.0), "A1 {ctx}");
        assert_eq!(val(e, 1, 3), n(0.0), "C1 {ctx}");
    });
}

#[test]
fn a_replaced_anchor_read_by_target() {
    let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set(&mut e, 1, 1, "=SEQUENCE(3)");
    e.evaluate_all().unwrap();
    set(&mut e, 1, 1, "=A3");
    assert_eq!(
        e.evaluate_cell(S, 1, 1).unwrap(),
        Some(LiteralValue::Number(0.0))
    );
}

// ── #907 ────────────────────────────────────────────────────────────────

fn spilled() -> Engine<TestWorkbook> {
    let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set(&mut e, 1, 1, "=SEQUENCE(3)");
    e.evaluate_all().unwrap();
    e
}

#[test]
fn delta_reports_the_cells_of_a_removed_spill() {
    for literal in [LiteralValue::Empty, LiteralValue::Int(9)] {
        let mut e = spilled();
        e.set_cell_value(S, 1, 1, literal.clone()).unwrap();
        let cells = delta(&mut e);
        assert!(
            cells.contains(&(2, 1)) && cells.contains(&(3, 1)),
            "{literal:?}: {cells:?}"
        );
        assert_eq!(delta(&mut e), vec![], "reported once");
    }
}

#[test]
fn delta_reports_the_old_spill_of_a_replaced_anchor() {
    let mut e = spilled();
    set(&mut e, 1, 1, "=1+1");
    assert_eq!(delta(&mut e), vec![(1, 1), (2, 1), (3, 1)]);

    let mut e = spilled();
    set(&mut e, 1, 1, "=SEQUENCE(4)");
    assert!(delta(&mut e).contains(&(4, 1)));

    let mut e = spilled();
    set(&mut e, 1, 1, "=COUNTA(A2:A9)");
    assert_eq!(delta(&mut e), vec![(1, 1), (2, 1), (3, 1)]);
}

#[test]
fn delta_reports_the_old_spill_of_an_anchor_that_becomes_circular() {
    let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set(&mut e, 8, 1, "=SEQUENCE(2)");
    e.evaluate_all().unwrap();
    set(&mut e, 8, 1, "=AVERAGE(A:B)");
    assert_eq!(delta(&mut e), vec![(8, 1), (9, 1)]);
}

#[test]
fn delta_reports_the_old_spill_of_an_anchor_that_joins_a_cycle() {
    let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set(&mut e, 2, 2, "=SEQUENCE(1,3)");
    set(&mut e, 8, 2, "=B2+1");
    e.evaluate_all().unwrap();
    set(&mut e, 2, 2, "=COUNTA(8:8)");
    assert_eq!(delta(&mut e), vec![(2, 2), (2, 3), (2, 4), (8, 2)]);
}

#[test]
fn a_cleared_cell_that_gets_its_value_back_is_not_reported() {
    let mut e = spilled();
    e.set_cell_value(S, 1, 1, LiteralValue::Empty).unwrap();
    e.set_cell_value(S, 2, 1, LiteralValue::Number(2.0))
        .unwrap();
    assert_eq!(delta(&mut e), vec![(3, 1)]);
}

#[test]
fn an_evaluation_without_delta_drops_the_cleared_cells() {
    let mut e = spilled();
    e.set_cell_value(S, 1, 1, LiteralValue::Empty).unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(delta(&mut e), vec![]);
}

// ── Interactions ────────────────────────────────────────────────────────

/// A replaced anchor keeps its readers ordered after it when the new formula
/// does not read the old spill, also when only the reader is asked for.
#[test]
fn a_targeted_reader_of_a_replaced_spill_sees_the_new_values() {
    let mut e = spilled();
    set(&mut e, 1, 4, "=A3");
    e.evaluate_all().unwrap();
    set(&mut e, 1, 1, "=SEQUENCE(3,1,10)");
    assert_eq!(
        e.evaluate_cell(S, 1, 4).unwrap(),
        Some(LiteralValue::Number(12.0))
    );
}

/// Through another spill: F1 spills the old cells, the replacement reads F2.
#[test]
fn a_replaced_anchor_that_reads_its_old_spill_through_another_spill() {
    for_each_mode(|e, entry, ctx| {
        set(e, 1, 1, "=SEQUENCE(3)");
        set(e, 1, 6, "=A2:A3*1");
        run(e, entry);
        assert_eq!(val(e, 2, 6), n(3.0), "F2 {ctx}");
        set(e, 1, 1, "=F2");
        run(e, entry);
        assert_eq!(val(e, 1, 1), n(0.0), "A1 {ctx}");
        assert_eq!(val(e, 2, 6), n(0.0), "F2 {ctx}");
        assert_eq!(val(e, 2, 1), None, "A2 {ctx}");
    });
}

#[test]
fn undoing_a_logged_evaluation_restores_the_replaced_spill() {
    let mut e = spilled();
    set(&mut e, 1, 1, "=A3");
    let mut log = crate::engine::ChangeLog::new();
    e.evaluate_all_logged(&mut log).unwrap();
    assert!(
        log.events()
            .iter()
            .any(|x| matches!(x, crate::engine::ChangeEvent::SpillCleared { .. }))
    );
}
