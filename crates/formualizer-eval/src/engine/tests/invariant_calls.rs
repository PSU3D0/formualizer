//! Program 3: a family's run-invariant calls (every reference the same cell
//! or range for all members of a column run, through pure context-free
//! functions: `INDEX(MATCH(..))` over a fixed table keyed by an absolute-row
//! header) evaluate once per run inside the lift, and a lookup keyed by a
//! member's own cells reuses results across equal keys (general memo).
//! Values must equal an engine without the lift and kernels (every member
//! walked), through edits.
use super::common::arrow_eval_config;
use crate::args::ArgSchema;
use crate::engine::{CancelToken, Engine, EvalConfig, TemporalEgress};
use crate::format::FormatId;
use crate::function::{FnCaps, Function};
use crate::test_workbook::TestWorkbook;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::ExcelError;
use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

const ROWS: u32 = 120;

struct CountedAbs {
    caps: FnCaps,
    calls: Arc<AtomicUsize>,
}

impl Function for CountedAbs {
    fn name(&self) -> &'static str {
        "ABS"
    }

    fn caps(&self) -> FnCaps {
        self.caps
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        static SCHEMA: LazyLock<Vec<ArgSchema>> = LazyLock::new(|| vec![ArgSchema::any()]);
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Fixed output keeps the PURE control valid; the counter observes
        // physical execution without using a volatile-result provider.
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CalcValue::Scalar(LiteralValue::Number(1.0)))
    }
}

const ELIGIBILITY_ROWS: u32 = 8;

fn eligibility_engine(
    formula: &str,
    caps: FnCaps,
    lift: bool,
    kernels: bool,
) -> (Engine<TestWorkbook>, Arc<AtomicUsize>) {
    crate::builtins::load_builtins();
    let calls = Arc::new(AtomicUsize::new(0));
    let wb = TestWorkbook::new().with_function(Arc::new(CountedAbs {
        caps,
        calls: calls.clone(),
    }));
    let mut e = Engine::new(
        wb,
        EvalConfig {
            enable_parallel: false,
            family_lift: lift,
            family_kernels: kernels,
            ..arrow_eval_config()
        },
    );
    for row in 1..=ELIGIBILITY_ROWS {
        e.set_cell_value("Sheet1", row, 1, LiteralValue::Number(1.0))
            .unwrap();
        e.set_cell_formula(
            "Sheet1",
            row,
            2,
            parse(formula.replace('@', &row.to_string())).unwrap(),
        )
        .unwrap();
    }
    for row in 1..=2 {
        e.set_cell_value("Sheet1", row, 26, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    e.evaluate_all().unwrap();
    let expected = if formula.starts_with("=IF(A@>0,7,") {
        7.0
    } else {
        1.0
    };
    for row in 1..=ELIGIBILITY_ROWS {
        assert_eq!(
            e.get_cell_value("Sheet1", row, 2),
            Some(LiteralValue::Number(expected)),
            "{formula} at row {row}"
        );
    }
    (e, calls)
}

#[test]
fn eligibility_lift_rejects_override_without_pure() {
    for formula in ["=IF(A@>0,7,ABS($Z$1))", "=IF(A@>0,ABS($Z$1),7)"] {
        let (e, calls) = eligibility_engine(formula, FnCaps::empty(), true, false);
        assert_eq!(e.lifted_members_for_test(), 0, "{formula}");
        assert_eq!(e.invariant_bound_members_for_test(), 0, "{formula}");
        let expected = if formula.starts_with("=IF(A@>0,7,") {
            0
        } else {
            ELIGIBILITY_ROWS as usize
        };
        assert_eq!(calls.load(Ordering::SeqCst), expected, "{formula}");
    }
}

#[test]
fn eligibility_binding_rejects_override_without_pure() {
    for formula in ["=IF(A@>0,7,ABS($Z$1))", "=IF(A@>0,ABS($Z$1),7)"] {
        let (e, calls) = eligibility_engine(formula, FnCaps::empty(), false, true);
        assert_eq!(e.lifted_members_for_test(), 0, "{formula}");
        assert_eq!(e.invariant_bound_members_for_test(), 0, "{formula}");
        let expected = if formula.starts_with("=IF(A@>0,7,") {
            0
        } else {
            ELIGIBILITY_ROWS as usize
        };
        assert_eq!(calls.load(Ordering::SeqCst), expected, "{formula}");
    }
}

#[test]
fn eligibility_lift_retains_pure_override() {
    let (e, calls) = eligibility_engine("=IF(A@>0,ABS($Z$1),7)", FnCaps::PURE, true, false);
    assert!(e.lifted_members_for_test() > 0);
    assert_eq!(e.invariant_bound_members_for_test(), 0);
    assert!(calls.load(Ordering::SeqCst) > 0);
}

#[test]
fn eligibility_binding_retains_pure_override() {
    let (e, calls) = eligibility_engine("=IF(A@>0,ABS($Z$1),7)", FnCaps::PURE, false, true);
    assert_eq!(e.lifted_members_for_test(), 0);
    assert!(e.invariant_bound_members_for_test() > 0);
    assert!(calls.load(Ordering::SeqCst) > 0);
}

#[test]
fn eligibility_specialized_memo_rejects_nonpure_key_subtrees() {
    for key in ["ABS(A@)", "ROUND(ABS(A@),0)", "ABS(A@)+0", "-(-ABS(A@))"] {
        let formula = format!("=MATCH({key},$Z$1:$Z$2,0)");
        let (e, calls) = eligibility_engine(&formula, FnCaps::empty(), false, true);
        assert_eq!(e.memo_hits_for_test(), 0, "{formula}");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            ELIGIBILITY_ROWS as usize,
            "{formula}"
        );
    }
}

#[test]
fn eligibility_specialized_memo_retains_pure_key_subtrees() {
    for key in ["ABS(A@)", "ROUND(ABS(A@),0)", "ABS(A@)+0", "-(-ABS(A@))"] {
        let formula = format!("=MATCH({key},$Z$1:$Z$2,0)");
        let (e, _) = eligibility_engine(&formula, FnCaps::PURE, false, true);
        assert!(e.memo_hits_for_test() > 0, "{formula}");
    }
}

#[test]
fn eligibility_general_memo_rejects_override_without_pure() {
    let (e, calls) = eligibility_engine(
        "=MATCH(ABS(A@),$Z$1:$Z$2,0)+0",
        FnCaps::empty(),
        false,
        true,
    );
    assert_eq!(e.memo_hits_for_test(), 0);
    assert_eq!(calls.load(Ordering::SeqCst), ELIGIBILITY_ROWS as usize);
}

#[test]
fn eligibility_general_memo_retains_pure_override() {
    let (e, _) = eligibility_engine("=MATCH(ABS(A@),$Z$1:$Z$2,0)+0", FnCaps::PURE, false, true);
    assert!(e.memo_hits_for_test() > 0);
}

fn engine(lift: bool, parallel: bool) -> Engine<TestWorkbook> {
    let config = EvalConfig {
        family_lift: lift,
        family_kernels: lift,
        enable_parallel: parallel,
        ..arrow_eval_config()
    };
    let mut e = Engine::new(TestWorkbook::new(), config);
    // Lookup table on Assumptions: keys A2:A4 (text), rates B2:B4, and a
    // numeric table D2:E6.
    for (r, (k, v)) in [("North", 1.5), ("South", 2.0), ("East", 0.5)]
        .iter()
        .enumerate()
    {
        let r = r as u32 + 2;
        e.set_cell_value("Assumptions", r, 1, LiteralValue::Text((*k).into()))
            .unwrap();
        e.set_cell_value("Assumptions", r, 2, LiteralValue::Number(*v))
            .unwrap();
    }
    for r in 2..=6 {
        e.set_cell_value(
            "Assumptions",
            r,
            4,
            LiteralValue::Number(f64::from(r) * 10.0),
        )
        .unwrap();
        e.set_cell_value(
            "Assumptions",
            r,
            5,
            LiteralValue::Number(f64::from(r) / 4.0),
        )
        .unwrap();
    }
    // Headers row 1 (text keys per column), data in column A.
    for (c, k) in [(2, "South"), (3, "East"), (4, "West"), (5, "North")] {
        e.set_cell_value("Sheet1", 1, c, LiteralValue::Text(k.into()))
            .unwrap();
    }
    for r in 2..=ROWS {
        e.set_cell_value("Sheet1", r, 1, LiteralValue::Number(f64::from(r % 9) - 2.0))
            .unwrap();
    }
    for c in 2..=5u32 {
        let col = (b'A' + (c - 1) as u8) as char;
        for r in 2..=ROWS {
            let f = format!(
                "=$A{r}*INDEX(Assumptions!$B$2:$B$4,MATCH({col}$1,Assumptions!$A$2:$A$4,0))+IFERROR(VLOOKUP(30,Assumptions!$D$2:$E$6,2,0),-1)"
            );
            e.set_cell_formula("Sheet1", r, c, parse(&f).unwrap())
                .unwrap();
        }
    }
    // A lookup keyed by each member's own cell: the general memo keys it
    // by that cell's value (the keys repeat down the column).
    for r in 2..=ROWS {
        e.set_cell_formula(
            "Sheet1",
            r,
            7,
            parse(format!(
                "=INDEX(Assumptions!$E$2:$E$6,MATCH($A{r}+4,Assumptions!$D$2:$D$6,1))*2"
            ))
            .unwrap(),
        )
        .unwrap();
    }
    // A whole-template invariant family.
    for r in 2..=ROWS {
        e.set_cell_formula(
            "Sheet1",
            r,
            6,
            parse("=INDEX(Assumptions!$B$2:$B$4,MATCH(B$1,Assumptions!$A$2:$A$4,0))").unwrap(),
        )
        .unwrap();
    }
    e
}

fn key(v: Option<LiteralValue>) -> String {
    match v {
        Some(LiteralValue::Number(x)) => format!("N{:016x}", x.to_bits()),
        other => format!("{other:?}"),
    }
}

#[test]
fn run_invariant_calls_match_the_walk_through_edits() {
    for parallel in [false, true] {
        let mut a = engine(true, parallel);
        let mut b = engine(false, parallel);
        type Edit = fn(&mut Engine<TestWorkbook>);
        let edits: Vec<(&str, Edit)> = vec![
            ("first eval", |_| {}),
            ("table value", |e| {
                e.set_cell_value("Assumptions", 3, 2, LiteralValue::Number(-4.0))
                    .unwrap();
            }),
            ("header key", |e| {
                e.set_cell_value("Sheet1", 1, 4, LiteralValue::Text("North".into()))
                    .unwrap();
            }),
            ("key becomes a number", |e| {
                e.set_cell_value("Sheet1", 1, 3, LiteralValue::Number(3.0))
                    .unwrap();
            }),
            ("numeric table", |e| {
                e.set_cell_value("Assumptions", 3, 4, LiteralValue::Number(99.0))
                    .unwrap();
            }),
            ("data", |e| {
                e.set_cell_value("Sheet1", 50, 1, LiteralValue::Text("x".into()))
                    .unwrap();
            }),
        ];
        for (label, edit) in edits {
            edit(&mut a);
            edit(&mut b);
            a.evaluate_all().unwrap();
            b.evaluate_all().unwrap();
            for r in 1..=ROWS {
                for c in 1..=7 {
                    assert_eq!(
                        key(a.get_cell_value("Sheet1", r, c)),
                        key(b.get_cell_value("Sheet1", r, c)),
                        "parallel={parallel} {label}: R{r}C{c}"
                    );
                }
            }
        }
        assert!(a.lifted_members_for_test() >= u64::from(ROWS));
        assert_eq!(b.lifted_members_for_test(), 0);
        assert!(
            a.memo_hits_for_test() > u64::from(ROWS) / 2,
            "general memo hits"
        );
    }
}

#[test]
fn invariant_root_evaluates_once_and_preserves_values_and_formats() {
    for parallel in [false, true] {
        let run = |fast| {
            let mut engine = Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    family_kernels: fast,
                    family_lift: false,
                    enable_parallel: parallel,
                    temporal_egress: TemporalEgress::Serial,
                    ..arrow_eval_config()
                },
            );
            engine.enable_operation_diagnostics(1);
            engine
                .set_cell_value("Sheet1", 1, 26, LiteralValue::Number(2024.0))
                .unwrap();
            for row in 1..=ROWS {
                engine
                    .set_cell_formula("Sheet1", row, 2, parse("=DATE($Z$1,12,1)").unwrap())
                    .unwrap();
            }
            engine.evaluate_all().unwrap();
            let out = |e: &Engine<_>| {
                (1..=ROWS)
                    .map(|r| {
                        (
                            key(e.get_cell_value("Sheet1", r, 2)),
                            e.effective_format_id("Sheet1", r, 2),
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let first = out(&engine);
            assert!(first.iter().all(|(_, f)| *f == Some(FormatId::DATE)));
            let first_count = engine.broadcast_root_evaluations_for_test();
            engine
                .set_cell_value("Sheet1", 1, 26, LiteralValue::Number(2025.0))
                .unwrap();
            engine.evaluate_all().unwrap();
            let second = out(&engine);
            assert!(second.iter().all(|(_, f)| *f == Some(FormatId::DATE)));
            assert_ne!(first, second);
            let evidence = engine.operation_diagnostics().unwrap().unwrap();
            assert_eq!(evidence.logical_cell_reason_count, 0);
            assert_eq!(evidence.physical_unavailable_observations, Some(0));
            let count = engine.broadcast_root_evaluations_for_test();
            assert_eq!((first_count, count), if fast { (1, 2) } else { (0, 0) });
            (first, second)
        };
        assert_eq!(run(true), run(false), "parallel={parallel}");
    }
}

#[test]
fn invariant_root_uses_whole_range_arguments_across_edits() {
    let formulas = [
        "=IFERROR(MATCH($D$1,$A$1:$A$3,0),-1)",
        "=INDEX($B$1:$B$3,MATCH($D$1,$A$1:$A$3,$D$2))",
        "=IFERROR(VLOOKUP($D$1,$A$1:$B$3,2,FALSE),-1)",
        "=SUMPRODUCT($A$1:$A$3,$B$1:$B$3)",
        "=IF($D$1>1.5,10,20)",
    ];
    for parallel in [false, true] {
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel: parallel,
                family_lift: false,
                ..arrow_eval_config()
            },
        );
        for row in 1..=3 {
            for (col, value) in [(1, row), (2, row * 10)] {
                engine
                    .set_cell_value("Sheet1", row, col, LiteralValue::Number(f64::from(value)))
                    .unwrap();
            }
        }
        engine
            .set_cell_value("Sheet1", 2, 4, LiteralValue::Number(1.0))
            .unwrap();
        for row in 1..=ROWS {
            for (i, formula) in formulas.iter().enumerate() {
                engine
                    .set_cell_formula("Sheet1", row, 5 + i as u32, parse(formula).unwrap())
                    .unwrap();
            }
        }
        for (needle, expected, evaluations) in [
            (2.0, [2.0, 20.0, 20.0, 140.0, 10.0], 5),
            (1.5, [-1.0, 10.0, -1.0, 140.0, 20.0], 9),
        ] {
            engine
                .set_cell_value("Sheet1", 1, 4, LiteralValue::Number(needle))
                .unwrap();
            engine.evaluate_all().unwrap();
            for row in 1..=ROWS {
                for (i, value) in expected.iter().enumerate() {
                    assert_eq!(
                        engine.get_cell_value("Sheet1", row, 5 + i as u32),
                        Some(LiteralValue::Number(*value)),
                        "{} at row {row}, needle={needle}, parallel={parallel}",
                        formulas[i]
                    );
                }
            }
            assert_eq!(engine.broadcast_root_evaluations_for_test(), evaluations);
        }
    }
}

#[test]
fn invariant_root_does_not_broadcast_across_literal_bindings_or_varying_refs() {
    for parallel in [false, true] {
        let run = |fast| {
            let mut engine = Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    family_kernels: fast,
                    family_lift: false,
                    enable_parallel: parallel,
                    ..arrow_eval_config()
                },
            );
            for (row, value) in [(1, 10.0), (2, 20.0)] {
                engine
                    .set_cell_value("Sheet1", row, 26, LiteralValue::Number(value))
                    .unwrap();
            }
            for row in 1..=ROWS {
                engine
                    .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
                    .unwrap();
                for (col, formula) in [
                    (
                        2,
                        format!("=INDEX($Z$1:$Z$2,{})", 1 + (row > ROWS / 2) as u32),
                    ),
                    (3, format!("=ABS(A{row})")),
                ] {
                    engine
                        .set_cell_formula("Sheet1", row, col, parse(&formula).unwrap())
                        .unwrap();
                }
            }
            engine.evaluate_all().unwrap();
            (1..=ROWS)
                .map(|r| {
                    (
                        key(engine.get_cell_value("Sheet1", r, 2)),
                        key(engine.get_cell_value("Sheet1", r, 3)),
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(run(true), run(false), "parallel={parallel}");
    }
}

#[test]
fn invariant_root_preserves_metered_requests_and_unavailable_evidence() {
    let (mut unsupported, calls) = eligibility_engine("=ABS($Z$1)", FnCaps::PURE, false, true);
    assert_eq!(unsupported.broadcast_root_evaluations_for_test(), 0);
    assert_eq!(calls.load(Ordering::Relaxed), ELIGIBILITY_ROWS as usize);
    unsupported.enable_operation_diagnostics(3);
    for row in 1..=ELIGIBILITY_ROWS {
        unsupported
            .set_cell_formula(
                "Sheet1",
                row,
                2,
                parse("=IF(TRUE,__BROADCAST_UNKNOWN(),0)").unwrap(),
            )
            .unwrap();
    }
    unsupported.evaluate_all().unwrap();
    let evidence = unsupported.operation_diagnostics().unwrap().unwrap();
    assert_eq!(
        evidence.logical_cell_reason_count,
        ELIGIBILITY_ROWS as usize
    );
    assert_eq!(evidence.samples.len(), 3);

    let mut metered = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_lift: false,
            enable_parallel: false,
            ..arrow_eval_config()
        },
    );
    for row in 1..=ELIGIBILITY_ROWS {
        metered
            .set_cell_formula("Sheet1", row, 2, parse("=ABS($Z$1)").unwrap())
            .unwrap();
    }
    let cancelled = CancelToken::new();
    cancelled.cancel();
    assert!(metered.evaluate_all_cancellable(cancelled).is_err());
    metered
        .set_cell_value("Sheet1", 1, 26, LiteralValue::Number(-5.0))
        .unwrap();
    let mut budgets = crate::engine::EvaluationBudgets::default();
    budgets.work.max_work_units = Some(100_000);
    metered.set_evaluation_budgets_for_test(budgets);
    metered.evaluate_all().unwrap();
    assert_eq!(metered.broadcast_root_evaluations_for_test(), 0);
    assert_eq!(
        metered.get_cell_value("Sheet1", 5, 2),
        Some(LiteralValue::Number(5.0))
    );
}

#[test]
fn invariant_nested_logical_returns_normalize_signed_zero_through_edits() {
    crate::builtins::load_builtins();
    for diagnostics in [false, true] {
        for family_execution in [false, true] {
            for inner in [
                "IF(TRUE,A1,1)",
                "IFERROR(A1,1)",
                "IFNA(A1,1)",
                "IF(TRUE,$A$1,1)",
                "IFERROR($A$1,1)",
                "IFNA($A$1,1)",
            ] {
                let mut engine = Engine::new(
                    TestWorkbook::new(),
                    EvalConfig {
                        family_execution,
                        enable_parallel: false,
                        ..arrow_eval_config()
                    },
                );
                if diagnostics {
                    engine.enable_operation_diagnostics(1);
                }
                // Repeated formulas cover the per-cell and family interpreter paths;
                // absolute references also keep the nested call invariant in the run.
                for row in 1..=8 {
                    engine
                        .set_cell_formula(
                            "Sheet1",
                            row,
                            2,
                            parse(format!("=TEXT({inner},\"General\")")).unwrap(),
                        )
                        .unwrap();
                }
                for (value, expected) in [(-0.0, "0"), (4.0, "4"), (-0.0, "0")] {
                    engine
                        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(value))
                        .unwrap();
                    engine.evaluate_all().unwrap();
                    for row in 1..=8 {
                        assert_eq!(
                            engine.get_cell_value("Sheet1", row, 2),
                            Some(LiteralValue::Text(expected.into())),
                            "{inner}, diagnostics={diagnostics}, family_execution={family_execution}, value={value}, row={row}",
                        );
                    }
                }
            }
        }
    }
}

/// `@` over a call that gives a range takes the cell in the member's own row,
/// so a call around it has another value in each row.
#[test]
fn implicit_intersection_of_a_range_result_is_not_one_value_for_the_run() {
    for formula in [
        "=B{r}*0+MATCH(@INDEX($A$1:$A$40,0),$A$1:$A$40,0)",
        "=IFERROR(MATCH(@INDEX($A$1:$A$40,0),$A$1:$A$40,0)/1,-1)",
        "=B{r}*0+ABS(@INDEX($A$1:$A$40,0))",
    ] {
        for family in [true, false] {
            let mut e = Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    enable_parallel: false,
                    family_execution: family,
                    ..arrow_eval_config()
                },
            );
            for row in 1..=40 {
                e.set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
                    .unwrap();
                let text = formula.replace("{r}", &row.to_string());
                e.set_cell_formula("Sheet1", row, 3, parse(&text).unwrap())
                    .unwrap();
            }
            e.evaluate_all().unwrap();
            for row in 1..=40 {
                assert_eq!(
                    e.get_cell_value("Sheet1", row, 3),
                    Some(LiteralValue::Number(f64::from(row))),
                    "{formula}, family={family}, row {row}"
                );
            }
        }
    }
}
