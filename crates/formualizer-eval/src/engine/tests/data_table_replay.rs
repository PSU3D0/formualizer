//! What a data-table trial evaluates, charges and stops on.
//!
//! `_TEST_TRACE(id, value)` records each evaluation of a formula a trial
//! reads, as `id:value`; the value tells the trials apart. Every case
//! asserts what must hold for any range backing (one evaluation per formula
//! per trial, the same evaluations with or without a public `sheet()`
//! consumer or an owned fallback, exact work and cancellation boundaries) and
//! prints one canonical `TRIAL_REPLAY|` line, so two engine versions can be
//! compared line by line.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::engine::arena::ast::XLSX_DATA_TABLE_NODE_NAME;
use crate::engine::{
    CancelToken, DeadlineResourceBudget, Engine, EvalConfig, EvaluationBudgets, WorkResourceBudget,
};
use crate::function::Function;
use crate::test_workbook::TestWorkbook;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ExcelError, ExcelErrorExtra, LiteralValue};
use formualizer_parse::parser::{ASTNode, ASTNodeType, parse};

#[derive(Default)]
struct Log {
    calls: Mutex<Vec<String>>,
    /// Cancel this token during the n-th recorded call.
    cancel_at: Mutex<Option<(CancelToken, usize)>>,
}

fn show(value: &LiteralValue) -> String {
    match value {
        LiteralValue::Number(n) => format!("{n}"),
        LiteralValue::Int(n) => format!("{n}"),
        LiteralValue::Error(e) => format!("#{:?}", e.kind),
        LiteralValue::Empty => "empty".to_owned(),
        other => format!("{other:?}"),
    }
}

struct Trace(Arc<Log>);

impl Function for Trace {
    fn name(&self) -> &'static str {
        "_TEST_TRACE"
    }
    fn min_args(&self) -> usize {
        2
    }
    fn arg_schema(&self) -> &'static [crate::args::ArgSchema] {
        &crate::builtins::utils::ARG_ANY_TWO[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let id = args[0].value()?.into_literal();
        let value = args[1].value()?.into_literal();
        let mut calls = self.0.calls.lock().unwrap();
        calls.push(format!("{}:{}", show(&id), show(&value)));
        if let Some((token, at)) = &*self.0.cancel_at.lock().unwrap()
            && calls.len() == *at
        {
            token.cancel();
        }
        Ok(CalcValue::Scalar(value))
    }
}

/// The sum of the numbers of a range, read through its public `sheet()`.
struct Peek;

impl Function for Peek {
    fn name(&self) -> &'static str {
        "_TEST_PEEK"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [crate::args::ArgSchema] {
        &crate::builtins::utils::ARG_ANY_ONE[..]
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let view = args[0].range_view()?;
        let sheet = view.sheet();
        let (rows, cols) = view.dims();
        let mut sum = 0.0;
        for r in 0..rows {
            for c in 0..cols {
                match sheet.get_cell_value(view.start_row() + r, view.start_col() + c) {
                    LiteralValue::Number(n) => sum += n,
                    LiteralValue::Int(n) => sum += n as f64,
                    _ => {}
                }
            }
        }
        Ok(CalcValue::Scalar(LiteralValue::Number(sum)))
    }
}

/// `text` with its `_FZ_XLSX_DATA_TABLE` calls named as the XLSX loader names them.
fn ast(text: &str) -> ASTNode {
    fn rename(node: &mut ASTNode) {
        match &mut node.node_type {
            ASTNodeType::Function { name, args } => {
                if name == "_FZ_XLSX_DATA_TABLE" {
                    *name = XLSX_DATA_TABLE_NODE_NAME.to_owned();
                }
                args.iter_mut().for_each(rename);
            }
            ASTNodeType::BinaryOp { left, right, .. } => {
                rename(left);
                rename(right);
            }
            ASTNodeType::UnaryOp { expr, .. } => rename(expr),
            _ => {}
        }
    }
    let mut ast = parse(text).unwrap();
    rename(&mut ast);
    ast
}

/// A generous deadline arms the request ledger, so work is counted.
fn budgets(work: Option<u64>, deadline: Duration) -> EvaluationBudgets {
    EvaluationBudgets {
        deadline: DeadlineResourceBudget {
            max_elapsed: Some(deadline),
        },
        work: WorkResourceBudget {
            max_work_units: work,
        },
        ..EvaluationBudgets::default()
    }
}

const ROOMY: Duration = Duration::from_secs(600);

/// Layout (Sheet1): `B1:B5` = `_TEST_TRACE(k, $H$1*k)`, `B6` = 100, input
/// `H1` = 1, model `J1`, trial values `K1:K3` = 2, 3, 4, and the data-table
/// cells `L1:L3` = `TABLE(J1, K_i -> H1)`.
fn book(log: &Arc<Log>, budgets: EvaluationBudgets, model: &str) -> Engine<TestWorkbook> {
    let workbook = TestWorkbook::new()
        .with_function(Arc::new(Trace(Arc::clone(log))))
        .with_function(Arc::new(Peek));
    let config = EvalConfig {
        enable_parallel: false,
        ..EvalConfig::default()
    }
    .with_evaluation_budgets(budgets);
    let mut e = Engine::new(workbook, config);
    e.enable_what_if_tables();
    for k in 1..=5 {
        e.set_cell_formula("Sheet1", k, 2, ast(&format!("=_TEST_TRACE({k},$H$1*{k})")))
            .unwrap();
    }
    e.set_cell_value("Sheet1", 6, 2, LiteralValue::Number(100.))
        .unwrap();
    e.set_cell_value("Sheet1", 1, 8, LiteralValue::Number(1.))
        .unwrap();
    e.set_cell_formula("Sheet1", 1, 10, ast(model)).unwrap();
    for (row, trial) in [(1, 2.), (2, 3.), (3, 4.)] {
        e.set_cell_value("Sheet1", row, 11, LiteralValue::Number(trial))
            .unwrap();
        e.set_cell_formula(
            "Sheet1",
            row,
            12,
            ast(&format!("=_FZ_XLSX_DATA_TABLE(J1,K{row},H1)")),
        )
        .unwrap();
    }
    e
}

#[derive(Debug, PartialEq)]
struct Run {
    outcome: String,
    values: Vec<String>,
    calls: Vec<String>,
    work: Option<u64>,
}

fn run(case: &str, log: &Arc<Log>, e: &mut Engine<TestWorkbook>, cells: &[(u32, u32)]) -> Run {
    run_with(case, log, e, cells, None)
}

fn run_with(
    case: &str,
    log: &Arc<Log>,
    e: &mut Engine<TestWorkbook>,
    cells: &[(u32, u32)],
    cancel: Option<CancelToken>,
) -> Run {
    log.calls.lock().unwrap().clear();
    let cancelled = cancel.is_some();
    let result = match cancel {
        Some(token) => e.evaluate_all_cancellable(token),
        None => e.evaluate_all(),
    };
    let outcome = match result {
        Ok(_) => "ok".to_owned(),
        Err(error) => match error.extra() {
            ExcelErrorExtra::Resource { detail } => {
                format!("err:{:?}:{:?}", error.kind, detail.reason)
            }
            _ => format!("err:{:?}", error.kind),
        },
    };
    let values = cells
        .iter()
        .map(|&(row, col)| {
            show(
                &e.get_cell_value("Sheet1", row, col)
                    .unwrap_or(LiteralValue::Empty),
            )
        })
        .collect();
    let run = Run {
        outcome,
        values,
        // The evaluations a trial makes are compared as a multiset: the order
        // of the formulas within one range read is not stable between engines.
        calls: {
            let mut calls = log.calls.lock().unwrap().clone();
            calls.sort();
            calls
        },
        work: e
            .last_evaluation_resource_request_stats()
            .map(|stats| stats.ledger.work_charged),
    };
    // Which calls precede a cancellation depends on that order too: only
    // their number is comparable.
    let calls = if cancelled {
        format!("{} calls", run.calls.len())
    } else {
        run.calls.join(",")
    };
    println!(
        "TRIAL_REPLAY|{case}|{}|{}|work={:?}|calls={calls}",
        run.outcome,
        run.values.join(","),
        run.work,
    );
    run
}

const MODEL_AND_TABLES: &[(u32, u32)] = &[(1, 10), (1, 12), (2, 12), (3, 12)];

fn number(n: f64) -> String {
    show(&LiteralValue::Number(n))
}

/// Each trial evaluates each formula it reads once; a public `sheet()`
/// consumer and an owned fallback add no evaluation and keep the order.
#[test]
fn trials_evaluate_each_read_formula_once_whatever_the_backing() {
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:B6)");
    let plain = run("plain", &log, &mut e, MODEL_AND_TABLES);
    assert_eq!(plain.outcome, "ok");
    assert_eq!(
        plain.values,
        [115., 130., 145., 160.].map(number).to_vec(),
        "model 15*H1+100 per trial"
    );
    assert_eq!(plain.calls.len(), 5 + 3 * 5, "{:?}", plain.calls);

    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:B6)+_TEST_PEEK(B1:B6)");
    let peek = run("sheet_consumer", &log, &mut e, MODEL_AND_TABLES);
    assert_eq!(peek.outcome, "ok");
    assert_eq!(peek.values, [230., 260., 290., 320.].map(number).to_vec());
    assert_eq!(peek.calls, plain.calls);

    // The input column has no stored chunk, so a trial range that covers
    // the input after its formulas cannot use a sparse projection.
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:H6)");
    let id = e.graph.sheet_id_mut("Sheet1");
    let sheet = e.arrow_sheet_by_id_mut(id).unwrap();
    sheet.columns[7].chunks.clear();
    sheet.columns[7].sparse_chunks.clear();
    let late = run("owned_late_input", &log, &mut e, MODEL_AND_TABLES);
    assert_eq!(late.outcome, "ok");
    // Live, H1 is now empty; a trial substitutes it.
    assert_eq!(late.values, [100., 132., 148., 164.].map(number).to_vec());
    // Live, the formulas see the empty input; the trials make the same calls.
    let trials_only = |run: &Run, live_input: f64| {
        let live: Vec<_> = (1..=5)
            .map(|k| format!("{k}:{}", number(f64::from(k) * live_input)))
            .collect();
        run.calls
            .iter()
            .filter(|call| !live.contains(call))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(late.calls.len(), plain.calls.len());
    assert_eq!(trials_only(&late, 0.), trials_only(&plain, 1.));

    // The same range with the input stored, and with the input a formula:
    // a coordinate that is both a formula and a substituted input.
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:H6)");
    let inside = run("input_inside_range", &log, &mut e, MODEL_AND_TABLES);
    assert_eq!(inside.values, [116., 132., 148., 164.].map(number).to_vec());
    assert_eq!(inside.calls, plain.calls);
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:H6)");
    e.set_cell_formula("Sheet1", 1, 8, ast("=_TEST_TRACE(0,1)"))
        .unwrap();
    let collision = run("input_is_formula", &log, &mut e, MODEL_AND_TABLES);
    assert_eq!(collision.outcome, "ok");
    assert_eq!(
        collision.values,
        [116., 132., 148., 164.].map(number).to_vec()
    );
}

/// Error values, nesting, cycles and the depth limit end the same way.
#[test]
fn trial_failures_nesting_and_limits() {
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:B6)");
    e.set_cell_formula("Sheet1", 3, 2, ast("=_TEST_TRACE(3,1/($H$1-3))"))
        .unwrap();
    let failing = run("error_value", &log, &mut e, MODEL_AND_TABLES);
    assert_eq!(failing.outcome, "ok");
    assert_eq!(failing.values[2], "#Div");
    assert_eq!(failing.calls.len(), 5 + 3 * 5, "{:?}", failing.calls);

    // M1 reads the table L1, so each outer trial runs an inner one.
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:B6)");
    e.set_cell_formula("Sheet1", 1, 13, ast("=L1+SUM(B1:B6)"))
        .unwrap();
    for row in 1..=2 {
        e.set_cell_formula(
            "Sheet1",
            row,
            14,
            ast(&format!("=_FZ_XLSX_DATA_TABLE(M1,K{row},H1)")),
        )
        .unwrap();
    }
    let nested = run("nested", &log, &mut e, &[(1, 13), (1, 14), (2, 14)]);
    assert_eq!(nested.outcome, "ok");
    assert_eq!(nested.values, [245., 260., 275.].map(number).to_vec());

    // B4 reads a table whose model reads B4.
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:B6)");
    e.set_cell_formula("Sheet1", 4, 2, ast("=_TEST_TRACE(4,L1)"))
        .unwrap();
    let cycle = run("cycle", &log, &mut e, MODEL_AND_TABLES);
    assert!(cycle.values.iter().any(|v| v == "#Circ"), "{cycle:?}");

    // A chain of 34 tables, each reading the previous one inside its trial.
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:B6)");
    for k in 1..=34 {
        let model = if k == 1 {
            "=SUM(B1:B6)".to_owned()
        } else {
            format!("=Q{}+1", k - 1)
        };
        e.set_cell_formula("Sheet1", k, 16, ast(&model)).unwrap();
        e.set_cell_formula(
            "Sheet1",
            k,
            17,
            ast(&format!("=_FZ_XLSX_DATA_TABLE(P{k},K1,H1)")),
        )
        .unwrap();
    }
    let chain: Vec<_> = (1..=34).map(|k| (k, 17)).collect();
    let depth = run("depth_limit", &log, &mut e, &chain);
    assert_eq!(depth.values[0], number(130.));
    assert_eq!(depth.values[1], number(131.));
    assert_eq!(depth.values[33], "#Circ");
}

/// The work a request charges is a hard boundary: exactly enough succeeds,
/// one unit less fails. A deadline already past and a cancellation during a
/// known evaluation stop at the same point.
#[test]
fn trial_work_deadline_and_cancellation_boundaries() {
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:B6)+_TEST_PEEK(B1:B6)");
    let free = run("work_unbudgeted", &log, &mut e, MODEL_AND_TABLES);
    let charged = free.work.expect("an armed request counts its work");

    let log = Arc::new(Log::default());
    let mut e = book(
        &log,
        budgets(Some(charged), ROOMY),
        "=SUM(B1:B6)+_TEST_PEEK(B1:B6)",
    );
    let exact = run("work_exact", &log, &mut e, MODEL_AND_TABLES);
    assert_eq!(exact.outcome, "ok");
    assert_eq!(exact.values, free.values);
    assert_eq!(exact.calls, free.calls);

    let log = Arc::new(Log::default());
    let mut e = book(
        &log,
        budgets(Some(charged - 1), ROOMY),
        "=SUM(B1:B6)+_TEST_PEEK(B1:B6)",
    );
    let short = run("work_one_short", &log, &mut e, MODEL_AND_TABLES);
    assert!(short.outcome.ends_with(":WorkUnits"), "{short:?}");

    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, Duration::from_nanos(1)), "=SUM(B1:B6)");
    std::thread::sleep(Duration::from_millis(5));
    let expired = run("deadline_expired", &log, &mut e, MODEL_AND_TABLES);
    assert!(expired.outcome.starts_with("err:"), "{expired:?}");

    // Cancel during the second evaluation of the first trial: the trial's
    // next read polls the token and stops before evaluating anything else.
    let log = Arc::new(Log::default());
    let mut e = book(&log, budgets(None, ROOMY), "=SUM(B1:B6)");
    let token = CancelToken::new();
    *log.cancel_at.lock().unwrap() = Some((token.clone(), 7));
    let cancelled = run_with(
        "cancel_at_read",
        &log,
        &mut e,
        MODEL_AND_TABLES,
        Some(token),
    );
    assert_eq!(cancelled.outcome, "err:Cancelled");
    assert_eq!(cancelled.calls.len(), 7, "{:?}", cancelled.calls);
}
