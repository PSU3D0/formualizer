use super::*;
use crate::test_workbook::TestWorkbook;
use formualizer_parse::parser::{ASTNode, ASTNodeType};
use std::sync::Arc;

#[test]
fn irr_charges_work_during_root_iterations() {
    use crate::engine::{Engine, EvalConfig, EvaluationBudgets, WorkResourceBudget};
    use formualizer_common::{ExcelErrorExtra, ResourceExhaustionReason};
    use formualizer_parse::parser::parse;

    let formula = parse("=IRR({-100,50,70})").unwrap();
    let mut engine = Engine::new(
        TestWorkbook::default(),
        EvalConfig::default().with_evaluation_budgets(EvaluationBudgets {
            work: WorkResourceBudget {
                max_work_units: Some(12),
            },
            ..EvaluationBudgets::default()
        }),
    );
    engine.set_cell_formula("Sheet1", 1, 1, formula).unwrap();
    let error = engine.evaluate_all().unwrap_err();
    assert!(matches!(
        error.extra(),
        ExcelErrorExtra::Resource { detail } if detail.reason == ResourceExhaustionReason::WorkUnits
    ));
}

#[test]
fn mirr_charges_work_for_ignored_cells() {
    use crate::engine::{Engine, EvalConfig, EvaluationBudgets, WorkResourceBudget};
    use formualizer_common::{ExcelErrorExtra, ResourceExhaustionReason};
    use formualizer_parse::parser::parse;

    let mut engine = Engine::new(
        TestWorkbook::default(),
        EvalConfig::default().with_evaluation_budgets(EvaluationBudgets {
            work: WorkResourceBudget {
                max_work_units: Some(64),
            },
            ..EvaluationBudgets::default()
        }),
    );
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Int(-100))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 512, 1, LiteralValue::Int(125))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=MIRR(A1:A512,0,0)").unwrap())
        .unwrap();
    let error = engine.evaluate_all().unwrap_err();
    assert!(matches!(
        error.extra(),
        ExcelErrorExtra::Resource { detail } if detail.reason == ResourceExhaustionReason::WorkUnits
    ));
}

#[test]
fn periodic_and_dated_returns_have_distinct_convergence() {
    let cashflows = [-2200.0, -180.0, -140.0, -90.0, -40.0, 10.0];
    let dates = [0.0, 365.0, 730.0, 1096.0, 1461.0, 1826.0];
    assert_eq!(
        irr_solve(&cashflows, 0.1, None).unwrap_err().kind,
        ExcelErrorKind::Num
    );
    close(
        irr_solve(&cashflows, -0.83, None).unwrap(),
        -0.8358845875019987,
    );
    close(
        xirr_solve(&cashflows, &dates, 0.1, true, None).unwrap(),
        -0.8358302572412981,
    );
}

#[test]
fn xirr_preserves_scalar_errors_and_operation_failures_in_vectors() {
    use formualizer_common::{ExcelErrorExtra, ResourceExhaustionDetail, ResourceExhaustionReason};

    let workbook = TestWorkbook::new();
    let ctx = workbook.interpreter();
    let run = |first: LiteralValue| {
        let nodes = [first, LiteralValue::Int(1)]
            .map(|value| ASTNode::new(ASTNodeType::Literal(value), None));
        let args = nodes
            .iter()
            .map(|n| ArgumentHandle::new(n, &ctx))
            .collect::<Vec<_>>();
        XirrFn
            .eval(&args, &ctx.function_context(None))
            .map(CalcValue::into_literal)
    };
    let scalar_error = LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na));
    assert_eq!(run(scalar_error.clone()).unwrap(), scalar_error);

    let resource = ExcelError::new(ExcelErrorKind::Calc).with_extra(ExcelErrorExtra::Resource {
        detail: Box::new(ResourceExhaustionDetail {
            reason: ResourceExhaustionReason::WorkUnits,
            limit: 1,
            observed: 2,
            request_id: None,
        }),
    });
    for error in [ExcelError::new(ExcelErrorKind::Cancelled), resource] {
        let value = LiteralValue::Error(error.clone());
        assert_eq!(run(value.clone()).unwrap_err(), error);
        assert_eq!(
            run(LiteralValue::Array(vec![vec![value]])).unwrap_err(),
            error
        );
    }
}

#[test]
fn xirr_rounds_a_unique_solution_consistently_across_guesses() {
    let flows = [-1000.0, 250.0, 300.0, 350.0, 400.0];
    let dates = [45658.0, 45748.0, 45839.0, 45931.0, 46023.0];
    for guess in [0.1, 0.2] {
        let actual = xirr_solve(&flows, &dates, guess, true, None).unwrap();
        // The root to 50 digits is 0.49222183492702061243...; the earlier expected value, 0.4922218382358551, was
        // the rounded result of a bisection that stopped at 1e-8.
        assert!((actual - 0.492_221_834_927_020_6).abs() < 1e-14, "{actual}");
    }
}

#[test]
fn xirr_uses_guess_to_select_among_multiple_solutions() {
    let flows = [-100.0, 230.0, -132.0];
    let dates = [0.0, 365.0, 730.0];
    close(xirr_solve(&flows, &dates, 0.05, true, None).unwrap(), 0.1);
    close(xirr_solve(&flows, &dates, 0.25, true, None).unwrap(), 0.2);
}

fn evaluate_slice(name: &str, values: &[f64]) -> LiteralValue {
    let wb = TestWorkbook::new()
        .with_function(Arc::new(PmtFn))
        .with_function(Arc::new(IpmtFn))
        .with_function(Arc::new(PpmtFn))
        .with_function(Arc::new(CumipmtFn))
        .with_function(Arc::new(CumprincFn));
    let ctx = wb.interpreter();
    let nodes: Vec<_> = values
        .iter()
        .map(|&v| ASTNode::new(ASTNodeType::Literal(LiteralValue::Number(v)), None))
        .collect();
    let args: Vec<_> = nodes.iter().map(|n| ArgumentHandle::new(n, &ctx)).collect();
    ctx.context
        .get_function("", name)
        .unwrap()
        .dispatch(&args, &ctx.function_context(None))
        .unwrap()
        .into_literal()
}

fn evaluate(name: &str, values: [f64; 6]) -> LiteralValue {
    evaluate_slice(name, &values)
}

fn amount_slice(name: &str, values: &[f64]) -> f64 {
    match evaluate_slice(name, values) {
        LiteralValue::Number(v) => v,
        other => panic!("{name}: expected number, got {other:?}"),
    }
}

fn amount(name: &str, values: [f64; 6]) -> f64 {
    amount_slice(name, &values)
}

fn close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-7,
        "actual={actual}, expected={expected}"
    );
}

// Independent positive-cash-flow amortization schedule, not PMT/IPMT/PPMT.
// An annuity-due payment occurs at time zero; each later payment covers
// interest accrued on the balance remaining after the previous payment.
fn schedule(rate: f64, nper: usize, pv: f64, beginning: bool) -> Vec<(f64, f64)> {
    let payment = pv * rate
        / (1.0 - (1.0 + rate).powf(-(nper as f64)))
        / if beginning { 1.0 + rate } else { 1.0 };
    let mut balance = pv;
    (0..nper)
        .map(|period| {
            let interest = if beginning && period == 0 {
                0.0
            } else {
                balance * rate
            };
            let principal = payment - interest;
            balance -= principal;
            (-interest, -principal)
        })
        .collect()
}

#[test]
fn cumulative_loan_contract_interest() {
    close(
        amount("CUMIPMT", [0.005, 360.0, 100000.0, 1.0, 12.0, 0.0]),
        -5966.594589556309,
    );
}

#[test]
fn cumulative_loan_contract_principal() {
    close(
        amount("CUMPRINC", [0.005, 360.0, 100000.0, 1.0, 12.0, 0.0]),
        -1228.011712276774,
    );
}

#[test]
fn cumulative_loan_end_of_period_recurrence() {
    matches_timing_specific_recurrence(false);
}

#[test]
fn cumulative_loan_beginning_of_period_recurrence() {
    matches_timing_specific_recurrence(true);
}

fn matches_timing_specific_recurrence(beginning: bool) {
    for (rate, nper, pv) in [(0.005, 360, 100000.0), (0.03, 24, 2500.0)] {
        let oracle = schedule(rate, nper, pv, beginning);
        for (start, end) in [(1, 1), (2, 2), (12, 12), (1, 12), (13, 24), (1, nper)] {
            let args = [
                rate,
                nper as f64,
                pv,
                start as f64,
                end as f64,
                beginning as u8 as f64,
            ];
            close(
                amount("CUMIPMT", args),
                oracle[start - 1..end].iter().map(|p| p.0).sum(),
            );
            close(
                amount("CUMPRINC", args),
                oracle[start - 1..end].iter().map(|p| p.1).sum(),
            );
        }
        close(
            amount(
                "CUMPRINC",
                [
                    rate,
                    nper as f64,
                    pv,
                    1.0,
                    nper as f64,
                    beginning as u8 as f64,
                ],
            ),
            -pv,
        );
        for name in ["CUMIPMT", "CUMPRINC"] {
            let args = [rate, nper as f64, pv, 1.0, 24.0, beginning as u8 as f64];
            close(
                amount(name, args),
                amount(name, [rate, nper as f64, pv, 1.0, 12.0, args[5]])
                    + amount(name, [rate, nper as f64, pv, 13.0, 24.0, args[5]]),
            );
        }
    }
}

#[test]
fn cumulative_loan_single_payment_timing() {
    for timing in [0.0, 1.0] {
        close(
            amount("CUMIPMT", [0.07, 1.0, 900.0, 1.0, 1.0, timing]),
            if timing == 0.0 { -63.0 } else { 0.0 },
        );
        close(
            amount("CUMPRINC", [0.07, 1.0, 900.0, 1.0, 1.0, timing]),
            -900.0,
        );
    }
}

#[test]
fn cumulative_loan_fractional_arguments_truncate() {
    for name in ["CUMIPMT", "CUMPRINC"] {
        for timing in [0.0, 1.0] {
            close(
                amount(name, [0.005, 360.9, 100000.0, 1.9, 12.9, timing + 0.9]),
                amount(name, [0.005, 360.0, 100000.0, 1.0, 12.0, timing]),
            );
        }
    }
}

#[test]
fn cumulative_loan_invalid_domains() {
    for name in ["CUMIPMT", "CUMPRINC"] {
        for (index, invalid) in [
            (0, 0.0),
            (0, -0.005),
            (1, 0.0),
            (1, -1.0),
            (1, 0.9),
            (2, 0.0),
            (2, -100000.0),
            (3, 0.0),
            (3, 0.9),
            (3, -1.0),
            (3, 13.0),
            (4, 0.0),
            (4, 361.0),
            (5, -1.0),
            (5, 2.0),
        ] {
            let mut args = [0.005, 360.0, 100000.0, 1.0, 12.0, 0.0];
            args[index] = invalid;
            assert!(
                matches!(evaluate(name, args), LiteralValue::Error(e) if e.kind == ExcelErrorKind::Num),
                "{name}: {args:?}"
            );
        }
    }
}

#[test]
fn ipmt_ppmt_type1_annuity_due_repro() {
    let rate = 0.05 / 12.0;
    let nper = 24.0;
    let pv = 5000.0;

    // Period 1 with type=1 has zero interest; full payment goes to principal.
    close(amount("IPMT", [rate, 1.0, nper, pv, 0.0, 1.0]), 0.0);
    let pmt_t1 = amount_slice("PMT", &[rate, nper, pv, 0.0, 1.0]);
    close(amount("PPMT", [rate, 1.0, nper, pv, 0.0, 1.0]), pmt_t1);

    // Period 2 with type=1 must deduct period 1's payment from the balance.
    close(
        amount("IPMT", [rate, 2.0, nper, pv, 0.0, 1.0]),
        -19.923138525572575,
    );
    close(
        amount("PPMT", [rate, 2.0, nper, pv, 0.0, 1.0]),
        -198.52361533700965,
    );

    // Matches CUMIPMT / CUMPRINC single-period values for type=1.
    for per in 1..=24 {
        let p = per as f64;
        close(
            amount("IPMT", [rate, p, nper, pv, 0.0, 1.0]),
            amount("CUMIPMT", [rate, nper, pv, p, p, 1.0]),
        );
        close(
            amount("PPMT", [rate, p, nper, pv, 0.0, 1.0]),
            amount("CUMPRINC", [rate, nper, pv, p, p, 1.0]),
        );
    }
}

#[test]
fn ipmt_ppmt_identities_type0_and_type1() {
    let cases = [
        (0.05 / 12.0, 24usize, 5000.0, 0.0),
        (0.1, 4, 1000.0, -500.0),
        (0.05 / 12.0, 24, 5000.0, -1000.0),
        (-0.02, 12, 1000.0, 0.0),
        (-0.02, 12, 1000.0, -250.0),
        (0.0, 12, 1000.0, 0.0),
        (0.0, 12, 1000.0, -200.0),
    ];

    for (rate, nper, pv, fv) in cases {
        let nper_f = nper as f64;
        for pmt_type in [0.0, 1.0] {
            let pmt = amount_slice("PMT", &[rate, nper_f, pv, fv, pmt_type]);
            let mut sum_ppmt = 0.0;

            for per in 1..=nper {
                let p = per as f64;
                let ipmt = amount("IPMT", [rate, p, nper_f, pv, fv, pmt_type]);
                let ppmt = amount("PPMT", [rate, p, nper_f, pv, fv, pmt_type]);

                // IPMT + PPMT == PMT
                close(ipmt + ppmt, pmt);

                if pmt_type == 1.0 {
                    if per == 1 {
                        assert_eq!(ipmt, 0.0);
                    } else if rate != 0.0 {
                        // Exact Excel identity: IPMT(type=1) = IPMT(type=0) / (1 + rate)
                        let ipmt_t0 = amount("IPMT", [rate, p, nper_f, pv, fv, 0.0]);
                        close(ipmt, ipmt_t0 / (1.0 + rate));
                    } else {
                        assert_eq!(ipmt, 0.0);
                    }
                } else if rate == 0.0 {
                    assert_eq!(ipmt, 0.0);
                }

                sum_ppmt += ppmt;
            }

            // Sum of principal payments over 1..=nper:
            // For type=0 (or rate=0), ending balance at t=nper is -fv, so sum(PPMT) == -pv - fv.
            // For type=1 with rate != 0, payments stop at t=nper-1 and fv compounds one more
            // period to t=nper, so balance after the final payment is -fv / (1 + rate).
            let expected_principal_sum = if pmt_type == 1.0 && rate != 0.0 {
                -pv - fv / (1.0 + rate)
            } else {
                -pv - fv
            };
            close(sum_ppmt, expected_principal_sum);
        }
    }
}

#[test]
fn ipmt_ppmt_non_zero_fv_and_negative_rate_values() {
    // Verified against LibreOffice Calc
    close(amount("IPMT", [0.1, 1.0, 4.0, 1000.0, -500.0, 1.0]), 0.0);
    close(
        amount("IPMT", [0.1, 2.0, 4.0, 1000.0, -500.0, 1.0]),
        -81.1149634679047,
    );
    close(
        amount("IPMT", [0.1, 4.0, 4.0, 1000.0, -500.0, 1.0]),
        -58.4905290787644,
    );
    close(
        amount("PPMT", [0.1, 2.0, 4.0, 1000.0, -500.0, 1.0]),
        -107.735401853049,
    );
    close(
        amount("IPMT", [-0.02, 2.0, 12.0, 1000.0, 0.0, 1.0]),
        18.5122274899544,
    );
    assert_eq!(amount("IPMT", [0.0, 2.0, 12.0, 1000.0, -200.0, 1.0]), 0.0);
    close(
        amount("PPMT", [0.0, 2.0, 12.0, 1000.0, -200.0, 1.0]),
        -800.0 / 12.0,
    );
}

/// Evaluate `formula` against `A1:A8 = -100, (blank), 60, 70, TRUE, "x",
/// FALSE, "5"`, `B1:B3 = -100, 60, 70` and `C1:C3 = -100, #N/A, 70`.
fn eval_cash_flow_formula(formula: &str) -> LiteralValue {
    use formualizer_parse::parser::parse;

    let number = LiteralValue::Number;
    let wb = TestWorkbook::new()
        .with_function(Arc::new(IrrFn))
        .with_function(Arc::new(MirrFn))
        .with_function(Arc::new(XirrFn))
        .with_cell_a1("Sheet1", "D1", number(1.0))
        .with_cell_a1("Sheet1", "D2", number(366.0))
        .with_cell_a1("Sheet1", "D3", LiteralValue::Error(ExcelError::new_na()))
        .with_cell_a1("Sheet1", "A1", number(-100.0))
        .with_cell_a1("Sheet1", "A2", LiteralValue::Empty)
        .with_cell_a1("Sheet1", "A3", number(60.0))
        .with_cell_a1("Sheet1", "A4", number(70.0))
        .with_cell_a1("Sheet1", "A5", LiteralValue::Boolean(true))
        .with_cell_a1("Sheet1", "A6", LiteralValue::Text("x".into()))
        .with_cell_a1("Sheet1", "A7", LiteralValue::Boolean(false))
        .with_cell_a1("Sheet1", "A8", LiteralValue::Text("5".into()))
        .with_cell_a1("Sheet1", "B1", number(-100.0))
        .with_cell_a1("Sheet1", "B2", number(60.0))
        .with_cell_a1("Sheet1", "B3", number(70.0))
        .with_cell_a1("Sheet1", "C1", number(-100.0))
        .with_cell_a1(
            "Sheet1",
            "C2",
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)),
        )
        .with_cell_a1("Sheet1", "C3", number(70.0));
    let ast = parse(formula).unwrap();
    match wb.interpreter().evaluate_ast(&ast) {
        Ok(value) => value.into_literal(),
        Err(error) => LiteralValue::Error(error),
    }
}

fn cash_flow_number(formula: &str) -> f64 {
    match eval_cash_flow_formula(formula) {
        LiteralValue::Number(n) => n,
        other => panic!("{formula}: expected a number, got {other:?}"),
    }
}

/// Solution of `-100 + 60 / (1 + r) + 70 / (1 + r)^2 = 0`.
fn irr_of_minus_100_60_70() -> f64 {
    (60.0 + (60.0_f64 * 60.0 + 4.0 * 100.0 * 70.0).sqrt()) / 200.0 - 1.0
}

/// MIRR of `-100, 60, 70` at 10% finance and reinvest rates.
fn mirr_of_minus_100_60_70() -> f64 {
    ((60.0 * 1.1 + 70.0) / 100.0_f64).sqrt() - 1.0
}

#[test]
fn irr_ignores_blank_text_and_logical_cells() {
    let want = irr_of_minus_100_60_70();
    close(cash_flow_number("=IRR(B1:B3)"), want);
    for formula in [
        "=IRR(A1:A4)",
        "=IRR(A1:A8)",
        "=IRR(A1:A8,0.3)",
        "=IRR({-100,TRUE,60,70})",
        "=IRR({-100,FALSE,60,\"x\",70})",
    ] {
        let got = cash_flow_number(formula);
        assert!((got - want).abs() < 1e-9, "{formula}: {got} vs {want}");
    }
}

#[test]
fn mirr_ignores_blank_text_and_logical_cells() {
    let want = mirr_of_minus_100_60_70();
    close(cash_flow_number("=MIRR(B1:B3,0.1,0.1)"), want);
    for formula in [
        "=MIRR(A1:A4,0.1,0.1)",
        "=MIRR(A1:A8,0.1,0.1)",
        "=MIRR({-100,TRUE,60,70},0.1,0.1)",
        "=MIRR({-100,FALSE,60,\"x\",70},0.1,0.1)",
    ] {
        let got = cash_flow_number(formula);
        assert!((got - want).abs() < 1e-12, "{formula}: {got} vs {want}");
    }
}

#[test]
fn irr_mirr_count_zero_cash_flows() {
    // A zero is a cash flow, unlike a blank cell.
    let got = cash_flow_number("=IRR({-100,0,60,70})");
    assert!((got - 0.109_472_943_548_976_8).abs() < 1e-9, "{got}");
    assert!((got - irr_of_minus_100_60_70()).abs() > 1e-3);
    let want = ((60.0 * 1.1 + 70.0) / 100.0_f64).powf(1.0 / 3.0) - 1.0;
    close(cash_flow_number("=MIRR({-100,0,60,70},0.1,0.1)"), want);
}

#[test]
fn xirr_does_not_pair_flows_across_errors() {
    for formula in ["=XIRR(C1:C3,D1:D3)", "=XIRR({-100,#N/A,110},{1,366,#N/A})"] {
        assert!(
            matches!(eval_cash_flow_formula(formula),
            LiteralValue::Error(e) if e.kind == ExcelErrorKind::Value),
            "{formula}"
        );
    }
}

#[test]
fn irr_mirr_propagate_error_cells() {
    for formula in ["=IRR(C1:C3)", "=MIRR(C1:C3,0.1,0.1)"] {
        match eval_cash_flow_formula(formula) {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Na, "{formula}"),
            other => panic!("{formula}: expected #N/A, got {other:?}"),
        }
    }
}

/// Evaluate `formula` against the Excel probe grid: cash flows `A1:D1 = -1000, 300, 400, 500`, dates
/// `A2:D2`, rates `A3:C3 = 0.05, 0.1, 0.2` (a row, `D3` blank) and `A4:A6 = 0.05, 0.1, 0.2` (a column).
fn eval_xnpv_rate_grid_formula(formula: &str) -> LiteralValue {
    use formualizer_parse::parser::parse;

    let number = LiteralValue::Number;
    let mut workbook = TestWorkbook::new().with_function(Arc::new(XnpvFn));
    for (column, (value, date)) in ["A", "B", "C", "D"].into_iter().zip(
        [-1000.0, 300.0, 400.0, 500.0]
            .into_iter()
            .zip([46000.0, 46100.0, 46365.0, 46730.0]),
    ) {
        workbook = workbook
            .with_cell_a1("Sheet1", format!("{column}1"), number(value))
            .with_cell_a1("Sheet1", format!("{column}2"), number(date));
    }
    for (column, rate) in ["A", "B", "C"].into_iter().zip([0.05, 0.1, 0.2]) {
        workbook = workbook.with_cell_a1("Sheet1", format!("{column}3"), number(rate));
    }
    workbook = workbook.with_cell_a1("Sheet1", "D3", LiteralValue::Empty);
    for (row, rate) in [4, 5, 6].into_iter().zip([0.05, 0.1, 0.2]) {
        workbook = workbook.with_cell_a1("Sheet1", format!("A{row}"), number(rate));
    }
    let ast = parse(formula).unwrap();
    match workbook.interpreter().evaluate_ast(&ast) {
        Ok(value) => value.into_literal(),
        Err(error) => LiteralValue::Error(error),
    }
}

/// Excel results for the probe grid, from `XNPV(rate, A1:D1, A2:D2)`.
const XNPV_GRID_AT_5_PERCENT: f64 = 130.4836528547903;
const XNPV_GRID_AT_10_PERCENT: f64 = 69.12718470352797;
const XNPV_GRID_AT_20_PERCENT: f64 = -34.06166548512539;

fn assert_relative(actual: f64, expected: f64, context: &str) {
    assert!(
        (actual - expected).abs() <= 1e-12 * expected.abs().max(1.0),
        "{context}: actual={actual}, expected={expected}"
    );
}

fn assert_error_kind(value: &LiteralValue, kind: ExcelErrorKind, context: &str) {
    assert!(
        matches!(value, LiteralValue::Error(error) if error.kind == kind),
        "{context}: expected {kind:?}, got {value:?}"
    );
}

#[test]
fn xnpv_scalar_rates_match_excel() {
    for (formula, expected) in [
        ("=XNPV(0.05,A1:D1,A2:D2)", XNPV_GRID_AT_5_PERCENT),
        ("=XNPV(0.1,A1:D1,A2:D2)", XNPV_GRID_AT_10_PERCENT),
        ("=XNPV(0.2,A1:D1,A2:D2)", XNPV_GRID_AT_20_PERCENT),
        ("=XNPV(0.0001,A1:D1,A2:D2)", 199.85180034302886),
        ("=XNPV(1E-10,A1:D1,A2:D2)", 199.99999985178084),
        ("=XNPV(A3,A1:D1,A2:D2)", XNPV_GRID_AT_5_PERCENT),
        ("=XNPV(A3:A3,A1:D1,A2:D2)", XNPV_GRID_AT_5_PERCENT),
        ("=XNPV(\"0.1\",A1:D1,A2:D2)", XNPV_GRID_AT_10_PERCENT),
    ] {
        match eval_xnpv_rate_grid_formula(formula) {
            LiteralValue::Number(actual) => assert_relative(actual, expected, formula),
            other => panic!("{formula}: expected a number, got {other:?}"),
        }
    }
}

/// A function that returns 0.1 and counts its calls.
struct CountingRate(Arc<std::sync::atomic::AtomicUsize>);

impl Function for CountingRate {
    fn name(&self) -> &'static str {
        "COUNTING_RATE"
    }
    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(CalcValue::Scalar(LiteralValue::Number(0.1)))
    }
}

#[test]
fn xnpv_evaluates_a_rate_expression_once() {
    use formualizer_parse::parser::parse;
    use std::sync::atomic::{AtomicUsize, Ordering};

    for formula in [
        "=XNPV(COUNTING_RATE(),A1:D1,A2:D2)",
        "=XNPV(COUNTING_RATE()*1,A1:D1,A2:D2)",
        "=XNPV(1*COUNTING_RATE(),A1:D1,A2:D2)",
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut workbook = TestWorkbook::new()
            .with_function(Arc::new(XnpvFn))
            .with_function(Arc::new(CountingRate(calls.clone())));
        for (column, (value, date)) in ["A", "B", "C", "D"].into_iter().zip(
            [-1000.0, 300.0, 400.0, 500.0]
                .into_iter()
                .zip([46000.0, 46100.0, 46365.0, 46730.0]),
        ) {
            workbook = workbook
                .with_cell_a1("Sheet1", format!("{column}1"), LiteralValue::Number(value))
                .with_cell_a1("Sheet1", format!("{column}2"), LiteralValue::Number(date));
        }
        let value = workbook
            .interpreter()
            .evaluate_ast(&parse(formula).unwrap())
            .unwrap()
            .into_literal();
        match value {
            LiteralValue::Number(actual) => {
                assert_relative(actual, XNPV_GRID_AT_10_PERCENT, formula)
            }
            other => panic!("{formula}: expected a number, got {other:?}"),
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{formula}");
    }
}

#[test]
fn xnpv_computed_arrays_of_rates_give_the_results_of_the_constants() {
    for (formula, plain) in [
        (
            "=XNPV({0.05,0.1,0.2}*1,A1:D1,A2:D2)",
            "=XNPV({0.05,0.1,0.2},A1:D1,A2:D2)",
        ),
        (
            "=XNPV(A4:A6*1,A1:D1,A2:D2)",
            "=XNPV({0.05;0.1;0.2},A1:D1,A2:D2)",
        ),
    ] {
        let actual = eval_xnpv_rate_grid_formula(formula);
        assert_eq!(actual, eval_xnpv_rate_grid_formula(plain), "{formula}");
        assert!(
            matches!(actual, LiteralValue::Array(_)),
            "{formula}: {actual:?}"
        );
    }
}

#[test]
fn xnpv_at_rate_zero_is_num_like_excel() {
    for formula in [
        "=XNPV(0,A1:D1,A2:D2)",
        "=XNPV(0.0,A1:D1,A2:D2)",
        "=XNPV(D3,A1:D1,A2:D2)",
        "=XNPV(0,{-1000,300,400,500},{46000,46100,46365,46730})",
    ] {
        let value = eval_xnpv_rate_grid_formula(formula);
        assert_error_kind(&value, ExcelErrorKind::Num, formula);
    }
}

#[test]
fn xnpv_negative_rates_are_num() {
    for formula in [
        "=XNPV(-0.1,A1:D1,A2:D2)",
        "=XNPV(-0.5,A1:D1,A2:D2)",
        "=XNPV(-1,A1:D1,A2:D2)",
        "=XNPV(-2,A1:D1,A2:D2)",
    ] {
        let value = eval_xnpv_rate_grid_formula(formula);
        assert_error_kind(&value, ExcelErrorKind::Num, formula);
    }
}

fn expect_array(formula: &str) -> Vec<Vec<LiteralValue>> {
    match eval_xnpv_rate_grid_formula(formula) {
        LiteralValue::Array(rows) => rows,
        other => panic!("{formula}: expected an array, got {other:?}"),
    }
}

fn expect_number_at(
    rows: &[Vec<LiteralValue>],
    row: usize,
    column: usize,
    expected: f64,
    context: &str,
) {
    match &rows[row][column] {
        LiteralValue::Number(actual) => assert_relative(*actual, expected, context),
        other => panic!("{context}: element ({row},{column}) expected a number, got {other:?}"),
    }
}

#[test]
fn xnpv_array_of_rates_gives_one_value_per_element_in_the_same_shape() {
    let row = expect_array("=XNPV({0.05,0.1,0.2},A1:D1,A2:D2)");
    assert_eq!((row.len(), row[0].len()), (1, 3));
    expect_number_at(&row, 0, 0, XNPV_GRID_AT_5_PERCENT, "row 0");
    expect_number_at(&row, 0, 1, XNPV_GRID_AT_10_PERCENT, "row 1");
    expect_number_at(&row, 0, 2, XNPV_GRID_AT_20_PERCENT, "row 2");

    let column = expect_array("=XNPV({0.05;0.1;0.2},A1:D1,A2:D2)");
    assert_eq!((column.len(), column[0].len()), (3, 1));
    expect_number_at(&column, 0, 0, XNPV_GRID_AT_5_PERCENT, "column 0");
    expect_number_at(&column, 1, 0, XNPV_GRID_AT_10_PERCENT, "column 1");
    expect_number_at(&column, 2, 0, XNPV_GRID_AT_20_PERCENT, "column 2");

    let block = expect_array("=XNPV({0.05,0.1;0.2,0.3},A1:D1,A2:D2)");
    assert_eq!((block.len(), block[0].len()), (2, 2));
    expect_number_at(&block, 1, 0, XNPV_GRID_AT_20_PERCENT, "block (1,0)");
    expect_number_at(&block, 1, 1, -117.25710748808757, "block (1,1)");
}

#[test]
fn xnpv_array_expression_of_rates_matches_the_array_constant() {
    for formula in ["=XNPV(A3:C3+0,A1:D1,A2:D2)", "=XNPV(A3:C3*1,A1:D1,A2:D2)"] {
        let row = expect_array(formula);
        assert_eq!((row.len(), row[0].len()), (1, 3), "{formula}");
        expect_number_at(&row, 0, 2, XNPV_GRID_AT_20_PERCENT, formula);
    }
    let column = expect_array("=XNPV(A4:A6+0,A1:D1,A2:D2)");
    assert_eq!((column.len(), column[0].len()), (3, 1));
    expect_number_at(&column, 1, 0, XNPV_GRID_AT_10_PERCENT, "column expression");
}

#[test]
fn xnpv_multi_cell_range_as_the_rate_is_value_like_excel() {
    for formula in ["=XNPV(A3:C3,A1:D1,A2:D2)", "=XNPV(A4:A6,A1:D1,A2:D2)"] {
        let value = eval_xnpv_rate_grid_formula(formula);
        assert_error_kind(&value, ExcelErrorKind::Value, formula);
    }
}

#[test]
fn xnpv_array_of_rates_validates_each_element_like_a_scalar() {
    let negative = expect_array("=XNPV({0.05,-0.1,0.2},A1:D1,A2:D2)");
    expect_number_at(&negative, 0, 0, XNPV_GRID_AT_5_PERCENT, "negative first");
    assert_error_kind(&negative[0][1], ExcelErrorKind::Num, "negative element");
    expect_number_at(&negative, 0, 2, XNPV_GRID_AT_20_PERCENT, "negative last");

    let text = expect_array("=XNPV({0.05,\"x\",0.2},A1:D1,A2:D2)");
    assert_error_kind(&text[0][1], ExcelErrorKind::Value, "text element");
    expect_number_at(&text, 0, 2, XNPV_GRID_AT_20_PERCENT, "text last");

    let logical = expect_array("=XNPV({0.05,TRUE,0.2},A1:D1,A2:D2)");
    assert_error_kind(&logical[0][1], ExcelErrorKind::Value, "logical element");

    let numeric_text = expect_array("=XNPV({0.05,\"0.1\",0.2},A1:D1,A2:D2)");
    expect_number_at(
        &numeric_text,
        0,
        1,
        XNPV_GRID_AT_10_PERCENT,
        "numeric text element",
    );

    let error = expect_array("=XNPV({0.05,#N/A,0.2},A1:D1,A2:D2)");
    assert_error_kind(&error[0][1], ExcelErrorKind::Na, "error element");
    expect_number_at(&error, 0, 2, XNPV_GRID_AT_20_PERCENT, "error last");

    let zero = expect_array("=XNPV({0.05,0,0.2},A1:D1,A2:D2)");
    expect_number_at(&zero, 0, 0, XNPV_GRID_AT_5_PERCENT, "zero first");
    assert_error_kind(&zero[0][1], ExcelErrorKind::Num, "zero element");
    expect_number_at(&zero, 0, 2, XNPV_GRID_AT_20_PERCENT, "zero last");
}

#[test]
fn xnpv_array_of_rates_with_unequal_cash_flows_and_dates_is_num() {
    let value = eval_xnpv_rate_grid_formula("=XNPV({0.05,0.1,0.2},A1:D1,A2:C2)");
    assert_error_kind(&value, ExcelErrorKind::Num, "unequal lengths");
}

/// NPV of dated flows at `rate`, discounting with `powf`; independent of `xirr_npv`.
fn reference_npv(rate: f64, values: &[f64], dates: &[f64]) -> f64 {
    values
        .iter()
        .zip(dates)
        .map(|(value, date)| value / (1.0 + rate).powf((date - dates[0]) / 365.0))
        .sum()
}

/// The root of a single-sign-change series by bisection on `1 + rate` in log space.
/// The NPV left of the root has the sign of the last non-zero flow.
fn reference_xirr(values: &[f64], dates: &[f64]) -> f64 {
    let last_sign = values
        .iter()
        .rev()
        .find(|value| **value != 0.0)
        .unwrap()
        .signum();
    let (mut low, mut high) = (-1.0 + 1e-13, 1e9);
    for _ in 0..400 {
        let middle = ((1.0_f64 + low) * (1.0 + high)).sqrt() - 1.0;
        if reference_npv(middle, values, dates).signum() == last_sign {
            low = middle;
        } else {
            high = middle;
        }
    }
    (low + high) / 2.0
}

/// Deterministic pseudo-random numbers in `[0, 1)`, so that the tests need no dependency.
fn next_unit_interval(state: &mut u64) -> f64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (*state >> 11) as f64 / (1_u64 << 53) as f64
}

/// Monthly flows whose first `leading` entries carry the first sign. The later entries are scaled so that
/// the root of the series is `target_rate`.
fn series_with_root(
    target_rate: f64,
    leading: usize,
    leading_amount: f64,
    count: usize,
    seed: u64,
) -> (Vec<f64>, Vec<f64>) {
    let mut state = seed;
    let dates: Vec<f64> = (0..count)
        .map(|index| (index as f64 * 30.4375).round())
        .collect();
    let present_value =
        |amount: f64, index: usize| amount / (1.0 + target_rate).powf(dates[index] / 365.0);
    let leading_flows = vec![leading_amount; leading];
    let trailing_unscaled: Vec<f64> = (leading..count)
        .map(|_| 0.04 + 0.12 * next_unit_interval(&mut state))
        .collect();
    let leading_value: f64 = leading_flows
        .iter()
        .enumerate()
        .map(|(i, amount)| present_value(*amount, i))
        .sum();
    let trailing_value: f64 = trailing_unscaled
        .iter()
        .enumerate()
        .map(|(i, amount)| present_value(*amount, leading + i))
        .sum();
    let factor = -leading_value / trailing_value;
    let mut values = leading_flows;
    values.extend(trailing_unscaled.iter().map(|amount| amount * factor));
    (values, dates)
}

#[test]
fn xirr_single_sign_change_matches_a_reference_root_to_1e_10() {
    let mut cases: Vec<(String, Vec<f64>, Vec<f64>)> = Vec::new();
    // A single outlay and a single receipt: roots at -90 %, -50 % and +2000 %.
    for (receipt, label) in [(100.0, "-90%"), (500.0, "-50%"), (21_000.0, "+2000%")] {
        cases.push((
            format!("one outlay, root {label}"),
            vec![-1000.0, receipt],
            vec![0.0, 365.0],
        ));
    }
    for (target, seed) in [
        (-0.9, 1),
        (-0.5, 2),
        (-0.2, 3),
        (-0.05, 4),
        (0.05, 5),
        (0.3, 6),
        (1.0, 7),
        (5.0, 8),
        (20.0, 9),
    ] {
        let (values, dates) = series_with_root(target, 1, -1.0, 36, seed);
        cases.push((
            format!("outlay then 35 inflows, root {target}"),
            values,
            dates,
        ));
        let (values, dates) = series_with_root(target, 4, -0.25, 36, seed + 100);
        cases.push((
            format!("four outlays then inflows, root {target}"),
            values,
            dates,
        ));
        // Loan shape: an inflow first, then repayments.
        let (values, dates) = series_with_root(target, 1, 1.0, 36, seed + 200);
        cases.push((
            format!("loan: inflow then repayments, root {target}"),
            values,
            dates,
        ));
    }
    for (name, values, dates) in cases {
        let expected = reference_xirr(&values, &dates);
        let actual = xirr_solve(&values, &dates, 0.1, true, None)
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        assert!(
            (actual - expected).abs() <= 1e-10 * expected.abs().max(1.0),
            "{name}: actual={actual}, reference={expected}"
        );
    }
}

#[test]
fn xirr_single_sign_change_does_not_depend_on_the_guess() {
    let (values, dates) = series_with_root(0.3, 1, -1.0, 36, 42);
    let expected = reference_xirr(&values, &dates);
    for guess in [-0.9, -0.5, 0.0, 0.1, 1.0, 10.0, 100.0] {
        let actual = xirr_solve(&values, &dates, guess, true, None).unwrap();
        assert!(
            (actual - expected).abs() <= 1e-10,
            "guess {guess}: actual={actual}, reference={expected}"
        );
    }
}

#[test]
fn xirr_single_sign_change_holds_for_roots_that_flip_the_start_sign() {
    // Value at a rate of 0 is positive for the outlay-first shape only when the root is above 0.
    let (values, dates) = series_with_root(-0.5, 1, -1.0, 12, 77);
    let expected = reference_xirr(&values, &dates);
    assert!((xirr_solve(&values, &dates, 0.1, true, None).unwrap() - expected).abs() <= 1e-10);
}

/// `XIRR` over the flows in `A` and the dates in `B`, evaluated by an engine that allows `max_work_units`
/// units of work.
fn xirr_evaluates_within_work_budget(values: &[f64], dates: &[f64], max_work_units: u64) -> bool {
    use crate::engine::{EvalConfig, EvaluationBudgets, WorkResourceBudget};
    use formualizer_parse::parser::parse;

    let config = EvalConfig::default().with_evaluation_budgets(EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(max_work_units),
        },
        ..EvaluationBudgets::default()
    });
    let mut engine = engine_with_columns_and_config(values, dates, config);
    let last_row = values.len();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            4,
            parse(format!("=XIRR(A1:A{last_row},B1:B{last_row})")).unwrap(),
        )
        .unwrap();
    engine.evaluate_all().is_ok()
}

#[test]
fn xirr_single_sign_change_needs_few_npv_passes() {
    // Each NPV pass charges one work unit per flow, as do the collection of the values and the dates, the sign
    // scan and the date check: about five passes besides the NPV evaluations. The bracket-and-bisect solver
    // needed about 39 NPV passes (at least 44 in all); Newton's method needs 5 to 8 on these series.
    // Excel's bisection, replayed from the root, adds the polish and a few evaluations at the stopping midpoints.
    let budget_passes: u64 = if cfg!(precise_xirr) { 15 } else { 24 };
    let flows = 36;
    let (values, dates) = series_with_root(0.25, 1, -1.0, flows, 5);
    assert!(xirr_evaluates_within_work_budget(
        &values,
        &dates,
        budget_passes * flows as u64
    ));
    assert!(!xirr_evaluates_within_work_budget(
        &values,
        &dates,
        2 * flows as u64
    ));

    // The series of the benchmark: an outlay of about 1000, then monthly receipts of 40 to 160. A step that
    // reaches the root to the last digit must end the search, not send it to a doubling of the rate.
    for seed in [5_u32, 11, 24, 25, 51, 56] {
        let values: Vec<f64> = (0..flows as u32)
            .map(|period| {
                if period == 0 {
                    -1000.0 - f64::from(seed % 97)
                } else {
                    40.0 + f64::from((seed * 31 + period * 17) % 120)
                }
            })
            .collect();
        let dates: Vec<f64> = (0..flows)
            .map(|period| 46_000.0 + (period as f64 * 30.4375).round())
            .collect();
        assert!(
            xirr_evaluates_within_work_budget(&values, &dates, budget_passes * flows as u64),
            "seed {seed}"
        );
    }
}

#[test]
fn xnpv_array_of_rates_spills_into_the_cells_next_to_the_formula() {
    use crate::engine::{Engine, EvalConfig};
    use formualizer_parse::parser::parse;

    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    for (column, (value, date)) in (1..=4).zip(
        [-1000.0, 300.0, 400.0, 500.0]
            .into_iter()
            .zip([46000.0, 46100.0, 46365.0, 46730.0]),
    ) {
        engine
            .set_cell_value("Sheet1", 1, column, LiteralValue::Number(value))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, column, LiteralValue::Number(date))
            .unwrap();
    }
    engine
        .set_cell_formula(
            "Sheet1",
            4,
            1,
            parse("=XNPV({0.05,0.1,0.2},A1:D1,A2:D2)").unwrap(),
        )
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            6,
            1,
            parse("=SUM(XNPV({0.05,0.1,0.2},A1:D1,A2:D2))").unwrap(),
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    for (column, expected) in (1..=3).zip([
        XNPV_GRID_AT_5_PERCENT,
        XNPV_GRID_AT_10_PERCENT,
        XNPV_GRID_AT_20_PERCENT,
    ]) {
        match engine.get_cell_value("Sheet1", 4, column) {
            Some(LiteralValue::Number(actual)) => {
                assert_relative(actual, expected, &format!("spilled column {column}"))
            }
            other => panic!("spilled column {column}: expected a number, got {other:?}"),
        }
    }
    match engine.get_cell_value("Sheet1", 6, 1) {
        Some(LiteralValue::Number(actual)) => assert_relative(
            actual,
            XNPV_GRID_AT_5_PERCENT + XNPV_GRID_AT_10_PERCENT + XNPV_GRID_AT_20_PERCENT,
            "SUM of the array",
        ),
        other => panic!("SUM of the array: expected a number, got {other:?}"),
    }
}

/// An engine holding `-1000, 300, 400, 500, 250, 125` in `A1:B3` (row by row) and the dates
/// `46000, 46100, 46365, 46730, 46800, 46900` in `D1:E3`, with `A5:A9` and `D5:D9` for ranges that hold other cells.
fn engine_with_block_of_cash_flows() -> crate::engine::Engine<TestWorkbook> {
    use crate::engine::{Engine, EvalConfig};

    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    let values = [-1000.0, 300.0, 400.0, 500.0, 250.0, 125.0];
    let dates = [46000.0, 46100.0, 46365.0, 46730.0, 46800.0, 46900.0];
    for (index, (value, date)) in values.iter().zip(dates).enumerate() {
        let (row, column) = (index as u32 / 2 + 1, index as u32 % 2);
        engine
            .set_cell_value("Sheet1", row, 1 + column, LiteralValue::Number(*value))
            .unwrap();
        engine
            .set_cell_value("Sheet1", row, 4 + column, LiteralValue::Number(date))
            .unwrap();
    }
    engine
}

fn evaluate_number(engine: &mut crate::engine::Engine<TestWorkbook>, formula: &str) -> f64 {
    use formualizer_parse::parser::parse;

    engine
        .set_cell_formula("Sheet1", 1, 10, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    match engine.get_cell_value("Sheet1", 1, 10) {
        Some(LiteralValue::Number(number)) => number,
        other => panic!("{formula}: expected a number, got {other:?}"),
    }
}

#[test]
fn cash_flow_ranges_of_numbers_are_read_row_by_row() {
    let mut engine = engine_with_block_of_cash_flows();
    let array_values = "{-1000,300,400,500,250,125}";
    let array_dates = "{46000,46100,46365,46730,46800,46900}";
    for (range_formula, array_formula) in [
        (
            "=XNPV(0.1,A1:B3,D1:E3)",
            format!("=XNPV(0.1,{array_values},{array_dates})"),
        ),
        (
            "=XIRR(A1:B3,D1:E3)",
            format!("=XIRR({array_values},{array_dates})"),
        ),
        ("=IRR(A1:B3)", format!("=IRR({array_values})")),
        (
            "=XNPV(0.1,A1:A3,D1:D3)",
            "=XNPV(0.1,{-1000,400,250},{46000,46365,46800})".to_string(),
        ),
        (
            "=XNPV(0.1,A1:B1,D1:E1)",
            "=XNPV(0.1,{-1000,300},{46000,46100})".to_string(),
        ),
    ] {
        let from_range = evaluate_number(&mut engine, range_formula);
        let from_array = evaluate_number(&mut engine, &array_formula);
        assert_eq!(from_range, from_array, "{range_formula}");
    }
}

/// The result of `formula` over the cash-flow rows of `tests/formulas/excel/xnpv-xirr.json` (rows 1, 2 and 20
/// to 36), whose text, blank and error cells the Excel probe used.
fn eval_xnpv_over_the_probe_rows(formula: &str) -> LiteralValue {
    use formualizer_parse::parser::parse;

    let text = |value: &str| LiteralValue::Text(value.to_string());
    let number = LiteralValue::Number;
    let not_available = || LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na));
    let divide_by_zero = || LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div));
    let blank = LiteralValue::Empty;
    let rows: Vec<(u32, Vec<LiteralValue>)> = vec![
        (
            1,
            vec![number(-1000.0), number(300.0), number(400.0), number(500.0)],
        ),
        (
            2,
            vec![
                number(46000.0),
                number(46100.0),
                number(46365.0),
                number(46730.0),
            ],
        ),
        (
            20,
            vec![number(-1000.0), number(300.0), text("x"), number(500.0)],
        ),
        (
            21,
            vec![number(46000.0), number(46100.0), text("x"), number(46730.0)],
        ),
        (
            22,
            vec![
                number(-1000.0),
                number(300.0),
                not_available(),
                number(500.0),
            ],
        ),
        (
            23,
            vec![
                number(46000.0),
                number(46100.0),
                not_available(),
                number(46730.0),
            ],
        ),
        (
            24,
            vec![number(-1000.0), number(300.0), blank.clone(), number(500.0)],
        ),
        (
            25,
            vec![
                number(46000.0),
                number(46100.0),
                blank.clone(),
                number(46730.0),
            ],
        ),
        (
            26,
            vec![number(-1000.0), text("x"), number(400.0), number(500.0)],
        ),
        (
            27,
            vec![number(46000.0), text("x"), number(46365.0), number(46730.0)],
        ),
        (
            28,
            vec![
                number(46000.0),
                not_available(),
                number(46365.0),
                number(46730.0),
            ],
        ),
        (
            29,
            vec![number(46000.0), blank, number(46365.0), number(46730.0)],
        ),
        (
            30,
            vec![
                number(46000.0),
                divide_by_zero(),
                number(46365.0),
                number(46730.0),
            ],
        ),
        (
            31,
            vec![
                number(-1000.0),
                divide_by_zero(),
                number(400.0),
                number(500.0),
            ],
        ),
        (
            32,
            vec![number(-1000.0), number(300.0), text("400"), number(500.0)],
        ),
        (
            33,
            vec![
                number(46000.0),
                number(46100.0),
                text("46365"),
                number(46730.0),
            ],
        ),
        (
            34,
            vec![
                number(-1000.0),
                number(300.0),
                LiteralValue::Boolean(true),
                number(500.0),
            ],
        ),
        (
            35,
            vec![
                number(46000.0),
                number(46100.0),
                LiteralValue::Boolean(true),
                number(46730.0),
            ],
        ),
        (
            36,
            vec![
                number(-1000.0),
                number(300.0),
                divide_by_zero(),
                number(500.0),
            ],
        ),
    ];
    let mut workbook = TestWorkbook::new().with_function(Arc::new(XnpvFn));
    for (row, cells) in rows {
        for (column, cell) in ["A", "B", "C", "D"].into_iter().zip(cells) {
            if cell != LiteralValue::Empty {
                workbook = workbook.with_cell_a1("Sheet1", format!("{column}{row}"), cell);
            }
        }
    }
    match workbook
        .interpreter()
        .evaluate_ast(&parse(formula).unwrap())
    {
        Ok(value) => value.into_literal(),
        Err(error) => LiteralValue::Error(error),
    }
}

#[test]
fn xnpv_text_blank_and_logical_entries_are_num_and_errors_pass_through_like_excel() {
    // Each answer is Excel 16.0.20527's, from `tests/formulas/excel/xnpv-xirr.json`. Excel reads the values
    // and the dates position by position: the first position with an entry that is not a number ends the
    // function, an error entry is returned as it is, and any other entry (text, also a number typed as
    // text, a blank, a logical value) is `#NUM!`. At one position an error wins over a non-number.
    use ExcelErrorKind::{Div, Na, Num};
    for (formula, expected) in [
        ("=XNPV(0.1,A20:D20,A2:D2)", Num),
        ("=XNPV(0.1,A1:D1,A21:D21)", Num),
        ("=XNPV(0.1,A22:D22,A2:D2)", Na),
        ("=XNPV(0.1,A1:D1,A23:D23)", Na),
        ("=XNPV(0.1,A24:D24,A2:D2)", Num),
        ("=XNPV(0.1,A1:D1,A25:D25)", Num),
        ("=XNPV(0.1,A26:D26,A21:D21)", Num),
        ("=XNPV(0.1,A26:D26,A27:D27)", Num),
        ("=XNPV(0.1,A22:D22,A28:D28)", Na),
        ("=XNPV(0.1,A24:D24,A25:D25)", Num),
        ("=XNPV(0.1,A24:D24,A29:D29)", Num),
        ("=XNPV(0.1,A22:D22,A21:D21)", Na),
        ("=XNPV(0.1,A20:D20,A23:D23)", Na),
        ("=XNPV(0.1,A22:D22,A30:D30)", Div),
        ("=XNPV(0.1,A31:D31,A23:D23)", Div),
        ("=XNPV(0.1,A32:D32,A2:D2)", Num),
        ("=XNPV(0.1,A1:D1,A33:D33)", Num),
        ("=XNPV(0.1,A34:D34,A2:D2)", Num),
        ("=XNPV(0.1,A1:D1,A35:D35)", Num),
        ("=XNPV(0.1,{-1000,300,\"x\",500},A2:D2)", Num),
        ("=XNPV(0.1,A1:D1,{46000,46100,\"x\",46730})", Num),
        ("=XNPV(0.1,{-1000,300,#N/A,500},A2:D2)", Na),
        ("=XNPV(0.1,A1:D1,{46000,46100,#N/A,46730})", Na),
        ("=XNPV(0.1,{-1000,300,TRUE,500},A2:D2)", Num),
        ("=XNPV(0.1,{-1000,300,\"400\",500},A2:D2)", Num),
        (
            "=XNPV(0.1,{-1000,300,400,500},{46000,46100,46365,\"46730\"})",
            Num,
        ),
        // The earlier position decides, in either argument.
        ("=XNPV(0.1,A36:D36,A28:D28)", Na),
        ("=XNPV(0.1,A26:D26,A23:D23)", Num),
        ("=XNPV(0.1,A20:D20,A28:D28)", Na),
    ] {
        let actual = eval_xnpv_over_the_probe_rows(formula);
        assert_error_kind(&actual, expected, formula);
    }
}

/// The value of `formula` in `J1` of `engine`.
fn evaluate_literal(
    engine: &mut crate::engine::Engine<TestWorkbook>,
    formula: &str,
) -> LiteralValue {
    use formualizer_parse::parser::parse;

    engine
        .set_cell_formula("Sheet1", 1, 10, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine.get_cell_value("Sheet1", 1, 10).unwrap()
}

#[test]
fn xnpv_over_a_range_with_a_blank_is_num_like_excel() {
    // Excel 16.0.20527 gives `#NUM!` for a blank in the values or in the dates; the numeric lanes cannot
    // hold a blank either, so the range is read cell by cell.
    let mut engine = engine_with_block_of_cash_flows();
    for (row, value, date) in [
        (5, -1000.0, 46000.0),
        (7, 400.0, 46365.0),
        (8, 250.0, 46800.0),
    ] {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(value))
            .unwrap();
        engine
            .set_cell_value("Sheet1", row, 4, LiteralValue::Number(date))
            .unwrap();
    }
    // A blank at the same position in the values (A6) and the dates (D6): the old reader skipped both.
    let blank_pair = evaluate_literal(&mut engine, "=XNPV(0.1,A5:A8,D5:D8)");
    assert_error_kind(&blank_pair, ExcelErrorKind::Num, "blank value and date");
    // A blank in the values only.
    engine
        .set_cell_value("Sheet1", 6, 4, LiteralValue::Number(46100.0))
        .unwrap();
    let blank_value = evaluate_literal(&mut engine, "=XNPV(0.1,A5:A8,D5:D8)");
    assert_error_kind(&blank_value, ExcelErrorKind::Num, "blank value");
    // A blank in the dates only.
    engine
        .set_cell_value("Sheet1", 6, 1, LiteralValue::Number(0.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 6, 4, LiteralValue::Empty)
        .unwrap();
    let blank_date = evaluate_literal(&mut engine, "=XNPV(0.1,A5:A8,D5:D8)");
    assert_error_kind(&blank_date, ExcelErrorKind::Num, "blank date");
}

#[test]
fn xnpv_over_a_range_with_text_is_num_like_excel() {
    let mut engine = engine_with_block_of_cash_flows();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Text("x".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 4, LiteralValue::Text("y".into()))
        .unwrap();
    let value = evaluate_literal(&mut engine, "=XNPV(0.1,A1:A3,D1:D3)");
    assert_error_kind(&value, ExcelErrorKind::Num, "text at the same position");
}

#[test]
fn xnpv_over_a_long_range_charges_work_units() {
    use crate::engine::{Engine, EvalConfig, EvaluationBudgets, WorkResourceBudget};
    use formualizer_common::{ExcelErrorExtra, ResourceExhaustionReason};
    use formualizer_parse::parser::parse;

    let mut engine = Engine::new(
        TestWorkbook::default(),
        EvalConfig::default().with_evaluation_budgets(EvaluationBudgets {
            work: WorkResourceBudget {
                max_work_units: Some(64),
            },
            ..EvaluationBudgets::default()
        }),
    );
    for row in 1..=512_u32 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
            .unwrap();
        engine
            .set_cell_value(
                "Sheet1",
                row,
                2,
                LiteralValue::Number(46_000.0 + f64::from(row)),
            )
            .unwrap();
    }
    engine
        .set_cell_formula("Sheet1", 1, 4, parse("=XNPV(0.1,A1:A512,B1:B512)").unwrap())
        .unwrap();
    let error = engine.evaluate_all().unwrap_err();
    assert!(matches!(
        error.extra(),
        ExcelErrorExtra::Resource { detail } if detail.reason == ResourceExhaustionReason::WorkUnits
    ));
}

/// `count` monthly flows (an outlay, then receipts) and their dates.
fn tall_column_of_cash_flows(count: u32) -> (Vec<f64>, Vec<f64>) {
    (1..=count)
        .map(|row| {
            let value = if row == 1 {
                -5000.0
            } else {
                20.0 + f64::from((row * 37) % 90)
            };
            (value, 46_000.0 + (f64::from(row - 1) * 30.4375).round())
        })
        .unzip()
}

fn array_constant(numbers: &[f64]) -> String {
    let entries: Vec<String> = numbers.iter().map(f64::to_string).collect();
    format!("{{{}}}", entries.join(","))
}

/// An engine holding the flows in column `A` and their dates in column `B`.
fn engine_with_columns(values: &[f64], dates: &[f64]) -> crate::engine::Engine<TestWorkbook> {
    engine_with_columns_and_config(values, dates, crate::engine::EvalConfig::default())
}

fn engine_with_columns_and_config(
    values: &[f64],
    dates: &[f64],
    config: crate::engine::EvalConfig,
) -> crate::engine::Engine<TestWorkbook> {
    let mut engine = crate::engine::Engine::new(TestWorkbook::default(), config);
    for (index, (value, date)) in values.iter().zip(dates).enumerate() {
        let row = index as u32 + 1;
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(*value))
            .unwrap();
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(*date))
            .unwrap();
    }
    engine
}

#[test]
fn tall_columns_of_numbers_read_the_same_as_cells_one_by_one() {
    for count in [127_u32, 128, 300, 1000] {
        let (values, dates) = tall_column_of_cash_flows(count);
        let mut engine = engine_with_columns(&values, &dates);
        let (values, dates) = (array_constant(&values), array_constant(&dates));
        for (range_formula, array_formula) in [
            (
                format!("=XNPV(0.1,A1:A{count},B1:B{count})"),
                format!("=XNPV(0.1,{values},{dates})"),
            ),
            (
                format!("=XIRR(A1:A{count},B1:B{count})"),
                format!("=XIRR({values},{dates})"),
            ),
            (format!("=IRR(A1:A{count})"), format!("=IRR({values})")),
        ] {
            let from_range = evaluate_number(&mut engine, &range_formula);
            let from_array = evaluate_number(&mut engine, &array_formula);
            assert_eq!(from_range, from_array, "{range_formula}, {count} rows");
        }
    }
}

#[test]
fn a_tall_column_with_a_blank_or_text_is_read_cell_by_cell() {
    let (values, dates) = tall_column_of_cash_flows(300);
    let mut engine = engine_with_columns(&values, &dates);
    let formula = "=XNPV(0.1,A1:A300,B1:B300)";
    let from_array = evaluate_number(
        &mut engine,
        &format!(
            "=XNPV(0.1,{},{})",
            array_constant(&values),
            array_constant(&dates)
        ),
    );
    assert_eq!(evaluate_number(&mut engine, formula), from_array);

    // A blank cell is `#NUM!` in Excel's XNPV, as is text (here at the same position in the dates too).
    engine
        .set_cell_value("Sheet1", 150, 1, LiteralValue::Empty)
        .unwrap();
    assert_error_kind(
        &evaluate_literal(&mut engine, formula),
        ExcelErrorKind::Num,
        "blank in a tall column",
    );
    engine
        .set_cell_value("Sheet1", 150, 1, LiteralValue::Text("x".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 150, 2, LiteralValue::Text("y".into()))
        .unwrap();
    assert_error_kind(
        &evaluate_literal(&mut engine, formula),
        ExcelErrorKind::Num,
        "text in a tall column",
    );

    // An error in a tall column is returned as it is, from the earlier position.
    engine
        .set_cell_value("Sheet1", 150, 1, LiteralValue::Number(values[149]))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 150, 2, LiteralValue::Number(dates[149]))
        .unwrap();
    engine
        .set_cell_value(
            "Sheet1",
            200,
            2,
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)),
        )
        .unwrap();
    engine
        .set_cell_value("Sheet1", 100, 1, LiteralValue::Text("x".into()))
        .unwrap();
    assert_error_kind(
        &evaluate_literal(&mut engine, formula),
        ExcelErrorKind::Num,
        "text before an error",
    );
    engine
        .set_cell_value("Sheet1", 100, 1, LiteralValue::Number(values[99]))
        .unwrap();
    assert_error_kind(
        &evaluate_literal(&mut engine, formula),
        ExcelErrorKind::Na,
        "error in the dates",
    );
}

#[test]
fn xnpv_over_a_tall_column_charges_work_units_for_the_lanes() {
    use crate::engine::{EvalConfig, EvaluationBudgets, WorkResourceBudget};
    use formualizer_common::{ExcelErrorExtra, ResourceExhaustionReason};
    use formualizer_parse::parser::parse;

    let (values, dates) = tall_column_of_cash_flows(512);
    let config = EvalConfig::default().with_evaluation_budgets(EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(300),
        },
        ..EvaluationBudgets::default()
    });
    let mut engine = engine_with_columns_and_config(&values, &dates, config);
    engine
        .set_cell_formula("Sheet1", 1, 4, parse("=XNPV(0.1,A1:A512,B1:B512)").unwrap())
        .unwrap();
    let error = engine.evaluate_all().unwrap_err();
    assert!(matches!(
        error.extra(),
        ExcelErrorExtra::Resource { detail } if detail.reason == ResourceExhaustionReason::WorkUnits
    ));
}

#[test]
fn xirr_single_sign_change_agrees_with_the_reference_on_random_series() {
    let mut state = 20_261_216_u64;
    let mut checked = 0;
    for series_number in 0..3000 {
        let count = 2 + (next_unit_interval(&mut state) * 60.0) as usize;
        let leading = 1 + (next_unit_interval(&mut state) * (count as f64 - 1.0).min(4.0)) as usize;
        let leading = leading.min(count - 1);
        let loan = next_unit_interval(&mut state) < 0.3;
        let magnitude = 10.0_f64.powf(-3.0 + 12.0 * next_unit_interval(&mut state));
        let mut day = 0.0;
        let mut dates = Vec::new();
        let mut values = Vec::new();
        for index in 0..count {
            // The sign changes after `leading` flows, so the date must move forward there.
            let gap = if index == 0 {
                0.0
            } else if index == leading {
                1.0 + (next_unit_interval(&mut state) * 400.0).floor()
            } else {
                (next_unit_interval(&mut state) * 400.0).floor()
            };
            day += gap;
            dates.push(46_000.0 + day);
            let size = magnitude * (0.01 + 3.0 * next_unit_interval(&mut state));
            let first_sign = if loan { 1.0 } else { -1.0 };
            let zero = next_unit_interval(&mut state) < 0.05 && index != 0 && index != leading;
            let sign = if index < leading {
                first_sign
            } else {
                -first_sign
            };
            values.push(if zero { 0.0 } else { sign * size });
        }
        let last_sign = values
            .iter()
            .rev()
            .find(|value| **value != 0.0)
            .unwrap()
            .signum();
        let (low, high) = (-1.0 + 1e-13, 1e9);
        let brackets = reference_npv(low, &values, &dates).signum() == last_sign
            && reference_npv(high, &values, &dates).signum() == -last_sign;
        if !brackets {
            continue;
        }
        let expected = reference_xirr(&values, &dates);
        // Within 1e-3 of the pole at -100 % the terms of the NPV are so large that their rounding error is
        // above the residual limit of 1e-8 times the cash flows, which no rate can meet (as before).
        if expected < -0.999 {
            continue;
        }
        let guess = [0.1, 0.0, -0.5, 1.0, 5.0][series_number % 5];
        let actual = xirr_solve(&values, &dates, guess, true, None).unwrap_or_else(|error| {
            panic!("series {series_number}: {error:?}; reference {expected}; {values:?} {dates:?}")
        });
        assert!(
            (actual - expected).abs() <= 1e-9 * expected.abs().max(1.0),
            "series {series_number}: actual={actual}, reference={expected}; {values:?} {dates:?}"
        );
        checked += 1;
    }
    assert!(
        checked > 2000,
        "only {checked} series had a root to compare"
    );
}

/// The rates at which `xirr_npv` ran during `run`, and what `run` returned.
fn evaluated_xirr_rates<T>(run: impl FnOnce() -> T) -> (T, Vec<f64>) {
    XIRR_EVALUATED_RATES.with(|rates| rates.borrow_mut().clear());
    let result = run();
    let rates = XIRR_EVALUATED_RATES.with(|rates| rates.borrow().clone());
    (result, rates)
}

/// The bracket-and-bisect solver that `xirr_single_sign_change` replaced (abd7b8d8), on `reference_npv`:
/// it brackets from a rate of 0 and does not use the guess. `None` when it did not converge.
fn old_bracket_and_bisect_xirr(values: &[f64], dates: &[f64]) -> Option<f64> {
    let sign = values
        .iter()
        .rev()
        .find(|value| **value != 0.0)
        .unwrap()
        .signum();
    let scale: f64 = values.iter().map(|value| value.abs()).sum();
    let at_zero = reference_npv(0.0, values, dates);
    if at_zero == 0.0 {
        return Some(0.0);
    }
    let zero_sign = at_zero.signum();
    let (mut low, mut high) = if zero_sign == sign {
        let mut high = 0.1;
        loop {
            let npv = reference_npv(high, values, dates);
            if npv == 0.0 {
                return Some(high);
            }
            if npv.signum() != zero_sign {
                break;
            }
            high *= 2.0;
            if !high.is_finite() {
                return None;
            }
        }
        (0.0, high)
    } else {
        (-1.0, 0.0)
    };
    for _ in 0..100 {
        let middle = f64::midpoint(low, high);
        if middle == low || middle == high {
            return None;
        }
        let npv = reference_npv(middle, values, dates);
        let beyond_root = npv.signum() != zero_sign;
        if npv == 0.0
            || (beyond_root
                && (high - low) / 2.0 <= 1e-8 * middle.abs().max(1.0)
                && npv.abs() <= 1e-8 * scale)
        {
            return Some(middle);
        }
        if npv.signum() == sign {
            low = middle;
        } else {
            high = middle;
        }
    }
    None
}

#[test]
fn xirr_guess_near_minus_100_percent_reaches_the_root_of_a_thirty_year_monthly_series() {
    let mut values = vec![-1000.0];
    values.extend(std::iter::repeat_n(12.0, 360));
    let dates: Vec<f64> = (0..=360)
        .map(|month| 45_000.0 + (month as f64 * 30.4375).round())
        .collect();
    let expected = reference_xirr(&values, &dates);
    assert!(
        (expected - 0.1514).abs() < 1e-3,
        "reference root {expected}"
    );
    for guess in [-0.99, -0.9] {
        let actual = xirr_solve(&values, &dates, guess, true, None)
            .unwrap_or_else(|error| panic!("guess {guess}: {error:?}"));
        assert!(
            (actual - expected).abs() <= 1e-9,
            "guess {guess}: actual={actual}, reference={expected}"
        );
    }
}

#[test]
fn xirr_every_guess_reaches_the_root_that_the_old_solver_found() {
    let mut shapes: Vec<(String, Vec<f64>, Vec<f64>)> = Vec::new();
    let mut thirty_years = vec![-1000.0];
    thirty_years.extend(std::iter::repeat_n(12.0, 360));
    shapes.push((
        "outlay then 360 monthly inflows".into(),
        thirty_years,
        (0..=360)
            .map(|month| (month as f64 * 30.4375).round())
            .collect(),
    ));
    let mut ten_years = vec![-1000.0];
    ten_years.extend(std::iter::repeat_n(14.0, 120));
    shapes.push((
        "outlay then 120 monthly inflows".into(),
        ten_years,
        (0..=120)
            .map(|month| (month as f64 * 30.4375).round())
            .collect(),
    ));
    shapes.push((
        "one outlay and one receipt".into(),
        vec![-1000.0, 1500.0],
        vec![0.0, 365.0],
    ));
    shapes.push((
        "short series, 20 days".into(),
        vec![-1000.0, 500.0, 520.0],
        vec![0.0, 10.0, 20.0],
    ));
    for (target, seed) in [(-0.8, 1), (-0.3, 2), (0.05, 3), (0.4, 4), (3.0, 5)] {
        let (values, dates) = series_with_root(target, 1, -1.0, 36, seed);
        shapes.push((
            format!("outlay then 35 inflows, root {target}"),
            values,
            dates,
        ));
        let (values, dates) = series_with_root(target, 1, 1.0, 120, seed + 50);
        shapes.push((
            format!("loan, 119 repayments, root {target}"),
            values,
            dates,
        ));
    }
    for (name, values, dates) in shapes {
        let expected = reference_xirr(&values, &dates);
        let old = old_bracket_and_bisect_xirr(&values, &dates);
        for guess in [-0.99, -0.9, -0.5, 0.0, 0.1, 1.0, 10.0] {
            let actual = xirr_solve(&values, &dates, guess, true, None)
                .unwrap_or_else(|error| panic!("{name}, guess {guess}: {error:?}"));
            assert!(
                (actual - expected).abs() <= 1e-9 * expected.abs().max(1.0),
                "{name}, guess {guess}: actual={actual}, reference={expected}"
            );
            if let Some(old) = old {
                assert!(
                    (actual - old).abs() <= 1e-7 * old.abs().max(1.0),
                    "{name}, guess {guess}: actual={actual}, old={old}"
                );
            }
        }
    }
}

#[test]
fn xirr_standard_shapes_use_few_npv_evaluations_from_the_default_guess() {
    let mut total = 0;
    let mut worst = 0;
    let mut count = 0;
    for seed in [5_u32, 11, 24, 25, 51, 56] {
        let values: Vec<f64> = (0..36_u32)
            .map(|period| {
                if period == 0 {
                    -1000.0 - f64::from(seed % 97)
                } else {
                    40.0 + f64::from((seed * 31 + period * 17) % 120)
                }
            })
            .collect();
        let dates: Vec<f64> = (0..36)
            .map(|period| 46_000.0 + (f64::from(period) * 30.4375).round())
            .collect();
        let (result, rates) = evaluated_xirr_rates(|| xirr_solve(&values, &dates, 0.1, true, None));
        result.unwrap();
        println!("XIRR evaluations, seed {seed}: {}", rates.len());
        total += rates.len();
        worst = worst.max(rates.len());
        count += 1;
    }
    println!(
        "XIRR evaluations per solve: mean {:.1}, worst {worst}",
        total as f64 / f64::from(count)
    );
    assert!(worst <= 12, "worst case {worst} evaluations");
}

#[test]
fn xirr_series_with_a_root_below_minus_100_percent_stops_without_evaluating_the_pole() {
    // The root of this series is far below -1 + 1e-16: no rate above -1 solves it.
    let values = [-1000.0, 0.09, 4.64];
    let dates = [0.0, 7.0, 17.0];
    let (result, rates) =
        evaluated_xirr_rates(|| xirr_single_sign_change(&values, &dates, 0.1, None));
    assert_eq!(result.unwrap(), None);
    assert!(
        rates.iter().all(|rate| *rate > -1.0),
        "evaluated at the pole: {rates:?}"
    );
    assert!(rates.len() <= 60, "{} evaluations", rates.len());
    assert!(xirr_solve(&values, &dates, 0.1, true, None).is_err());
}

/// `count` rates from 5% up in steps of 0.01%, as an array constant.
fn array_constant_of_rates(count: usize) -> String {
    let rates: Vec<f64> = (0..count)
        .map(|index| 0.05 + index as f64 * 0.0001)
        .collect();
    array_constant(&rates)
}

/// An engine with `max_work_units` of work (none: unlimited) holding `flow_count` flows and dates in `A` and
/// `B`, and `formula` in `J1`, to which an array result spills.
fn engine_with_xnpv_formula(
    flow_count: u32,
    max_work_units: Option<u64>,
    formula: &str,
) -> crate::engine::Engine<TestWorkbook> {
    use crate::engine::{EvalConfig, EvaluationBudgets, WorkResourceBudget};
    use formualizer_parse::parser::parse;

    let (values, dates) = tall_column_of_cash_flows(flow_count);
    let config = EvalConfig::default().with_evaluation_budgets(EvaluationBudgets {
        work: WorkResourceBudget { max_work_units },
        ..EvaluationBudgets::default()
    });
    let mut engine = engine_with_columns_and_config(&values, &dates, config);
    engine
        .set_cell_formula("Sheet1", 1, 10, parse(formula).unwrap())
        .unwrap();
    engine
}

fn assert_work_units_exhausted(error: &ExcelError, context: &str) {
    use formualizer_common::{ExcelErrorExtra, ResourceExhaustionReason};

    assert!(
        matches!(
            error.extra(),
            ExcelErrorExtra::Resource { detail } if detail.reason == ResourceExhaustionReason::WorkUnits
        ),
        "{context}: expected the work-unit resource error, got {error:?}"
    );
}

#[test]
fn xnpv_array_of_rates_over_many_flows_exceeds_a_small_work_budget() {
    // Collecting the 200 flows and 200 dates costs about 400 units and reading the 50 rates 50; the 50 x 200
    // discounting steps cost 10,000 more, which a budget of 5,000 does not cover.
    let formula = format!("=XNPV({},A1:A200,B1:B200)", array_constant_of_rates(50));
    let mut engine = engine_with_xnpv_formula(200, Some(5_000), &formula);
    let error = engine.evaluate_all().unwrap_err();
    assert_work_units_exhausted(&error, "array of rates");
    assert!(
        !matches!(
            engine.get_cell_value("Sheet1", 1, 10),
            Some(LiteralValue::Array(_))
        ),
        "the budget error must not leave an array behind"
    );
}

#[test]
fn xnpv_array_of_rates_charges_work_in_proportion_to_rates_times_flows() {
    let formula = format!("=XNPV({},A1:A200,B1:B200)", array_constant_of_rates(50));
    let mut engine = engine_with_xnpv_formula(200, Some(50_000), &formula);
    engine.evaluate_all().unwrap();
    for column in 10..60 {
        assert!(
            matches!(
                engine.get_cell_value("Sheet1", 1, column),
                Some(LiteralValue::Number(_))
            ),
            "column {column}"
        );
    }
}

#[test]
fn xnpv_array_of_many_rates_over_one_flow_charges_work_for_the_rates() {
    // The flow count is one, so only the reading of the 3,000 rates and the one step for each of them can
    // reach a budget of 1,000.
    let formula = format!("=XNPV({},A1:A1,B1:B1)", array_constant_of_rates(3_000));
    let mut engine = engine_with_xnpv_formula(1, Some(1_000), &formula);
    let error = engine.evaluate_all().unwrap_err();
    assert_work_units_exhausted(&error, "many rates");
}

#[test]
fn xnpv_array_of_rates_with_a_normal_budget_matches_the_scalar_results() {
    let flow_count = 200_u32;
    let rates = [0.05, 0.1, 0.2, 0.3];
    let formula = format!("=XNPV({},A1:A200,B1:B200)", array_constant(&rates));
    let mut engine = engine_with_xnpv_formula(flow_count, None, &formula);
    engine.evaluate_all().unwrap();
    let (values, dates) = tall_column_of_cash_flows(flow_count);
    let mut scalar_engine = engine_with_columns(&values, &dates);
    for (offset, rate) in rates.iter().enumerate() {
        let scalar = evaluate_number(
            &mut scalar_engine,
            &format!("=XNPV({rate},A1:A200,B1:B200)"),
        );
        match engine.get_cell_value("Sheet1", 1, 10 + offset as u32) {
            Some(LiteralValue::Number(actual)) => {
                assert_eq!(actual, scalar, "rate {rate}");
            }
            other => panic!("rate {rate}: expected a number, got {other:?}"),
        }
    }
}

#[test]
fn xnpv_array_of_rates_keeps_ordinary_element_errors_over_many_flows() {
    // An error element stays in its place; with a budget that covers the work the function does not abort.
    let formula = "=XNPV({0.05,-0.1,\"x\",#N/A,0.2},A1:A200,B1:B200)";
    let mut engine = engine_with_xnpv_formula(200, Some(50_000), formula);
    engine.evaluate_all().unwrap();
    let element = |column: u32| engine.get_cell_value("Sheet1", 1, column);
    assert!(matches!(element(10), Some(LiteralValue::Number(_))));
    assert!(matches!(
        element(11),
        Some(LiteralValue::Error(ref error)) if error.kind == ExcelErrorKind::Num
    ));
    assert!(matches!(
        element(12),
        Some(LiteralValue::Error(ref error)) if error.kind == ExcelErrorKind::Value
    ));
    assert!(matches!(
        element(13),
        Some(LiteralValue::Error(ref error)) if error.kind == ExcelErrorKind::Na
    ));
    assert!(matches!(element(14), Some(LiteralValue::Number(_))));
}

#[test]
fn xnpv_scalar_rate_over_many_flows_charges_work_for_the_discounting() {
    // Collecting 600 flows and 600 dates costs about 1,200 units, which a budget of 1,500 covers; the 600
    // discounting steps for the rate then reach it only when they are charged.
    let mut engine = engine_with_xnpv_formula(600, Some(1_500), "=XNPV(0.1,A1:A600,B1:B600)");
    let error = engine.evaluate_all().unwrap_err();
    assert_work_units_exhausted(&error, "scalar rate");
}

#[test]
fn xnpv_at_rate_stops_when_the_token_is_cancelled() {
    let flow_count = 3 * CASH_FLOW_CHECKPOINT_CELLS;
    let values = vec![1.0; flow_count];
    let years: Vec<f64> = (0..flow_count).map(|index| index as f64 / 365.0).collect();

    let token = CancelToken::new();
    for rate in [0.1, 0.0] {
        assert!(xnpv_at_rate(rate, &values, &years, Some(&token)).is_ok());
    }
    token.cancel();
    for rate in [0.1, 0.0] {
        let error = xnpv_at_rate(rate, &values, &years, Some(&token)).unwrap_err();
        assert_eq!(error.kind, ExcelErrorKind::Cancelled, "rate {rate}");
    }
    assert!(xnpv_at_rate(0.1, &values, &years, None).is_ok());
}

type ExcelXirrVector = (
    &'static str,
    &'static [f64],
    &'static [f64],
    Option<f64>,
    Option<f64>,
);

/// Results measured in Excel 16.0 (build 20625): the series, the guess, and Excel's result (`None`: `#NUM!`).
const EXCEL_XIRR_VECTORS: &[ExcelXirrVector] = &[
    (
        "doc example 1",
        &[-10000.0, 2750.0, 4250.0, 3250.0, 2750.0],
        &[45292.0, 45657.0, 46022.0, 46387.0, 46752.0],
        None,
        Some(0.11541277766227723),
    ),
    (
        "doc example 2",
        &[-5000.0, 1200.0, 1800.0, 2400.0],
        &[45292.0, 45472.0, 45657.0, 46022.0],
        Some(0.1),
        Some(0.06001829206943511),
    ),
    (
        "random series 0",
        &[
            -82424.62, 8332.49, 13489.06, 795.19, 5231.35, 16216.55, 22097.18,
        ],
        &[
            45449.0, 45622.0, 45901.0, 46163.0, 46498.0, 46545.0, 46995.0,
        ],
        None,
        Some(-0.07584011852741242),
    ),
    (
        "random series 1",
        &[-67955.62, 30504.11, 14192.48, 33236.13, 11964.23, 11128.61],
        &[45500.0, 45928.0, 46033.0, 46086.0, 46452.0, 46779.0],
        None,
        Some(0.2585245788097382),
    ),
    (
        "random series 2",
        &[
            -64782.61, 34432.12, 36312.68, 24336.42, 16849.2, 4517.87, 39665.5,
        ],
        &[
            45491.0, 45688.0, 46077.0, 46341.0, 46800.0, 46855.0, 47243.0,
        ],
        None,
        Some(0.5258965432643892),
    ),
    (
        "random series 3",
        &[
            -69002.4, 35594.95, 13796.45, 2104.76, 1950.57, 19376.34, 9627.87,
        ],
        &[
            45519.0, 45859.0, 46299.0, 46735.0, 47115.0, 47507.0, 47766.0,
        ],
        None,
        Some(0.06555142104625702),
    ),
    (
        "random series 4",
        &[-76201.49, 15903.2, 1792.84, 6316.3],
        &[45571.0, 45895.0, 45945.0, 46342.0],
        None,
        Some(-0.5728060655295848),
    ),
    (
        "random series 5",
        &[
            -43708.88, 2303.52, 2776.76, 30334.36, 38067.21, 17478.45, 6558.93,
        ],
        &[
            45596.0, 45956.0, 46262.0, 46434.0, 46805.0, 47122.0, 47160.0,
        ],
        None,
        Some(0.30332550406455994),
    ),
    (
        "random series 6",
        &[-72454.99, 953.89, 27330.09, 33546.21],
        &[45336.0, 45427.0, 45511.0, 45878.0],
        None,
        Some(-0.1413200635462999),
    ),
    (
        "random series 7",
        &[-13882.7, 21322.09, 20540.5],
        &[45435.0, 45896.0, 46351.0],
        None,
        Some(0.8747836470603945),
    ),
    (
        "random series 8",
        &[
            -43897.8, 27904.99, 28479.82, 29590.34, 30278.92, 10843.33, 18917.03,
        ],
        &[
            45523.0, 45715.0, 45959.0, 46071.0, 46340.0, 46656.0, 47034.0,
        ],
        None,
        Some(1.2652016758918767),
    ),
    (
        "random series 9",
        &[-6952.89, 4348.39, 3564.73, 34947.87, 23614.95, 7122.66],
        &[45663.0, 45703.0, 46109.0, 46474.0, 46806.0, 47167.0],
        None,
        Some(2.632205653190613),
    ),
    (
        "random series 10",
        &[-11224.99, 2686.07, 14049.74],
        &[45308.0, 45652.0, 45955.0],
        None,
        Some(0.2781593024730683),
    ),
    (
        "random series 11",
        &[-43016.28, 15421.37, 38824.14, 5952.75, 35872.5],
        &[45398.0, 45824.0, 45933.0, 46068.0, 46220.0],
        None,
        Some(0.6078217566013338),
    ),
    (
        "random series 12",
        &[-84641.63, 26544.29, 19936.9],
        &[45531.0, 45789.0, 45891.0],
        None,
        Some(-0.5127539806067944),
    ),
    (
        "random series 13",
        &[-87189.73, 325.89, 12651.35, 20460.7, 27376.81],
        &[45311.0, 45342.0, 45794.0, 46157.0, 46467.0],
        None,
        Some(-0.13329103849828242),
    ),
    (
        "two flows, root -0.9000",
        &[-1000.0, 99.99999999999997],
        &[45292.0, 45657.0],
        None,
        Some(-0.8999999992549419),
    ),
    (
        "two flows, root -0.5000",
        &[-1000.0, 500.0000000000002],
        &[45292.0, 45657.0],
        None,
        Some(-0.4999999962747097),
    ),
    (
        "two flows, root -0.1500",
        &[-1000.0, 850.0000000000002],
        &[45292.0, 45657.0],
        None,
        Some(-0.15000000037252906),
    ),
    (
        "guess -0.5 root 0.2",
        &[-1000.0, 1200.0],
        &[45292.0, 45657.0],
        Some(-0.5),
        None,
    ),
    (
        "guess -0.1 root 0.2",
        &[-1000.0, 1200.0],
        &[45292.0, 45657.0],
        Some(-0.1),
        None,
    ),
    (
        "guess 0.0 root 0.2",
        &[-1000.0, 1200.0],
        &[45292.0, 45657.0],
        Some(0.0),
        Some(0.19999999511718752),
    ),
    (
        "guess 1e-06 root 0.2",
        &[-1000.0, 1200.0],
        &[45292.0, 45657.0],
        Some(1e-06),
        Some(0.19999999609375002),
    ),
    (
        "guess 0.001 root 0.2",
        &[-1000.0, 1200.0],
        &[45292.0, 45657.0],
        Some(0.001),
        Some(0.19999999618530273),
    ),
    (
        "guess 0.0001 root 0.2",
        &[-1000.0, 1200.0],
        &[45292.0, 45657.0],
        Some(0.0001),
        Some(0.19999999389648437),
    ),
    (
        "guess -0.5 root -0.5",
        &[-1000.0, 500.0],
        &[45292.0, 45657.0],
        Some(-0.5),
        Some(-0.5000000074505806),
    ),
    (
        "guess -0.1 root -0.5",
        &[-1000.0, 500.0],
        &[45292.0, 45657.0],
        Some(-0.1),
        Some(-0.4999999962747097),
    ),
    (
        "guess 0.0 root -0.5",
        &[-1000.0, 500.0],
        &[45292.0, 45657.0],
        Some(0.0),
        Some(-0.500000000710413),
    ),
    (
        "guess 1e-06 root -0.5",
        &[-1000.0, 500.0],
        &[45292.0, 45657.0],
        Some(1e-06),
        Some(-0.5000000008115991),
    ),
    (
        "guess 0.001 root -0.5",
        &[-1000.0, 500.0],
        &[45292.0, 45657.0],
        Some(0.001),
        Some(-0.49999999285489316),
    ),
    (
        "guess 0.0001 root -0.5",
        &[-1000.0, 500.0],
        &[45292.0, 45657.0],
        Some(0.0001),
        Some(-0.5000000041536987),
    ),
    (
        "guess 1 with a negative root",
        &[-1000.0, 700.0],
        &[45292.0, 45657.0],
        Some(1.0),
        None,
    ),
    (
        "no sign change",
        &[1701.46, 4277.9, 3597.35],
        &[45380.0, 45606.0, 45937.0],
        Some(0.05),
        None,
    ),
    (
        "exact tie",
        &[-1000.0, 1100.0],
        &[45313.0, 45439.0],
        None,
        Some(0.3179756343364716),
    ),
    (
        "exact tie",
        &[-1000.0, 1100.0],
        &[45447.0, 45648.0],
        Some(0.5),
        Some(0.1889561079442501),
    ),
    (
        "exact tie",
        &[-1000.0, 1100.0],
        &[45357.0, 45755.0],
        None,
        Some(0.09134139716625214),
    ),
];

#[test]
#[cfg(not(precise_xirr))]
fn xirr_default_matches_excel() {
    for (label, values, dates, guess, expected) in EXCEL_XIRR_VECTORS {
        let actual = xirr_solve(values, dates, guess.unwrap_or(0.1), false, None);
        match expected {
            Some(expected) => {
                let actual = actual.unwrap_or_else(|error| panic!("{label}: {error:?}"));
                assert!(
                    (actual - expected).abs() <= 1e-13,
                    "{label}: actual={actual:?}, Excel={expected:?}"
                );
            }
            None => assert!(
                actual.is_err(),
                "{label}: Excel gives #NUM!, got {actual:?}"
            ),
        }
    }
}

#[test]
fn xirr_precise_solver_is_not_limited_to_excels_tolerance() {
    let (_, values, dates, _, expected) = EXCEL_XIRR_VECTORS[0];
    let precise = xirr_solve(values, dates, 0.1, true, None).unwrap();
    let excel = expected.unwrap();
    // Excel stops within about 1e-8 of the root; the precise solver does not.
    assert!((precise - excel).abs() > 1e-12);
    assert!((precise - excel).abs() < 1e-7);
}

#[test]
#[cfg(not(precise_xirr))]
fn xirr_replay_equals_direct_bisection() {
    // The replay takes midpoint signs from the root; it must give the bisection's own result.
    for (label, values, dates, guess, _) in EXCEL_XIRR_VECTORS {
        let guess = guess.unwrap_or(0.1);
        let Ok(Some(replayed)) = xirr_excel_solve(values, dates, guess, None) else {
            continue;
        };
        let direct = xirr_excel_bisection(values, dates, guess, None, None);
        assert_eq!(direct.unwrap(), Some(replayed), "{label}");
    }
}

/// `PMT(rate, nper, pv, fv, type)` as Excel 16.0 (build 20625) returns it (`None`: `#NUM!`), including rates near
/// -100%, negative periods and growths that overflow `f64`.
/// `(rate, nper, pv, fv, type, Excel's payment or None for #NUM!)`.
type PmtVector = (f64, f64, f64, f64, f64, Option<f64>);

const EXCEL_PMT_VECTORS: &[PmtVector] = &[
    (0.05, 1000.0, 1000.0, 0.0, 0.0, Some(-50.0)),
    (0.05, 1000.0, 1000.0, 0.0, 1.0, Some(-47.61904761904761)),
    (0.05, 1000.0, 1e+20, 0.0, 0.0, Some(-5e+18)),
    (0.05, 1000.0, 1e+20, 0.0, 1.0, Some(-4.761904761904762e+18)),
    (0.05, 2000.0, 1000.0, 0.0, 0.0, Some(-50.0)),
    (0.05, 2000.0, 1000.0, 0.0, 1.0, Some(-47.61904761904761)),
    (0.05, 2000.0, 1e+20, 0.0, 0.0, Some(-5e+18)),
    (0.05, 2000.0, 1e+20, 0.0, 1.0, Some(-4.761904761904762e+18)),
    (0.05, 5000.0, 1000.0, 0.0, 0.0, Some(-50.0)),
    (0.05, 5000.0, 1000.0, 0.0, 1.0, Some(-47.61904761904761)),
    (0.05, 5000.0, 1e+20, 0.0, 0.0, Some(-5e+18)),
    (0.05, 5000.0, 1e+20, 0.0, 1.0, Some(-4.761904761904762e+18)),
    (0.05, 100000.0, 1000.0, 0.0, 0.0, Some(-50.0)),
    (0.05, 100000.0, 1000.0, 0.0, 1.0, Some(-47.61904761904761)),
    (0.05, 100000.0, 1e+20, 0.0, 0.0, Some(-5e+18)),
    (
        0.05,
        100000.0,
        1e+20,
        0.0,
        1.0,
        Some(-4.761904761904762e+18),
    ),
    (1.0, 1000.0, 1000.0, 0.0, 0.0, Some(-1000.0)),
    (1.0, 1000.0, 1000.0, 0.0, 1.0, Some(-500.0)),
    (1.0, 1000.0, 1e+20, 0.0, 0.0, Some(-1e+20)),
    (1.0, 1000.0, 1e+20, 0.0, 1.0, Some(-5e+19)),
    (1.0, 2000.0, 1000.0, 0.0, 0.0, Some(-1000.0)),
    (1.0, 2000.0, 1000.0, 0.0, 1.0, Some(-500.0)),
    (1.0, 2000.0, 1e+20, 0.0, 0.0, Some(-1e+20)),
    (1.0, 2000.0, 1e+20, 0.0, 1.0, Some(-5e+19)),
    (1.0, 5000.0, 1000.0, 0.0, 0.0, Some(-1000.0)),
    (1.0, 5000.0, 1000.0, 0.0, 1.0, Some(-500.0)),
    (1.0, 5000.0, 1e+20, 0.0, 0.0, Some(-1e+20)),
    (1.0, 5000.0, 1e+20, 0.0, 1.0, Some(-5e+19)),
    (1.0, 100000.0, 1000.0, 0.0, 0.0, Some(-1000.0)),
    (1.0, 100000.0, 1000.0, 0.0, 1.0, Some(-500.0)),
    (-0.9, 12.0, 1000.0, 0.0, 1.0, Some(-9.000000000008973e-09)),
    (
        1.0,
        -1000.0,
        1000.0,
        0.0,
        1.0,
        Some(4.6663180925164143e-299),
    ),
    (2.0, 1.0, 1e+20, 0.0, 0.0, Some(-2.9999999999999993e+20)),
    (-1e-09, 1000.0, 1000.0, 0.0, 1.0, Some(-0.9999995005000831)),
    (
        0.05,
        -1000.0,
        1000.0,
        0.0,
        1.0,
        Some(3.0795101179068216e-20),
    ),
    (10.0, -12.0, 1e+20, 0.0, 0.0, Some(318630817.71045786)),
    (1.0, 360.0, 1000.0, 0.0, 0.0, Some(-1000.0)),
    (-0.9, 100000.0, 1e+20, 0.0, 1.0, None),
    (
        1e-09,
        2000.0,
        1e+20,
        0.0,
        0.0,
        Some(-5.0000050025016664e+16),
    ),
    (0.05, 0.5, 1000.0, 0.0, 1.0, Some(-1975.9000729485324)),
    (10.0, 2000.0, 1e+20, 0.0, 1.0, Some(-9.09090909090909e+19)),
    (0.5, 0.5, 1000.0, 0.0, 1.0, Some(-1816.496580927726)),
    (1.0, 12.0, 1000.0, 0.0, 0.0, Some(-1000.2442002442002)),
    (2.0, 5000.0, 1e+20, 0.0, 0.0, Some(-2e+20)),
    (2.0, 1000.0, 1e+20, 0.0, 0.0, Some(-2e+20)),
    (0.05, -12.0, 1e+20, 0.0, 1.0, Some(5.983372382934797e+18)),
    (-0.5, 1.0, 1e+20, 0.0, 1.0, Some(-1e+20)),
    (1.0, 12.0, 1e+20, 0.0, 0.0, Some(-1.0002442002442002e+20)),
    (1e-09, 1.0, 1e+20, 0.0, 0.0, Some(-1.0000000010000002e+20)),
    (2.0, 2000.0, 1000.0, 0.0, 1.0, Some(-666.6666666666666)),
    (0.05, 0.5, 1e+20, 0.0, 0.0, Some(-2.0746950765959594e+20)),
    (1e-09, 360.0, 1000.0, 0.0, 1.0, Some(-2.777778276388919)),
];

#[test]
fn pmt_matches_excel() {
    for (rate, nper, pv, fv, pmt_type, expected) in EXCEL_PMT_VECTORS {
        let actual = payment_from_numbers(*rate, *nper, *pv, *fv, *pmt_type);
        match expected {
            Some(expected) => {
                let actual = actual.unwrap_or_else(|error| {
                    panic!("PMT({rate},{nper},{pv},{fv},{pmt_type}): {error:?}")
                });
                assert!(
                    (actual - expected).abs() <= 1e-12 * expected.abs(),
                    "PMT({rate},{nper},{pv},{fv},{pmt_type}): actual={actual:?}, Excel={expected:?}"
                );
            }
            None => assert!(
                actual.is_err(),
                "PMT({rate},{nper},{pv},{fv},{pmt_type}): Excel gives #NUM!"
            ),
        }
    }
}
