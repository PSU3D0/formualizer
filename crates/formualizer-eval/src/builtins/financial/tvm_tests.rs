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
    close(
        irr_solve(&cashflows, 0.1, None).unwrap(),
        -0.8358845875019987,
    );
    close(
        xirr_solve(&cashflows, &dates, 0.1, None).unwrap(),
        -0.8358302572412981,
    );
}

/// Results of Excel for Mac 16.105.3, from issue #900.
#[test]
fn irr_finds_or_misses_the_rate_as_excel_does() {
    let ending = |last: f64| [-2200.0, -180.0, -140.0, -90.0, -40.0, last];
    for guess in [
        0.1, 0.0, -0.1, -0.3, -0.5, -0.7, -0.8, -0.9, -0.99, 1.0, 10.0,
    ] {
        let rate = irr_solve(&ending(10.0), guess, None).unwrap();
        assert!((rate + 0.8358845875).abs() < 1e-10, "{guess}: {rate}");
    }
    for (flows, guess, expected) in [
        (&ending(1.0)[..], 0.1, None),
        (&ending(1.0), -0.5, None),
        (&ending(100.0), 0.1, None),
        (&ending(100.0), -0.5, Some(-0.5458534802)),
        (&ending(500.0), 0.1, Some(-0.3104296840)),
        (&ending(500.0), -0.5, Some(-0.3104296840)),
        (&[-1000.0, 1.0], 0.1, Some(-0.999)),
        (&[-5000.0, 10.0, 10.0, 10.0, 10.0], 0.1, Some(-0.7747374827)),
        (&[1.0, -3.0, 2.5], 0.1, None),
    ] {
        match (irr_solve(flows, guess, None), expected) {
            (Ok(rate), Some(want)) => {
                assert!((rate - want).abs() < 1e-10, "{flows:?} {guess}: {rate}")
            }
            (Err(error), None) => assert_eq!(error.kind, ExcelErrorKind::Num),
            (got, want) => panic!("{flows:?} {guess}: {got:?}, expected {want:?}"),
        }
    }
}

/// Excel answers long schedules from a guess of -0.9, which takes Newton's
/// method far more than the 20 tries Microsoft documents.
#[test]
fn irr_converges_on_a_long_schedule_from_a_distant_guess() {
    let mut flows = vec![100.0; 23];
    flows[0] = -1000.0;
    let near = irr_solve(&flows, 0.1, None).unwrap();
    close(irr_solve(&flows, -0.9, None).unwrap(), near);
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
        let actual = xirr_solve(&flows, &dates, guess, None).unwrap();
        assert!((actual - 0.4922218382358551).abs() < 1e-14);
    }
}

#[test]
fn xirr_uses_guess_to_select_among_multiple_solutions() {
    let flows = [-100.0, 230.0, -132.0];
    let dates = [0.0, 365.0, 730.0];
    close(xirr_solve(&flows, &dates, 0.05, None).unwrap(), 0.1);
    close(xirr_solve(&flows, &dates, 0.25, None).unwrap(), 0.2);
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
