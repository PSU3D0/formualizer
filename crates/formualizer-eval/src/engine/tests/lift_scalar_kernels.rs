//! Program 3 lift kernels for NOT, PRODUCT, DATE, PMT and COUNTA: a filled-down
//! column of at least 1,000 rows over boundary inputs (blanks, text, booleans,
//! errors, huge values, dates with a format) gives, with the lift, the same value
//! (numbers by bits, errors in full) and the same derived format as the
//! per-member walk (`family_lift = false`) and the per-cell oracle
//! (`family_execution = false`), at first evaluation and after edits, and the run
//! is lifted (a function without a kernel leaves the whole run to the walk).
use super::common::arrow_eval_config;
use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use chrono::NaiveDate;
use formualizer_common::{DateSystem, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

const MINIMUM_ROWS: usize = 1000;

fn number(value: f64) -> LiteralValue {
    LiteralValue::Number(value)
}

fn text(value: &str) -> LiteralValue {
    LiteralValue::Text(value.to_string())
}

fn error(kind: ExcelErrorKind) -> LiteralValue {
    LiteralValue::Error(ExcelError::new(kind))
}

/// Bit-level key of a value (`-0.0` counts; errors in full).
fn value_key(value: Option<LiteralValue>) -> String {
    match value {
        Some(LiteralValue::Number(x)) => format!("N{:016x}", x.to_bits()),
        other => format!("{other:?}"),
    }
}

/// The element of `pools[column]` at `row_index`: the first columns count in
/// mixed radix, so their combinations are all present; later columns wrap with
/// their own stride.
fn input_value(
    pools: &[Vec<LiteralValue>],
    column: usize,
    row_index: usize,
    rows: usize,
) -> LiteralValue {
    let pool = &pools[column];
    let radix_stride: usize = pools[..column].iter().map(Vec::len).product();
    let index = if radix_stride < rows {
        (row_index / radix_stride) % pool.len()
    } else {
        (row_index * (7919 + 2 * column) + column) % pool.len()
    };
    pool[index].clone()
}

struct Outcome {
    snapshots: Vec<Vec<String>>,
    lifted_members: u64,
}

fn run_formula(
    pools: &[Vec<LiteralValue>],
    formula: &str,
    rows: usize,
    config: EvalConfig,
    edits: &[((u32, u32), LiteralValue)],
) -> Outcome {
    let mut engine = Engine::new(TestWorkbook::new(), config);
    {
        let mut ingest = engine.begin_bulk_ingest_arrow();
        ingest.add_sheet("Sheet1", pools.len(), 16);
        for row_index in 0..rows {
            let row: Vec<LiteralValue> = (0..pools.len())
                .map(|column| input_value(pools, column, row_index, rows))
                .collect();
            ingest.append_row("Sheet1", &row).unwrap();
        }
        ingest.finish().unwrap();
    }
    let formula_column = pools.len() as u32 + 1;
    for row in 1..=rows as u32 {
        let text = formula.replace("{r}", &row.to_string());
        engine
            .set_cell_formula("Sheet1", row, formula_column, parse(&text).unwrap())
            .unwrap();
    }
    let snapshot = |engine: &Engine<TestWorkbook>| -> Vec<String> {
        (1..=rows as u32)
            .map(|row| {
                format!(
                    "{} {:?}",
                    value_key(engine.get_cell_value("Sheet1", row, formula_column)),
                    engine.debug_derived_format_0based("Sheet1", row - 1, formula_column - 1)
                )
            })
            .collect()
    };
    let mut snapshots = Vec::new();
    engine.evaluate_all().unwrap();
    snapshots.push(snapshot(&engine));
    for ((row, column), value) in edits {
        engine
            .set_cell_value("Sheet1", *row, *column, value.clone())
            .unwrap();
        engine.evaluate_all().unwrap();
        snapshots.push(snapshot(&engine));
    }
    Outcome {
        snapshots,
        lifted_members: engine.lifted_members_for_test(),
    }
}

fn check_lifted_formula(
    pools: &[Vec<LiteralValue>],
    formula: &str,
    date_system: DateSystem,
    edits: &[((u32, u32), LiteralValue)],
) {
    let product: usize = pools.iter().take(3).map(Vec::len).product();
    let rows = product.max(MINIMUM_ROWS);
    for parallel in [false, true] {
        let base = EvalConfig {
            enable_parallel: parallel,
            ..arrow_eval_config()
        }
        .with_date_system(date_system);
        let oracle = run_formula(
            pools,
            formula,
            rows,
            EvalConfig {
                family_execution: false,
                ..base.clone()
            },
            edits,
        );
        let walk = run_formula(
            pools,
            formula,
            rows,
            EvalConfig {
                family_lift: false,
                ..base.clone()
            },
            edits,
        );
        let lift = run_formula(pools, formula, rows, base, edits);
        assert_eq!(oracle.lifted_members, 0);
        assert_eq!(walk.lifted_members, 0);
        assert!(
            lift.lifted_members * 100 >= rows as u64 * 95,
            "{formula}: the run was not lifted ({} of {rows} members, parallel={parallel})",
            lift.lifted_members
        );
        for (index, (walked, oracle_snapshot)) in
            walk.snapshots.iter().zip(&oracle.snapshots).enumerate()
        {
            assert_eq!(
                walked, oracle_snapshot,
                "{formula}: walk vs oracle, snapshot {index}"
            );
        }
        for (index, (lifted, walked)) in lift.snapshots.iter().zip(&walk.snapshots).enumerate() {
            for (row_index, (lifted_cell, walked_cell)) in lifted.iter().zip(walked).enumerate() {
                assert_eq!(
                    lifted_cell,
                    walked_cell,
                    "{formula}: lift vs walk, snapshot {index}, row {} (parallel={parallel})",
                    row_index + 1
                );
            }
        }
    }
}

fn mixed_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(1.0),
        number(-1.0),
        number(0.5),
        number(-0.0),
        number(2.0),
        number(1e300),
        number(f64::MIN_POSITIVE),
        LiteralValue::Boolean(true),
        LiteralValue::Boolean(false),
        text("TRUE"),
        text("false"),
        text("x"),
        text("12"),
        text(""),
        LiteralValue::Empty,
        error(ExcelErrorKind::Na),
        error(ExcelErrorKind::Div),
        LiteralValue::Date(NaiveDate::from_ymd_opt(2023, 3, 9).unwrap()),
    ]
}

fn mixed_edits(column_count: u32) -> Vec<((u32, u32), LiteralValue)> {
    let mut edits = Vec::new();
    for (step, value) in [
        number(0.0),
        text("x"),
        LiteralValue::Empty,
        error(ExcelErrorKind::Value),
        number(7.5),
        LiteralValue::Boolean(true),
    ]
    .into_iter()
    .enumerate()
    {
        edits.push((
            ((step as u32 * 97) % 900 + 3, step as u32 % column_count + 1),
            value,
        ));
    }
    edits
}

#[test]
fn lift_not_matches_walk_on_boundary_inputs() {
    let pools = vec![mixed_pool(), mixed_pool()];
    for formula in [
        "=NOT(A{r})",
        "=IF(NOT(A{r}),1,2)",
        "=NOT(A{r}>B{r})",
        "=NOT(NOT(A{r}))",
        "=AND(NOT(A{r}),B{r})",
        "=IF(NOT(A{r}*B{r}),B{r}+1,A{r}-1)",
    ] {
        check_lifted_formula(&pools, formula, DateSystem::Excel1900, &mixed_edits(2));
    }
}

fn product_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(1.0),
        number(-1.0),
        number(2.0),
        number(0.5),
        number(-0.0),
        number(1e200),
        number(1e-200),
        number(1e308),
        LiteralValue::Boolean(true),
        text("x"),
        LiteralValue::Empty,
        error(ExcelErrorKind::Na),
        LiteralValue::Date(NaiveDate::from_ymd_opt(2023, 3, 9).unwrap()),
    ]
}

#[test]
fn lift_product_matches_walk_on_boundary_inputs() {
    let pools = vec![product_pool(), product_pool(), product_pool()];
    for formula in [
        "=PRODUCT(A{r},B{r})",
        "=PRODUCT(A{r},B{r},C{r})",
        "=PRODUCT(A{r})",
        "=PRODUCT(A{r},2)",
        "=PRODUCT(A{r},B{r},3,0.5)",
        "=IF(PRODUCT(A{r},B{r})>0,1,0)",
        "=IF(PRODUCT(A{r},B{r},C{r})<0,A{r},B{r})+1",
    ] {
        check_lifted_formula(&pools, formula, DateSystem::Excel1900, &mixed_edits(3));
    }
}

fn date_year_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(1.0),
        number(1899.0),
        number(1900.0),
        number(1901.0),
        number(2024.0),
        number(9999.0),
        number(10000.0),
        number(-1.0),
        number(2147483648.0),
        number(2147483647.0),
        number(2024.9),
        number(-0.5),
        number(1e10),
        text("2024"),
        LiteralValue::Boolean(true),
        LiteralValue::Empty,
        error(ExcelErrorKind::Na),
    ]
}

fn date_month_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(1.0),
        number(12.0),
        number(13.0),
        number(-1.0),
        number(25.0),
        number(1.9),
        number(2147483648.0),
        number(2147483647.0),
        number(-2147483648.0),
        text("3"),
        LiteralValue::Empty,
    ]
}

fn date_day_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(1.0),
        number(29.0),
        number(31.0),
        number(32.0),
        number(-1.0),
        number(365.0),
        number(28.9),
        number(2147483647.0),
        LiteralValue::Boolean(true),
    ]
}

#[test]
fn lift_date_matches_walk_on_boundary_inputs_in_both_date_systems() {
    let pools = vec![date_year_pool(), date_month_pool(), date_day_pool()];
    for date_system in [DateSystem::Excel1900, DateSystem::Excel1904] {
        for formula in [
            "=DATE(A{r},B{r},C{r})",
            "=DATE(2024,B{r},1)",
            "=DATE(A{r},1,1)+1",
            "=YEAR(DATE(A{r},B{r},C{r}))",
            "=IF(DATE(A{r},B{r},C{r})>40000,1,0)",
            "=DATE(1900,2,C{r})",
            "=DATE(1904,1,C{r})",
        ] {
            check_lifted_formula(&pools, formula, date_system, &mixed_edits(3));
        }
    }
}

fn pmt_rate_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(0.005),
        number(0.06 / 12.0),
        number(-0.5),
        number(-1.0),
        number(-2.0),
        number(1.0),
        number(1e300),
        number(1e-12),
        LiteralValue::Empty,
        text("x"),
        error(ExcelErrorKind::Na),
    ]
}

fn pmt_periods_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(1.0),
        number(12.0),
        number(360.0),
        number(-12.0),
        number(0.5),
        number(1e10),
        number(1e300),
        LiteralValue::Boolean(true),
        text("12"),
    ]
}

fn pmt_present_value_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(1000.0),
        number(-250000.0),
        number(1e300),
        number(0.5),
        text("y"),
        LiteralValue::Empty,
    ]
}

fn pmt_future_value_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(500.0),
        number(-100.0),
        LiteralValue::Empty,
    ]
}

fn pmt_type_pool() -> Vec<LiteralValue> {
    vec![
        number(0.0),
        number(1.0),
        number(2.0),
        number(-1.0),
        number(0.9),
        number(2147483648.0),
        number(1e300),
        LiteralValue::Empty,
    ]
}

#[test]
fn lift_pmt_matches_walk_on_boundary_inputs() {
    let pools = vec![
        pmt_rate_pool(),
        pmt_periods_pool(),
        pmt_present_value_pool(),
        pmt_future_value_pool(),
        pmt_type_pool(),
    ];
    for formula in [
        "=PMT(A{r},B{r},C{r})",
        "=PMT(A{r},B{r},C{r},D{r})",
        "=PMT(A{r},B{r},C{r},D{r},E{r})",
        "=PMT(A{r}/12,B{r},C{r},0,1)",
        "=IF(PMT(A{r},B{r},C{r})<0,1,0)",
        "=-PMT(0.06/12,B{r},C{r},D{r},E{r})",
        "=PMT(A{r},B{r},C{r},D{r},E{r})*2",
    ] {
        check_lifted_formula(&pools, formula, DateSystem::Excel1900, &mixed_edits(5));
    }
}

#[test]
fn lift_counta_matches_walk_on_boundary_inputs() {
    let pools = vec![mixed_pool(), mixed_pool()];
    for formula in [
        "=COUNTA(A{r})",
        "=COUNTA(A{r},B{r})",
        "=COUNTA(A{r})+COUNTA(B{r})*2",
        "=IF(COUNTA(A{r})>0,1,0)",
        "=COUNTA(A{r}+1)",
        "=COUNTA(A{r},5,B{r})",
    ] {
        check_lifted_formula(&pools, formula, DateSystem::Excel1900, &mixed_edits(2));
    }
}

// ---------------------------------------------------------------------------
// Excel parity of PRODUCT, PMT and DATE. Every expected value below is the
// answer Excel 16.0.20527 gave (the probes of `tests/formulas/excel/lift-kernels.json`
// and the follow-up probes behind it), not a value derived from this engine.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum ExcelAnswer {
    Number(f64),
    Error(ExcelErrorKind),
}

fn assert_matches_excel(context: &str, actual: Option<LiteralValue>, expected: &ExcelAnswer) {
    match (expected, actual) {
        (ExcelAnswer::Error(kind), Some(LiteralValue::Error(error))) => {
            assert_eq!(error.kind, *kind, "{context}: error kind");
        }
        (ExcelAnswer::Number(want), Some(LiteralValue::Number(got))) => {
            let within = if *want == 0.0 {
                got == 0.0
            } else {
                ((got - want) / want).abs() <= 1e-9
            };
            assert!(within, "{context}: got {got:e}, Excel gave {want:e}");
        }
        (ExcelAnswer::Number(want), Some(LiteralValue::Date(date))) => {
            let serial = formualizer_common::date_to_serial_for(DateSystem::Excel1900, &date);
            assert_eq!(serial, *want, "{context}");
        }
        (ExcelAnswer::Number(want), Some(LiteralValue::Int(got))) => {
            assert_eq!(got as f64, *want, "{context}");
        }
        (want, got) => panic!("{context}: got {got:?}, Excel gave {want:?}"),
    }
}

/// One formula on a sheet that holds a text cell, a boolean cell, a blank
/// cell and two cells of 1e200 (A1 "x", A2 TRUE, A3 blank, B1 3, D2 and D3
/// 1e200), evaluated with the lift on or off.
fn evaluate_formula_on_reference_sheet(formula: &str, family_lift: bool) -> Option<LiteralValue> {
    let mut engine = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_lift,
            ..EvalConfig::default()
        },
    );
    engine.set_cell_value("Sheet1", 1, 1, text("x")).unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Boolean(true))
        .unwrap();
    engine.set_cell_value("Sheet1", 1, 2, number(3.0)).unwrap();
    engine
        .set_cell_value("Sheet1", 2, 4, number(1e200))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 4, number(1e200))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 10, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine.get_cell_value("Sheet1", 1, 10)
}

fn check_excel_answers(cases: &[(&str, ExcelAnswer)]) {
    for (formula, expected) in cases {
        for family_lift in [false, true] {
            assert_matches_excel(
                &format!("{formula} (lift={family_lift})"),
                evaluate_formula_on_reference_sheet(formula, family_lift),
                expected,
            );
        }
    }
}

#[test]
fn product_follows_excel_for_text_arguments_and_overflow() {
    use ExcelAnswer::{Error, Number};
    check_excel_answers(&[
        // A text that is typed in, and is not a number, is an error.
        ("=PRODUCT(\"x\",2)", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(2,\"\")", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(\"3x\",2)", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(\"TRUE\",2)", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(\"x\")", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(LEFT(\"abc\",1),2)", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(2,A1:A3,\"x\")", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(B1:B1,\"x\")", Error(ExcelErrorKind::Value)),
        // A text that is typed in and is a number counts, with its spaces.
        ("=PRODUCT(\"3\",2)", Number(6.0)),
        ("=PRODUCT(\" 3 \",2)", Number(6.0)),
        ("=PRODUCT(\"1e2\",2)", Number(200.0)),
        ("=PRODUCT(B1:B1,\"4\")", Number(12.0)),
        ("=PRODUCT(TRUE,5)", Number(5.0)),
        ("=PRODUCT(FALSE,5)", Number(0.0)),
        // Text, a boolean and a blank in a reference or an array are left out.
        ("=PRODUCT(A1,2)", Number(2.0)),
        ("=PRODUCT(A2,2)", Number(2.0)),
        ("=PRODUCT(A3,2)", Number(2.0)),
        ("=PRODUCT(A1:A3)", Number(0.0)),
        ("=PRODUCT(A1:A3,2)", Number(2.0)),
        ("=PRODUCT({\"x\",2})", Number(2.0)),
        ("=PRODUCT({TRUE,2})", Number(2.0)),
        ("=PRODUCT({\"3\",2})", Number(2.0)),
        // An argument that is left out is not a 0.
        ("=PRODUCT(,2)", Number(2.0)),
        // The first error of the arguments, in order, wins over an overflow.
        ("=PRODUCT(\"x\",#N/A)", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(#N/A,\"x\")", Error(ExcelErrorKind::Na)),
        ("=PRODUCT(1E200,1E200,\"x\")", Error(ExcelErrorKind::Value)),
        ("=PRODUCT(1E200,1E200,#N/A)", Error(ExcelErrorKind::Na)),
        // A product that is not finite is #NUM!, also when a 0 or a small
        // number follows.
        ("=PRODUCT(1E200,1E200)", Error(ExcelErrorKind::Num)),
        ("=PRODUCT(-1E200,1E200)", Error(ExcelErrorKind::Num)),
        ("=PRODUCT(1E200,1E200,0)", Error(ExcelErrorKind::Num)),
        ("=PRODUCT(1E200,1E200,1E-200)", Error(ExcelErrorKind::Num)),
        ("=PRODUCT(1E300,1E300,0,1E-300)", Error(ExcelErrorKind::Num)),
        ("=PRODUCT(D2:D3)", Error(ExcelErrorKind::Num)),
        ("=PRODUCT(D2:D3,0)", Error(ExcelErrorKind::Num)),
        ("=PRODUCT(0,D2:D3)", Number(0.0)),
        ("=PRODUCT(1E300,1E-300,1E300)", Number(1e300)),
        ("=PRODUCT(1E-200,1E-200,1E200)", Number(0.0)),
    ]);
}

#[test]
fn pmt_follows_excel_for_type_rates_and_extreme_values() {
    use ExcelAnswer::{Error, Number};
    let payment_at_type_one = -107.45277144839562;
    check_excel_answers(&[
        // Any type but 0 is 1.
        ("=PMT(0.05,12,1000,0,0.9)", Number(payment_at_type_one)),
        ("=PMT(0.05,12,1000,0,0.0001)", Number(payment_at_type_one)),
        ("=PMT(0.05,12,1000,0,-0.5)", Number(payment_at_type_one)),
        (
            "=PMT(0.05,12,1000,0,2147483648)",
            Number(payment_at_type_one),
        ),
        ("=PMT(0.05,12,1000,0,TRUE)", Number(payment_at_type_one)),
        ("=PMT(0.05,12,1000,0,0)", Number(-112.82541002081541)),
        // A rate of -1 or less is #NUM!.
        ("=PMT(-1,12,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(-1,12,0)", Error(ExcelErrorKind::Num)),
        ("=PMT(-1,12,1000,0,1)", Error(ExcelErrorKind::Num)),
        ("=PMT(-2,12,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(-100,3,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(-1.0000001,12,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(-0.9999999,12,1000)", Number(-9.999998936837372e-82)),
        // A rate beyond all growth gives its limit, the rate times the present value.
        ("=PMT(1E300,10,1000)", Number(-1e303)),
        ("=PMT(1E300,10,-1000)", Number(1e303)),
        ("=PMT(1E300,10,1000,500)", Number(-1e303)),
        ("=PMT(1E300,10,1000,-500)", Number(-1e303)),
        ("=PMT(1E300,10,1000,0,1)", Number(-1000.0)),
        ("=PMT(1E300,10,0,500)", Number(0.0)),
        ("=PMT(1E300,1,1000)", Number(-1e303)),
        ("=PMT(1E300,0.5,1000)", Number(-1e303)),
        ("=PMT(1E200,10,1000)", Number(-1e203)),
        ("=PMT(1E16,10,1000)", Number(-1e19)),
        ("=PMT(1E10,10,1000)", Number(-1e13)),
        ("=PMT(1E305,10,1000)", Number(-1e308)),
        ("=PMT(1E5,100,1E300)", Number(-1e305)),
        ("=PMT(1E5,100,1E303)", Number(-1e308)),
        ("=PMT(1,1100,1000)", Number(-1000.0)),
        ("=PMT(0.05,1E10,1000)", Number(-50.0)),
        ("=PMT(0.05,15000,1000,1E10)", Number(-50.0)),
        // A result that is not finite is #NUM!, as an nper of 0 and a growth that has no size.
        ("=PMT(1E5,100,1E304)", Error(ExcelErrorKind::Num)),
        ("=PMT(1E300,10,1E10)", Error(ExcelErrorKind::Num)),
        ("=PMT(1E300,10,1E300)", Error(ExcelErrorKind::Num)),
        ("=PMT(1E300,0,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(0,0,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(1E300,-10,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(0.05,-1E10,1000)", Error(ExcelErrorKind::Num)),
        // Growth that underflows past 1e-308 (a log of growth below -709.78) is #NUM!.
        ("=PMT(-0.5,1000,1000)", Number(-4.6663180925164143e-299)),
        ("=PMT(-0.5,1024,1000)", Number(-2.7813423231340678e-306)),
        ("=PMT(-0.5,1025,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(-0.5,5000,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(-0.99,154,1000)", Number(-9.900000000000992e-306)),
        ("=PMT(-0.99,155,1000)", Error(ExcelErrorKind::Num)),
        ("=PMT(-0.99,100,1000,100)", Number(-99.0)),
        ("=PMT(-0.99999,61,1)", Number(-9.999899997223372e-306)),
        ("=PMT(-0.99999,62,1)", Error(ExcelErrorKind::Num)),
        // Ordinary payments are unchanged.
        ("=PMT(0.05,12,1000,500)", Number(-144.23811503122312)),
        ("=PMT(0,12,1000,500,1)", Number(-125.0)),
        ("=PMT(1E-12,12,1000)", Number(-83.33333333387502)),
        ("=PMT(-0.5,12,1000)", Number(-0.1221001221001222)),
        ("=PMT(0.01,-10,1000)", Number(95.58207655117134)),
        ("=PMT(0.01,10.5,1000)", Number(-100.80054556613484)),
    ]);
}

#[test]
fn date_follows_excel_for_large_days_floors_and_month_limits() {
    use ExcelAnswer::{Error, Number};
    check_excel_answers(&[
        // A day beyond 32767 or below -32768 counts as 32767, whatever its size.
        ("=DATE(2026,1,2147483647)", Number(78789.0)),
        ("=DATE(2026,1,2147483648)", Number(78789.0)),
        ("=DATE(2026,1,4294967296)", Number(78789.0)),
        ("=DATE(2026,1,1E10)", Number(78789.0)),
        ("=DATE(2026,1,1E15)", Number(78789.0)),
        ("=DATE(2026,1,1E300)", Number(78789.0)),
        ("=DATE(2026,1,-2147483648)", Number(78789.0)),
        ("=DATE(2026,1,-1E10)", Number(78789.0)),
        ("=DATE(2026,1,100000)", Number(78789.0)),
        ("=DATE(2026,1,32768)", Number(78789.0)),
        ("=DATE(2026,1,32767.9)", Number(78789.0)),
        ("=DATE(2026,1,32766)", Number(78788.0)),
        ("=DATE(2026,1,32767)", Number(78789.0)),
        ("=DATE(2026,1,-32768)", Number(13254.0)),
        ("=DATE(2026,1,-32767)", Number(13255.0)),
        ("=DATE(2026,1,-32769)", Number(78789.0)),
        ("=DATE(2026,1,-32768.5)", Number(78789.0)),
        ("=DATE(2026,1,-32767.5)", Number(13254.0)),
        ("=DATE(2026,12,-40000)", Number(79123.0)),
        ("=DATE(0,1,2147483647)", Number(32767.0)),
        ("=DATE(1899,1,2147483647)", Number(726364.0)),
        ("=DATE(1904,1,2147483647)", Number(34228.0)),
        ("=DATE(1900,1,-40000)", Number(32767.0)),
        ("=DATE(1900,1,-32768)", Error(ExcelErrorKind::Num)),
        ("=DATE(9999,12,32767)", Error(ExcelErrorKind::Num)),
        ("=DATE(9999,1,2147483647)", Error(ExcelErrorKind::Num)),
        // Each part rounds down, a negative one away from 0.
        ("=DATE(2026,1,-0.5)", Number(46021.0)),
        ("=DATE(2026,1,-1.1)", Number(46020.0)),
        ("=DATE(2026,1,-2.9)", Number(46019.0)),
        ("=DATE(2026,-0.5,1)", Number(45962.0)),
        ("=DATE(-0.5,1,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(-0.1,1,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(0.9,1,1)", Number(1.0)),
        ("=DATE(1899.5,1,1)", Number(693598.0)),
        ("=DATE(9999.9,1,1)", Number(2958101.0)),
        ("=DATE(2026.9,1.9,1.9)", Number(46023.0)),
        // A month from -32767 to 32766 counts, any other is #NUM!.
        ("=DATE(1900,32766,1)", Number(997265.0)),
        ("=DATE(1900,32766.9,1)", Number(997265.0)),
        ("=DATE(1900,32767,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(1,32767,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(2000,32765,1)", Number(1033758.0)),
        ("=DATE(2000,32767,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(9999,-32767,1)", Number(1960745.0)),
        ("=DATE(9999,-32766.5,1)", Number(1960745.0)),
        ("=DATE(9999,-32767.5,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(9999,-32768,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(9000,-32767,1)", Number(1595867.0)),
        ("=DATE(2026,2147483647,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(2026,-2147483648,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(2026,1E300,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(2026,13,2147483647)", Number(79154.0)),
        ("=DATE(2026,-1,2147483647)", Number(78728.0)),
        // Years and the unchanged limits.
        ("=DATE(2147483648,1,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(1E300,1,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(10000,1,1)", Error(ExcelErrorKind::Num)),
        ("=DATE(9999,12,31)", Number(2958465.0)),
        ("=DATE(9999,12,32)", Error(ExcelErrorKind::Num)),
        ("=DATE(1900,1,-1)", Error(ExcelErrorKind::Num)),
        ("=DATE(1900,3,1)", Number(61.0)),
    ]);
}

/// A column of 1,000 rows with the same constant inputs, all lifted: the
/// kernel gives Excel's answer for each case of the table.
fn check_excel_answers_through_the_kernel(cases: &[(&str, Vec<f64>, ExcelAnswer)]) {
    for (formula, inputs, expected) in cases {
        let pools: Vec<Vec<LiteralValue>> = inputs.iter().map(|x| vec![number(*x)]).collect();
        let mut engine = Engine::new(TestWorkbook::new(), arrow_eval_config());
        {
            let mut ingest = engine.begin_bulk_ingest_arrow();
            ingest.add_sheet("Sheet1", pools.len(), 16);
            for _ in 0..MINIMUM_ROWS {
                let row: Vec<LiteralValue> = pools.iter().map(|pool| pool[0].clone()).collect();
                ingest.append_row("Sheet1", &row).unwrap();
            }
            ingest.finish().unwrap();
        }
        let formula_column = pools.len() as u32 + 1;
        for row in 1..=MINIMUM_ROWS as u32 {
            let cell_text = formula.replace("{r}", &row.to_string());
            engine
                .set_cell_formula("Sheet1", row, formula_column, parse(&cell_text).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        assert!(
            engine.lifted_members_for_test() * 100 >= MINIMUM_ROWS as u64 * 95,
            "{formula} {inputs:?}: the run was not lifted ({} members)",
            engine.lifted_members_for_test()
        );
        for row in [1u32, 500, MINIMUM_ROWS as u32] {
            assert_matches_excel(
                &format!("{formula} {inputs:?} row {row}"),
                engine.get_cell_value("Sheet1", row, formula_column),
                expected,
            );
        }
    }
}

#[test]
fn lift_kernels_give_excel_answers_for_corrected_product_pmt_and_date_cases() {
    use ExcelAnswer::{Error, Number};
    check_excel_answers_through_the_kernel(&[
        (
            "=PRODUCT(A{r},B{r})",
            vec![1e200, 1e200],
            Error(ExcelErrorKind::Num),
        ),
        (
            "=PRODUCT(A{r},B{r},C{r})",
            vec![1e200, 1e200, 0.0],
            Error(ExcelErrorKind::Num),
        ),
        (
            "=PRODUCT(A{r},B{r},C{r})",
            vec![1e300, 1e-300, 1e300],
            Number(1e300),
        ),
        (
            "=PRODUCT(A{r},B{r},C{r})",
            vec![1e-200, 1e-200, 1e200],
            Number(0.0),
        ),
        ("=PRODUCT(A{r},B{r})", vec![0.0, -1.0], Number(0.0)),
        (
            "=PMT(A{r},B{r},C{r},D{r},E{r})",
            vec![0.05, 12.0, 1000.0, 0.0, 0.9],
            Number(-107.45277144839562),
        ),
        (
            "=PMT(A{r},B{r},C{r},D{r},E{r})",
            vec![0.05, 12.0, 1000.0, 0.0, 2147483648.0],
            Number(-107.45277144839562),
        ),
        (
            "=PMT(A{r},B{r},C{r})",
            vec![-1.0, 12.0, 1000.0],
            Error(ExcelErrorKind::Num),
        ),
        (
            "=PMT(A{r},B{r},C{r})",
            vec![-2.0, 12.0, 1000.0],
            Error(ExcelErrorKind::Num),
        ),
        (
            "=PMT(A{r},B{r},C{r})",
            vec![1e300, 10.0, 1000.0],
            Number(-1e303),
        ),
        (
            "=PMT(A{r},B{r},C{r})",
            vec![0.05, 1e10, 1000.0],
            Number(-50.0),
        ),
        (
            "=PMT(A{r},B{r},C{r})",
            vec![-0.5, 1025.0, 1000.0],
            Error(ExcelErrorKind::Num),
        ),
        (
            "=PMT(A{r},B{r},C{r})",
            vec![-0.5, 1024.0, 1000.0],
            Number(-2.7813423231340678e-306),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![2026.0, 1.0, 2147483647.0],
            Number(78789.0),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![2026.0, 1.0, -2147483648.0],
            Number(78789.0),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![2026.0, 1.0, 1e300],
            Number(78789.0),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![2026.0, 1.0, -0.5],
            Number(46021.0),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![2026.0, -0.5, 1.0],
            Number(45962.0),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![-0.5, 1.0, 1.0],
            Error(ExcelErrorKind::Num),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![1900.0, 32766.0, 1.0],
            Number(997265.0),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![1900.0, 32767.0, 1.0],
            Error(ExcelErrorKind::Num),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![9999.0, -32767.0, 1.0],
            Number(1960745.0),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![9999.0, -32768.0, 1.0],
            Error(ExcelErrorKind::Num),
        ),
        (
            "=DATE(A{r},B{r},C{r})",
            vec![2026.0, 2147483648.0, 1.0],
            Error(ExcelErrorKind::Num),
        ),
    ]);
}
