//! Comprehensive regression tests for `#573` and `#564`:
//! - Exact 15-significant-digit decimal rounding comparator (half-away-from-zero)
//!   for comparison operators (`=`, `<>`, `<`, `<=`, `>`, `>=`) and criteria functions
//!   (`COUNTIF`, `COUNTIFS`, `SUMIF`, `SUMIFS`, `AVERAGEIF`, `AVERAGEIFS`,
//!   `MAXIFS`, `MINIFS` — both direct and `"="&` forms, scalar and Arrow/family paths).
//! - Bit-exact IEEE-754 comparison (with `-0.0 == +0.0`) for lookups, sorting,
//!   ranking, and deduplication (`MATCH`, `VLOOKUP`, `HLOOKUP`, `XLOOKUP`, `XMATCH`,
//!   `UNIQUE`, `SORT`, `SORTBY`, `RANK`, `RANK.EQ`, `RANK.AVG`).
//! - `-0.0` canonicalization (`#564`).
//! - Top-level unparenthesized `< 8` ULP cancellation snap-to-zero (`+`, `-`, `SUM`)
//!   versus parenthesized / nested expressions.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn step_ulp(mut x: f64, steps: i32) -> f64 {
    for _ in 0..steps.unsigned_abs() {
        x = if steps > 0 {
            x.next_up()
        } else {
            x.next_down()
        };
    }
    x
}

fn new_engine(family: bool) -> Engine<TestWorkbook> {
    Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_execution: family,
            family_lift: family,
            ..EvalConfig::default()
        },
    )
}

#[test]
fn issue_573_minimal_repro_and_zero_vs_min_positive() {
    for family in [false, true] {
        let mut engine = new_engine(family);
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(0.6000000000000001))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(0.0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(2.2e-308))
            .unwrap();

        let cases: [(&str, LiteralValue); 6] = [
            ("=IF(A1<=0.6,20,0)", LiteralValue::Number(20.0)),
            ("=A1=0.6", LiteralValue::Boolean(true)),
            ("=A1>0.6", LiteralValue::Boolean(false)),
            ("=A2=B2", LiteralValue::Boolean(false)),
            ("=A2<B2", LiteralValue::Boolean(true)),
            ("=COUNTIF(B2:B2,A2)", LiteralValue::Number(0.0)),
        ];
        for (i, (formula, _)) in cases.iter().enumerate() {
            engine
                .set_cell_formula("Sheet1", (i + 1) as u32, 4, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (i, (formula, expected)) in cases.iter().enumerate() {
            assert_eq!(
                engine.get_cell_value("Sheet1", (i + 1) as u32, 4),
                Some(expected.clone()),
                "family={family} formula={formula}"
            );
        }
    }
}

#[test]
fn ulp_ladder_above_one_flips_cleanly_at_22_to_23_ulp() {
    for family in [false, true] {
        let mut engine = new_engine(family);
        for k in 0..=30i32 {
            let row = (k + 1) as u32;
            let a = 1.0_f64;
            let b = step_ulp(1.0, k);
            engine
                .set_cell_value("Sheet1", row, 1, LiteralValue::Number(a))
                .unwrap();
            engine
                .set_cell_value("Sheet1", row, 2, LiteralValue::Number(b))
                .unwrap();
            engine
                .set_cell_value("Sheet1", row, 3, LiteralValue::Number(7.0))
                .unwrap();

            for (col, f) in [
                (4, format!("=A{row}=B{row}")),
                (5, format!("=A{row}<B{row}")),
                (6, format!("=A{row}>=B{row}")),
                (7, format!("=COUNTIF(B{row}:B{row},A{row})")),
                (8, format!("=SUMIF(B{row}:B{row},A{row},C{row}:C{row})")),
                (9, format!("=COUNTIF(B{row}:B{row},\"=\"&A{row})")),
                (10, format!("=SUMIFS(C{row}:C{row},B{row}:B{row},A{row})")),
                (11, format!("=MAXIFS(C{row}:C{row},B{row}:B{row},A{row})")),
                (12, format!("=MINIFS(C{row}:C{row},B{row}:B{row},A{row})")),
                (
                    13,
                    format!("=IFERROR(AVERAGEIFS(C{row}:C{row},B{row}:B{row},A{row}),-1)"),
                ),
                (
                    14,
                    format!("=COUNTIFS(B{row}:B{row},A{row},C{row}:C{row},7)"),
                ),
            ] {
                engine
                    .set_cell_formula("Sheet1", row, col, parse(&f).unwrap())
                    .unwrap();
            }
        }
        engine.evaluate_all().unwrap();

        for k in 0..=30i32 {
            let row = (k + 1) as u32;
            let expected_eq = k <= 22;
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 4),
                Some(LiteralValue::Boolean(expected_eq)),
                "eq k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 5),
                Some(LiteralValue::Boolean(!expected_eq)),
                "lt k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 6),
                Some(LiteralValue::Boolean(expected_eq)),
                "ge k={k} family={family}"
            );
            let exp_cnt = if expected_eq { 1.0 } else { 0.0 };
            let exp_sum = if expected_eq { 7.0 } else { 0.0 };
            let exp_avg = if expected_eq { 7.0 } else { -1.0 };
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 7),
                Some(LiteralValue::Number(exp_cnt)),
                "countif k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 8),
                Some(LiteralValue::Number(exp_sum)),
                "sumif k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 9),
                Some(LiteralValue::Number(exp_cnt)),
                "countif concat k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 10),
                Some(LiteralValue::Number(exp_sum)),
                "sumifs k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 11),
                Some(LiteralValue::Number(exp_sum)),
                "maxifs k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 12),
                Some(LiteralValue::Number(exp_sum)),
                "minifs k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 13),
                Some(LiteralValue::Number(exp_avg)),
                "averageifs k={k} family={family}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 14),
                Some(LiteralValue::Number(exp_cnt)),
                "countifs k={k} family={family}"
            );
        }
    }
}

#[test]
fn one_ulp_straddles_and_halfway_rounding_match_live_excel() {
    // Verified live against Microsoft Excel Web (D01d).
    let cases: [(&str, f64, f64, bool); 20] = [
        // 1-ULP straddles across magnitudes
        (
            "strad_1e-5",
            step_ulp(1.234567890123455e-5, -1),
            step_ulp(1.234567890123455e-5, 1),
            false,
        ),
        (
            "strad_1e0",
            step_ulp(1.234567890123455, -1),
            step_ulp(1.234567890123455, 1),
            false,
        ),
        (
            "strad_1e6",
            step_ulp(1.234567890123455e6, -1),
            step_ulp(1.234567890123455e6, 1),
            false,
        ),
        (
            "strad_1e14",
            step_ulp(1.234567890123455e14, -1),
            step_ulp(1.234567890123455e14, 1),
            false,
        ),
        (
            "strad_neg_1e6",
            step_ulp(-1.234567890123455e6, -1),
            step_ulp(-1.234567890123455e6, 1),
            false,
        ),
        (
            "strad_neg_1e-5",
            step_ulp(-1.234567890123455e-5, -1),
            step_ulp(-1.234567890123455e-5, 1),
            false,
        ),
        // 14-ULP inside same 15-digit bin => equal
        ("same_bin_14ulp", 1.0_f64, step_ulp(1.0_f64, 14), true),
        // Half-way 15th-significant-digit pairs (even and odd 15th digits)
        ("hw_even_1_005_lo", 1.0, step_ulp(1.0 + 5e-15, -1), true),
        ("hw_even_1_005_hi", 1.0, step_ulp(1.0 + 5e-15, 1), false),
        (
            "hw_odd_1_015_lo",
            1.00000000000001,
            step_ulp(1.000000000000015, -1),
            true,
        ),
        (
            "hw_odd_1_015_hi",
            1.00000000000001,
            step_ulp(1.000000000000015, 1),
            false,
        ),
        (
            "hw_445_lo",
            1.23456789012344,
            step_ulp(1.234567890123445, -1),
            true,
        ),
        (
            "hw_445_hi",
            1.23456789012344,
            step_ulp(1.234567890123445, 1),
            false,
        ),
        (
            "hw_455_lo",
            1.23456789012345,
            step_ulp(1.234567890123455, -1),
            true,
        ),
        (
            "hw_455_hi",
            1.23456789012345,
            step_ulp(1.234567890123455, 1),
            false,
        ),
        (
            "hw_465_lo",
            1.23456789012346,
            step_ulp(1.234567890123465, -1),
            true,
        ),
        (
            "hw_465_hi",
            1.23456789012346,
            step_ulp(1.234567890123465, 1),
            false,
        ),
        // Exact 16th-digit tie at 2^50 (15th digit '2' is even; live Excel D01d R66 = FALSE => half-away-from-zero)
        (
            "exact_tie_2p50_1ulp",
            (1u64 << 50) as f64,
            (1u64 << 50) as f64 + 0.25,
            true,
        ),
        (
            "exact_tie_2p50_4ulp",
            (1u64 << 50) as f64,
            (1u64 << 50) as f64 + 1.0,
            false,
        ),
        // 2^53 - 1 vs 2^53 (D01a C57: both round to 9.00719925474099e+15)
        (
            "2p53_m1_eq_2p53",
            9007199254740991.0,
            9007199254740992.0,
            true,
        ),
    ];

    let mut engine = new_engine(true);
    for (idx, (_, a, b, _)) in cases.iter().enumerate() {
        let r = (idx + 1) as u32;
        engine
            .set_cell_value("Sheet1", r, 1, LiteralValue::Number(*a))
            .unwrap();
        engine
            .set_cell_value("Sheet1", r, 2, LiteralValue::Number(*b))
            .unwrap();
        engine
            .set_cell_formula("Sheet1", r, 3, parse(&format!("=A{r}=B{r}")).unwrap())
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                r,
                4,
                parse(&format!("=COUNTIF(B{r}:B{r},A{r})")).unwrap(),
            )
            .unwrap();
    }
    engine.evaluate_all().unwrap();

    for (idx, (label, _, _, expected_eq)) in cases.iter().enumerate() {
        let r = (idx + 1) as u32;
        assert_eq!(
            engine.get_cell_value("Sheet1", r, 3),
            Some(LiteralValue::Boolean(*expected_eq)),
            "case={label} eq"
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", r, 4),
            Some(LiteralValue::Number(if *expected_eq { 1.0 } else { 0.0 })),
            "case={label} countif"
        );
    }
}

#[test]
fn lookups_sort_unique_and_rank_are_bit_exact() {
    let mut engine = new_engine(true);
    let a = 1.0_f64;
    let b = step_ulp(1.0, 1);
    let c = step_ulp(1.0, 5);

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(a))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(b))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 1, LiteralValue::Number(c))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Text("first".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Text("second".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 2, LiteralValue::Text("third".into()))
        .unwrap();

    let formulas: [(&str, LiteralValue); 13] = [
        // Exact lookups fail on 1-ULP difference (A1=1.0 vs A2=1.0+1ulp)
        (
            "=MATCH(A1,A2:A2,0)",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Na)),
        ),
        (
            "=VLOOKUP(A1,A2:B2,2,FALSE)",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Na)),
        ),
        (
            "=HLOOKUP(A1,A2:A2,1,FALSE)",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Na)),
        ),
        (
            "=XLOOKUP(A1,A2:A2,B2:B2,-999,0)",
            LiteralValue::Number(-999.0),
        ),
        (
            "=XMATCH(A1,A2:A2,0)",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Na)),
        ),
        // Approximate lookups also use bit-exact ordering
        (
            "=MATCH(A1,A2:A2,1)",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Na)),
        ),
        (
            "=VLOOKUP(A1,A2:B2,2,TRUE)",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Na)),
        ),
        (
            "=XLOOKUP(A1,A2:A2,B2:B2,-999,-1)",
            LiteralValue::Number(-999.0),
        ),
        // UNIQUE keeps all 3 distinct doubles
        ("=ROWS(UNIQUE(A1:A3))", LiteralValue::Number(3.0)),
        // SORT distinguishes 1-ULP ordering
        (
            "=INDEX(SORT(A1:B3,1,-1),1,2)",
            LiteralValue::Text("third".into()),
        ),
        (
            "=INDEX(SORT(A1:B3,1,1),1,2)",
            LiteralValue::Text("first".into()),
        ),
        // RANK.EQ / RANK.AVG are bit-exact
        ("=RANK.EQ(A2,A1:A3,1)", LiteralValue::Number(2.0)),
        ("=RANK.AVG(A2,A1:A3,1)", LiteralValue::Number(2.0)),
    ];

    for (i, (f, _)) in formulas.iter().enumerate() {
        engine
            .set_cell_formula("Sheet1", (i + 1) as u32, 4, parse(f).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    for (i, (f, expected)) in formulas.iter().enumerate() {
        assert_eq!(
            engine.get_cell_value("Sheet1", (i + 1) as u32, 4),
            Some(expected.clone()),
            "formula={f}"
        );
    }
}

#[test]
fn issue_564_negative_zero_canonicalization_in_criteria_lookup_and_arithmetic() {
    for family in [false, true] {
        let mut engine = new_engine(family);
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(-0.0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(0.0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 3, 1, LiteralValue::Number(5.0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 4, 1, LiteralValue::Number(-5.0))
            .unwrap();

        let cases: [(&str, LiteralValue); 15] = [
            ("=COUNTIF(A1:A2,0)", LiteralValue::Number(2.0)),
            ("=COUNTIFS(A1:A2,\"=0\")", LiteralValue::Number(2.0)),
            ("=COUNTIFS(A1:A2,\"<>0\")", LiteralValue::Number(0.0)),
            ("=COUNTIFS(A1:A2,\">0\")", LiteralValue::Number(0.0)),
            ("=COUNTIFS(A1:A2,\"<0\")", LiteralValue::Number(0.0)),
            ("=COUNTIFS(A1:A2,\">=0\")", LiteralValue::Number(2.0)),
            ("=COUNTIFS(A1:A4,\"<>0\")", LiteralValue::Number(2.0)),
            ("=SUMIFS(A3:A4,A1:A2,\"<>0\")", LiteralValue::Number(0.0)),
            ("=SUMIF(A1:A2,0,A3:A4)", LiteralValue::Number(0.0)),
            ("=A1=0", LiteralValue::Boolean(true)),
            ("=MATCH(0,A1:A2,0)", LiteralValue::Number(1.0)),
            ("=ROWS(UNIQUE(A1:A2))", LiteralValue::Number(1.0)),
            ("=-0", LiteralValue::Number(0.0)),
            ("=-1*0", LiteralValue::Number(0.0)),
            (
                "=ATAN2(-1,-1*0)",
                LiteralValue::Number(std::f64::consts::PI),
            ),
        ];

        for (i, (f, _)) in cases.iter().enumerate() {
            engine
                .set_cell_formula("Sheet1", (i + 1) as u32, 3, parse(f).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (i, (f, expected)) in cases.iter().enumerate() {
            let got = engine.get_cell_value("Sheet1", (i + 1) as u32, 3);
            assert_eq!(got, Some(expected.clone()), "family={family} formula={f}");
            // Verify arithmetic `-0` and `-1*0` produce +0.0 bits, not -0.0.
            if matches!(*f, "=-0" | "=-1*0")
                && let Some(LiteralValue::Number(n)) = got
            {
                assert_eq!(n.to_bits(), 0.0_f64.to_bits(), "positive zero bits for {f}");
            }
        }
    }
}

#[test]
fn top_level_unparenthesized_snap_to_zero_across_magnitudes_and_families() {
    for family in [false, true] {
        let mut engine = new_engine(family);
        let mut row = 1u32;
        let mut rows_meta: Vec<(u32, &'static str, i32, f64, f64)> = Vec::new();

        for (label, base) in [
            ("1e-6", 1e-6_f64),
            ("1.0", 1.0_f64),
            ("1e6", 1e6_f64),
            ("2^50", (1u64 << 50) as f64),
        ] {
            for k in [1, 4, 7, 8, 12, 15] {
                let b = base;
                let c = step_ulp(base, k);
                engine
                    .set_cell_value("Sheet1", row, 2, LiteralValue::Number(b))
                    .unwrap();
                engine
                    .set_cell_value("Sheet1", row, 3, LiteralValue::Number(c))
                    .unwrap();
                // Column D: =C-B (snaps for k<=7)
                engine
                    .set_cell_formula("Sheet1", row, 4, parse(&format!("=C{row}-B{row}")).unwrap())
                    .unwrap();
                // Column E: =C+(-B) (snaps for k<=7)
                engine
                    .set_cell_formula(
                        "Sheet1",
                        row,
                        5,
                        parse(&format!("=C{row}+(-B{row})")).unwrap(),
                    )
                    .unwrap();
                // Column F: =SUM(C,-B) (snaps for k<=7)
                engine
                    .set_cell_formula(
                        "Sheet1",
                        row,
                        6,
                        parse(&format!("=SUM(C{row},-B{row})")).unwrap(),
                    )
                    .unwrap();
                // Column G: =(C-B) (parenthesized -> NEVER snaps)
                engine
                    .set_cell_formula(
                        "Sheet1",
                        row,
                        7,
                        parse(&format!("=(C{row}-B{row})")).unwrap(),
                    )
                    .unwrap();
                // Column H: =C-B+0 (further arithmetic -> NEVER snaps)
                engine
                    .set_cell_formula(
                        "Sheet1",
                        row,
                        8,
                        parse(&format!("=C{row}-B{row}+0")).unwrap(),
                    )
                    .unwrap();
                // Column I: =(C-B)*2^52 (scaled -> NEVER snaps)
                engine
                    .set_cell_formula(
                        "Sheet1",
                        row,
                        9,
                        parse(&format!("=(C{row}-B{row})*2^52")).unwrap(),
                    )
                    .unwrap();
                // Column J: =(SUM(C,-B)) (parenthesized SUM -> NEVER snaps)
                engine
                    .set_cell_formula(
                        "Sheet1",
                        row,
                        10,
                        parse(&format!("=(SUM(C{row},-B{row}))")).unwrap(),
                    )
                    .unwrap();

                rows_meta.push((row, label, k, b, c));
                row += 1;
            }
        }

        // Classic Excel floating-point cancellation cases (D01a)
        let extra_row = row + 2;
        engine
            .set_cell_formula("Sheet1", extra_row, 1, parse("=(0.1+0.2)-0.3").unwrap())
            .unwrap();
        engine
            .set_cell_formula("Sheet1", extra_row, 2, parse("=((0.1+0.2)-0.3)").unwrap())
            .unwrap();
        engine
            .set_cell_formula("Sheet1", extra_row, 3, parse("=0.5-0.4-0.1").unwrap())
            .unwrap();
        engine
            .set_cell_formula("Sheet1", extra_row, 4, parse("=(0.5-0.4-0.1)").unwrap())
            .unwrap();

        engine.evaluate_all().unwrap();

        for (r, label, k, b, c) in rows_meta {
            let exact_diff = c - b;
            let expected_snapped = if k < 8 { 0.0 } else { exact_diff };
            assert_eq!(
                engine.get_cell_value("Sheet1", r, 4),
                Some(LiteralValue::Number(expected_snapped)),
                "sub_raw family={family} {label} k={k}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", r, 5),
                Some(LiteralValue::Number(expected_snapped)),
                "add_neg family={family} {label} k={k}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", r, 6),
                Some(LiteralValue::Number(expected_snapped)),
                "sum_neg family={family} {label} k={k}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", r, 7),
                Some(LiteralValue::Number(exact_diff)),
                "sub_paren family={family} {label} k={k}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", r, 8),
                Some(LiteralValue::Number(exact_diff)),
                "sub_plus0 family={family} {label} k={k}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", r, 9),
                Some(LiteralValue::Number(exact_diff * (1u64 << 52) as f64)),
                "scaled_diff family={family} {label} k={k}"
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", r, 10),
                Some(LiteralValue::Number(exact_diff)),
                "sum_paren family={family} {label} k={k}"
            );
        }

        assert_eq!(
            engine.get_cell_value("Sheet1", extra_row, 1),
            Some(LiteralValue::Number(0.0)),
            "(0.1+0.2)-0.3 snaps"
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", extra_row, 2),
            Some(LiteralValue::Number((0.1_f64 + 0.2_f64) - 0.3_f64)),
            "((0.1+0.2)-0.3) does not snap"
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", extra_row, 3),
            Some(LiteralValue::Number(0.0)),
            "0.5-0.4-0.1 snaps"
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", extra_row, 4),
            Some(LiteralValue::Number((0.5_f64 - 0.4_f64) - 0.1_f64)),
            "(0.5-0.4-0.1) does not snap"
        );
    }
}
