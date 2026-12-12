//! An elementwise operator over operands whose shapes do not broadcast is
//! padded: Excel takes the larger extent on each axis, repeats a single row
//! or column, and gives `#N/A` past an operand's extent. The padded result
//! keeps uniform tails, and must give what the same operator gives on the
//! same values as plain arrays or per cell.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

/// Results spill from here, clear of every range the tests read.
const OUT: (u32, u32) = (20, 12);

/// `S!A1:C3` holds 1..9 by rows; everything else is blank.
fn engine_with_block() -> Engine<TestWorkbook> {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine.add_sheet("S").unwrap();
    for r in 0..3u32 {
        for c in 0..3u32 {
            engine
                .set_cell_value(
                    "S",
                    r + 1,
                    c + 1,
                    LiteralValue::Int(i64::from(r * 3 + c + 1)),
                )
                .unwrap();
        }
    }
    engine
}

/// The `rows` x `cols` block spilled by `formula` at [`OUT`] in a fresh engine.
fn spilled(formula: &str, (rows, cols): (usize, usize)) -> Vec<Vec<LiteralValue>> {
    let mut engine = engine_with_block();
    engine
        .set_cell_formula("S", OUT.0, OUT.1, parse(formula).unwrap())
        .unwrap();
    engine
        .evaluate_all()
        .unwrap_or_else(|e| panic!("{formula}: {e:?}"));
    (0..rows as u32)
        .map(|r| {
            (0..cols as u32)
                .map(|c| {
                    engine
                        .get_cell_value("S", OUT.0 + r, OUT.1 + c)
                        .unwrap_or(LiteralValue::Empty)
                })
                .collect()
        })
        .collect()
}

fn is_na(v: &LiteralValue) -> bool {
    matches!(v, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na)
}

/// A range over the block, the same values as an array literal (a blank is 0,
/// which every arithmetic operator reads the same way), and its shape.
/// Ranges that run past the block, or lie outside it, have a uniform tail.
const OPERANDS: &[(&str, &str, (usize, usize))] = &[
    ("A1", "1", (1, 1)),
    ("D1", "0", (1, 1)),
    ("A1:C1", "{1,2,3}", (1, 3)),
    ("A1:E1", "{1,2,3,0,0}", (1, 5)),
    ("G1:J1", "{0,0,0,0}", (1, 4)),
    ("A1:A2", "{1;4}", (2, 1)),
    ("A1:A5", "{1;4;7;0;0}", (5, 1)),
    ("B1:B4", "{2;5;8;0}", (4, 1)),
    ("G1:G4", "{0;0;0;0}", (4, 1)),
    ("A1:B2", "{1,2;4,5}", (2, 2)),
    ("A1:C3", "{1,2,3;4,5,6;7,8,9}", (3, 3)),
    ("A1:D2", "{1,2,3,0;4,5,6,0}", (2, 4)),
    ("C2:E4", "{6,0,0;9,0,0;0,0,0}", (3, 3)),
    (
        "A1:E5",
        "{1,2,3,0,0;4,5,6,0,0;7,8,9,0,0;0,0,0,0,0;0,0,0,0,0}",
        (5, 5),
    ),
];

fn padded(a: (usize, usize), b: (usize, usize)) -> (usize, usize) {
    (a.0.max(b.0), a.1.max(b.1))
}

#[test]
fn tailed_operands_match_the_same_values_as_arrays_for_every_shape_pair() {
    for &(left, left_lit, left_dims) in OPERANDS {
        for &(right, right_lit, right_dims) in OPERANDS {
            for op in ["-", "+", "*"] {
                let dims = padded(left_dims, right_dims);
                let ranges = format!("={left}{op}{right}");
                let arrays = format!("={left_lit}{op}{right_lit}");
                assert_eq!(
                    spilled(&ranges, dims),
                    spilled(&arrays, dims),
                    "{ranges} vs {arrays}"
                );
            }
        }
    }
}

/// For every operand that is not a single cell, `template` with `{}`
/// replaced by the range is #N/A everywhere, as with the array literal.
fn assert_empty_operand_is_na(template: &str) {
    for &(range, literal, dims) in OPERANDS.iter().filter(|(_, _, d)| *d != (1, 1)) {
        let formula = template.replace("{}", range);
        let got = spilled(&formula, dims);
        assert!(
            got.iter().flatten().all(is_na),
            "{formula}: expected #N/A everywhere, got {got:?}"
        );
        let as_array = template.replace("{}", literal);
        assert_eq!(got, spilled(&as_array, dims), "{formula} vs {as_array}");
    }
}

#[test]
fn an_empty_array_next_to_a_tailed_range_is_na_everywhere() {
    // A4:A is past the last used row of column A, so it resolves to no
    // cells at all, and its negation is an empty array.
    assert_eq!(
        spilled("=ROWS(-A4:A)", (1, 1)),
        vec![vec![LiteralValue::Number(0.0)]]
    );
    assert_empty_operand_is_na("=-A4:A-{}");
    assert_empty_operand_is_na("={}+-A4:A");
}

#[test]
fn an_empty_range_next_to_a_tailed_range_is_na_everywhere() {
    // The empty range itself, not negated, is #N/A everywhere as well.
    assert_empty_operand_is_na("=A4:A-{}");
    assert_empty_operand_is_na("={}*A4:A");
}

#[test]
fn an_empty_operand_next_to_a_blank_cell_keeps_reading_as_blank() {
    // A blank cell is a 1x1 range with a uniform tail. Against a value the
    // array path reads an empty array as one blank; the tailed path agrees,
    // as it did before.
    for (formula, as_value) in [("=-A4:A-D1", "=-A4:A-0"), ("=D1*-A4:A", "=0*-A4:A")] {
        let got = spilled(formula, (1, 1));
        assert_eq!(got, vec![vec![LiteralValue::Number(0.0)]], "{formula}");
        assert_eq!(got, spilled(as_value, (1, 1)), "{formula} vs {as_value}");
    }
}

#[test]
fn an_empty_operand_beside_an_open_column_is_na_on_every_row() {
    // The result has the column's 1,048,576 rows, all #N/A, held as a
    // uniform tail.
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine.add_sheet("S").unwrap();
    engine
        .set_cell_formula("S", 1, 1, parse("=SUM(--ISNA(IF(TRUE,-B:2)+B:B))").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("S", 1, 1),
        Some(LiteralValue::Number(1_048_576.0))
    );
}

/// `D!A1:C4` for [`every_operator_over_mixed_data_matches_a_per_cell_oracle`]:
/// numbers, text, a numeric string, booleans, a blank and an error cell.
fn engine_with_mixed_block() -> Engine<TestWorkbook> {
    use LiteralValue::*;
    let config = EvalConfig {
        enable_parallel: false,
        family_execution: false,
        ..EvalConfig::default()
    };
    let mut engine = Engine::new(TestWorkbook::new(), config);
    engine.add_sheet("D").unwrap();
    engine.add_sheet("O").unwrap();
    let div = Error(formualizer_common::ExcelError::new(ExcelErrorKind::Div));
    let rows = [
        [Int(1), Int(2), Text("x".into())],
        [Boolean(true), Empty, Int(3)],
        [Text("5".into()), div, Number(4.5)],
        [Int(0), Int(-1), Boolean(false)],
    ];
    for (r, row) in rows.into_iter().enumerate() {
        for (c, value) in row.into_iter().enumerate() {
            if value != Empty {
                engine
                    .set_cell_value("D", r as u32 + 1, c as u32 + 1, value)
                    .unwrap();
            }
        }
    }
    engine
}

/// How an operand reads at one position, as a formula fragment: a cell of
/// `D` (with a prefix or suffix for unary results) or a literal element.
enum Element {
    /// Top-left row and column (1-based), prefix and suffix.
    Cells(u32, u32, &'static str, &'static str),
    /// Row-major elements; a single row or column repeats.
    Literal(&'static [&'static [&'static str]]),
    /// `SEQUENCE(_, cols)`.
    Sequence(usize),
}

impl Element {
    fn at(&self, i: usize, j: usize) -> String {
        match self {
            Element::Cells(r0, c0, prefix, suffix) => {
                let col = char::from(b'A' + (*c0 as usize - 1 + j) as u8);
                format!("({prefix}D!${col}${}{suffix})", *r0 as usize + i)
            }
            Element::Literal(rows) => {
                let row = rows[if rows.len() == 1 { 0 } else { i }];
                format!("({})", row[if row.len() == 1 { 0 } else { j }])
            }
            Element::Sequence(cols) => format!("({})", i * cols + j + 1),
        }
    }
}

/// Operand text, how it reads per position, and its shape. `D!A6:A` is past
/// the last used row of column A, so it and its negation are empty. Ranges
/// that run past `D!A1:C4` or lie outside it have a uniform tail; the rest
/// are bounded ranges, unary results, arrays and single values.
fn mixed_operands() -> Vec<(&'static str, Element, (usize, usize))> {
    use Element::*;
    vec![
        ("D!A6:A", Cells(6, 1, "", ""), (0, 1)),
        ("(-D!A6:A)", Cells(6, 1, "-", ""), (0, 1)),
        ("D!A1:A10", Cells(1, 1, "", ""), (10, 1)),
        ("D!A:A", Cells(1, 1, "", ""), (1_048_576, 1)),
        ("D!A1:E1", Cells(1, 1, "", ""), (1, 5)),
        ("D!A1:D6", Cells(1, 1, "", ""), (6, 4)),
        ("D!B3:E5", Cells(3, 2, "", ""), (3, 4)),
        ("D!B:C", Cells(1, 2, "", ""), (1_048_576, 2)),
        ("D!F1:H3", Cells(1, 6, "", ""), (3, 3)),
        ("D!C2:C5", Cells(2, 3, "", ""), (4, 1)),
        ("D!A1:C1", Cells(1, 1, "", ""), (1, 3)),
        ("D!A1:C4", Cells(1, 1, "", ""), (4, 3)),
        ("D!A2:A4", Cells(2, 1, "", ""), (3, 1)),
        ("D!B2", Cells(2, 2, "", ""), (1, 1)),
        ("(-D!A1:A10)", Cells(1, 1, "-", ""), (10, 1)),
        ("(D!A1:E2%)", Cells(1, 1, "", "%"), (2, 5)),
        ("{1,2,3}", Literal(&[&["1", "2", "3"]]), (1, 3)),
        ("{1;2}", Literal(&[&["1"], &["2"]]), (2, 1)),
        (
            "{1,\"a\";TRUE,0}",
            Literal(&[&["1", "\"a\""], &["TRUE", "0"]]),
            (2, 2),
        ),
        ("7", Literal(&[&["7"]]), (1, 1)),
        ("\"t\"", Literal(&[&["\"t\""]]), (1, 1)),
        ("SEQUENCE(3,2)", Sequence(2), (3, 2)),
    ]
}

const OPERATORS: [&str; 12] = [
    "+", "-", "*", "/", "^", "&", "=", "<>", "<", ">", "<=", ">=",
];

/// An index along an axis of length `len` under Excel's padding: a single
/// row or column repeats, and a position past the extent has no value.
fn padded_axis(i: usize, len: usize) -> Option<usize> {
    if len == 1 {
        Some(0)
    } else {
        (i < len).then_some(i)
    }
}

/// The value as a comparable key: numbers by bits (so `-0` and `0` agree,
/// and `Int` and `Number` agree), everything else by its debug text.
fn key(value: Option<LiteralValue>) -> String {
    match value {
        Some(LiteralValue::Int(i)) => format!("n{}", (i as f64).to_bits()),
        Some(LiteralValue::Number(n)) => format!("n{}", (n + 0.0).to_bits()),
        Some(LiteralValue::Error(e)) => format!("e{:?}", e.kind),
        Some(LiteralValue::Empty) | None => "empty".to_string(),
        Some(other) => format!("{other:?}"),
    }
}

#[test]
fn every_operator_over_mixed_data_matches_a_per_cell_oracle() {
    // Every ordered pair of operands, with each of the 12 binary operators,
    // over text, booleans, a blank, an error and numbers. Each result's shape
    // and a sample of its positions (the first rows and columns, the last row,
    // the last column and the corner) must equal the operator applied to the
    // two cells at that position, or #N/A where an operand has no value (all
    // of an empty one). A single value against an empty operand
    // reads it as one blank instead, which
    // `an_empty_operand_next_to_a_blank_cell_keeps_reading_as_blank` covers.
    let operands = mixed_operands();
    let empty = |s: &(usize, usize)| s.0 == 0 || s.1 == 0;
    let single = |s: &(usize, usize)| *s == (1, 1);
    for (left, left_at, ls) in &operands {
        for (right, right_at, rs) in &operands {
            // Two empty operands, or an empty one and a single value.
            let (empties, singles) = (empty(ls) as u8 + empty(rs) as u8, single(ls) || single(rs));
            if empties == 2 || (empties == 1 && singles) {
                continue;
            }
            let target = (ls.0.max(rs.0), ls.1.max(rs.1));
            let mut engine = engine_with_mixed_block();
            // (what, result cell, oracle cell); oracles sit `ORACLE` columns
            // to the right of the result cell they check.
            const ORACLE: u32 = 20;
            let mut checks = Vec::new();
            let mut put = |r: u32, c: u32, f: &str| {
                let ast = parse(f).unwrap_or_else(|e| panic!("{f}: {e:?}"));
                engine.set_cell_formula("O", r, c, ast).unwrap();
            };
            for (k, op) in OPERATORS.iter().enumerate() {
                let expr = format!("{left}{op}{right}");
                let oracle = |i: usize, j: usize| match (
                    padded_axis(i, ls.0).zip(padded_axis(j, ls.1)),
                    padded_axis(i, rs.0).zip(padded_axis(j, rs.1)),
                ) {
                    (Some((a, b)), Some((c, d))) => {
                        format!("={}{op}{}", left_at.at(a, b), right_at.at(c, d))
                    }
                    _ => "=NA()".to_string(),
                };
                // Each operator gets an 8-row band of `O`.
                let top = 1 + 8 * k as u32;
                // `ROWS` of a tailed result would materialize it; dropping all
                // but the last row and column leaves 1x1 only at this shape.
                let last = format!("DROP({expr},{},{})", target.0 - 1, target.1 - 1);
                put(top, 1, &format!("=ROWS({last})*10+COLUMNS({last})"));
                // A single-value `expr` is a scalar, and `DROP` passes on a
                // scalar error, so `ROWS` / `COLUMNS` of it is that error.
                if target == (1, 1) {
                    let corner = oracle(0, 0);
                    let corner = &corner[1..];
                    put(
                        top,
                        1 + ORACLE,
                        &format!("=IF(ISERROR({corner}),{corner},11)"),
                    );
                } else {
                    put(top, 1 + ORACLE, "=11");
                }
                checks.push((format!("shape of {expr}"), (top, 1), (top, 1 + ORACLE)));
                let (hr, hc) = (target.0.min(6), target.1.min(6));
                let (last_r, last_c) = (target.0 - 1, target.1 - 1);
                // (anchor, TAKE arguments, result positions spilled from it)
                type Sample = ((u32, u32), String, Vec<(usize, usize)>);
                let samples: [Sample; 4] = [
                    ((top, 2), format!("{hr},{hc}"), {
                        (0..hr).flat_map(|i| (0..hc).map(move |j| (i, j))).collect()
                    }),
                    (
                        (top + 7, 2),
                        format!("-1,{hc}"),
                        (0..hc).map(|j| (last_r, j)).collect(),
                    ),
                    (
                        (top, 9),
                        format!("{hr},-1"),
                        (0..hr).map(|i| (i, last_c)).collect(),
                    ),
                    ((top + 7, 10), "-1,-1".to_string(), vec![(last_r, last_c)]),
                ];
                for ((r, c), take, positions) in samples {
                    put(r, c, &format!("=TAKE({expr},{take})"));
                    let (r_from, c_from) = positions[0];
                    for (i, j) in positions {
                        let at = (r + (i - r_from) as u32, c + (j - c_from) as u32);
                        put(at.0, at.1 + ORACLE, &oracle(i, j));
                        checks.push((
                            format!("{expr} at ({},{})", i + 1, j + 1),
                            at,
                            (at.0, at.1 + ORACLE),
                        ));
                    }
                }
            }
            engine
                .evaluate_all()
                .unwrap_or_else(|e| panic!("{left} ? {right}: {e:?}"));
            for (what, got, want) in checks {
                assert_eq!(
                    key(engine.get_cell_value("O", got.0, got.1)),
                    key(engine.get_cell_value("O", want.0, want.1)),
                    "{what}"
                );
            }
        }
    }
}

/// `formula` in `S!A1` of a sheet whose `X1:Z1` hold 1, 2 and 3, under an
/// array text budget.
fn single_with_text_budget(formula: &str, bytes: Option<u64>) -> LiteralValue {
    let mut config = EvalConfig::default();
    config
        .evaluation_budgets
        .scratch
        .materialized_array_text_bytes = bytes;
    let mut engine = Engine::new(TestWorkbook::new(), config);
    engine.add_sheet("S").unwrap();
    for c in 0..3u32 {
        engine
            .set_cell_value("S", 1, 24 + c, LiteralValue::Int(i64::from(c + 1)))
            .unwrap();
    }
    engine
        .set_cell_formula("S", 1, 1, parse(formula).unwrap())
        .unwrap();
    engine
        .evaluate_all()
        .unwrap_or_else(|e| panic!("{formula}: {e:?}"));
    engine
        .get_cell_value("S", 1, 1)
        .unwrap_or(LiteralValue::Empty)
}

#[test]
fn padded_results_are_charged_to_the_array_text_budget() {
    // A (1000,1) array and X1:Z2000, a range with a uniform tail below row
    // 1, do not broadcast, so the pair is padded to (2000,3). The text
    // column is about 32 MB and fits 48 MiB; the padded core joins it to
    // three columns, about 96 MB, and does not.
    let formula = r#"=SUM(LEN((REPT("x",32000)&SEQUENCE(1000))&X1:Z2000))"#;
    let refused = single_with_text_budget(formula, Some(48 << 20));
    assert!(
        matches!(&refused, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Num),
        "{formula} under 48 MiB: {refused:?}"
    );
    // Under the default 256 MiB budget it is built. Rows past 1,000 are
    // #N/A, so the sum is taken with IFERROR.
    let summed = r#"=SUM(IFERROR(LEN((REPT("x",32000)&SEQUENCE(1000))&X1:Z2000),0))"#;
    let kept = single_with_text_budget(summed, None);
    // Each of the three columns: 1,000 texts of 32,000 x's and the row
    // number (2,893 digits in all); only row 1 of X:Z adds a digit.
    let want = 3.0 * (1000.0 * 32_000.0 + 2_893.0) + 3.0;
    assert!(
        matches!(kept, LiteralValue::Number(n) if n == want),
        "{summed} under the default budget: {kept:?}, want {want}"
    );
}

#[test]
fn a_padded_result_keeps_a_uniform_tail() {
    // B1:B1048576 and C1:C3 do not broadcast, so the product is padded to
    // 1,048,576 rows. Only the first three rows differ from the rest; the
    // result holds them as its core and the #N/A below as a tail instead of
    // a dense array.
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine.add_sheet("S").unwrap();
    for r in 1..=3u32 {
        let v = i64::from(r);
        engine
            .set_cell_value("S", r, 2, LiteralValue::Int(v))
            .unwrap();
        engine
            .set_cell_value("S", r, 3, LiteralValue::Int(10 * v))
            .unwrap();
    }
    let ast = parse("=B1:B1048576*C1:C3").unwrap();
    let got = crate::interpreter::Interpreter::new(&engine, "S")
        .evaluate_ast(&ast)
        .unwrap();
    let crate::traits::CalcValue::Range(view) = got else {
        let rows = match got.into_literal() {
            LiteralValue::Array(rows) => rows.len(),
            _ => 1,
        };
        panic!("expected a range with a tail, got a dense value of {rows} rows");
    };
    assert_eq!(view.dims(), (1_048_576, 1));
    assert!(view.active_dims().0 <= 3, "core {:?}", view.active_dims());
    for (r, want) in [(0, 10.0), (1, 40.0), (2, 90.0)] {
        assert_eq!(view.get_cell(r, 0), LiteralValue::Number(want), "row {r}");
    }
    for r in [3, 1_048_575] {
        assert!(
            is_na(&view.get_cell(r, 0)),
            "row {r}: {:?}",
            view.get_cell(r, 0)
        );
    }
}
