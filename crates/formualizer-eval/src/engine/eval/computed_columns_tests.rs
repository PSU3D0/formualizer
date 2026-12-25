//! `SUMIFS` and its siblings over `INDEX(<columns>,0,<column>)`: the shared index gives the results of
//! a calculation of each cell alone, bit for bit, and it is taken where the column is one value.

use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;
use proptest::prelude::*;

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;

type TestEngine = Engine<TestWorkbook>;

const MODEL: &str = "Model";
const DATA: &str = "Data";
const FIRST: u32 = 10;
const MEMBERS: u32 = 40;
/// The plan can leave one formula of a filled column to a calculation of its own.
const TAKEN: u64 = MEMBERS as u64 - 1;
const DATA_ROWS: u32 = 90;

#[derive(Clone, Debug)]
enum Step {
    Set(&'static str, u32, u32, LiteralValue),
    InsertRows(&'static str, u32, u32),
    DeleteRows(&'static str, u32, u32),
    InsertColumns(&'static str, u32, u32),
}

fn number(value: f64) -> LiteralValue {
    LiteralValue::Number(value)
}

fn text(value: &str) -> LiteralValue {
    LiteralValue::Text(value.into())
}

fn error(kind: ExcelErrorKind) -> LiteralValue {
    LiteralValue::Error(ExcelError::new(kind))
}

/// Row 1 has the headers `H1`.. of the columns. Columns: 1 names in mixed case with blanks, 2 one
/// label, 3 months, 4 numbers with an error, 5 numbers, 6 numbers only in the first 30 rows,
/// 7 numbers, numeric texts, dates in text, logicals and blanks, 8 empty below its header.
fn fact(row: u32, column: u32) -> LiteralValue {
    if row == 1 {
        return text(&format!("H{column}"));
    }
    match column {
        1 => match row % 6 {
            0 => LiteralValue::Empty,
            1 => text("North"),
            2 => text("north"),
            3 => text("So*th"),
            4 => text("South"),
            _ => text("West"),
        },
        2 => text("Base"),
        3 => number(f64::from(row % 8)),
        4 if row == 77 => error(ExcelErrorKind::Na),
        4 => number(f64::from(row) * 0.1),
        5 => number(f64::from(row * 7 % 31) * 1.37),
        6 if row <= 30 => number(f64::from(row) * 0.3),
        7 => match row % 7 {
            0 => text("5"),
            1 => number(5.0),
            2 => LiteralValue::Boolean(true),
            3 => LiteralValue::Empty,
            4 => text("10/26/1999"),
            5 => text(""),
            _ => number(-0.0),
        },
        _ => LiteralValue::Empty,
    }
}

/// Model: B1 to B4 are columns of the data, B5 a label. Column A has a criterion for each member.
fn open(formulas: &[String], criteria: &[LiteralValue], config: EvalConfig) -> TestEngine {
    let mut engine = Engine::new(TestWorkbook::new(), config);
    engine.add_sheet(MODEL).unwrap();
    engine.add_sheet(DATA).unwrap();
    for row in 1..=DATA_ROWS {
        for column in 1..=8 {
            let value = fact(row, column);
            if value != LiteralValue::Empty {
                engine.set_cell_value(DATA, row, column, value).unwrap();
            }
        }
    }
    let inputs = [
        number(5.0),
        number(1.0),
        number(3.0),
        text("H5"),
        text("Base"),
    ];
    for (row, value) in (1..).zip(inputs) {
        engine.set_cell_value(MODEL, row, 2, value).unwrap();
    }
    for member in 0..MEMBERS {
        let row = FIRST + member;
        let criterion = criteria[member as usize % criteria.len()].clone();
        engine.set_cell_value(MODEL, row, 1, criterion).unwrap();
        for (column, formula) in (4..).zip(formulas) {
            let formula = formula
                .replace("{r}", &row.to_string())
                .replace("{k}", &(member % 3 + 3).to_string());
            engine
                .set_cell_formula(MODEL, row, column, parse(&formula).unwrap())
                .unwrap();
        }
    }
    engine
}

fn apply(engine: &mut TestEngine, step: &Step) {
    match step.clone() {
        Step::Set(sheet, row, column, value) => {
            engine.set_cell_value(sheet, row, column, value).unwrap()
        }
        Step::InsertRows(sheet, before, count) => {
            engine.insert_rows(sheet, before, count).unwrap();
        }
        Step::DeleteRows(sheet, start, count) => {
            engine.delete_rows(sheet, start, count).unwrap();
        }
        Step::InsertColumns(sheet, before, count) => {
            engine.insert_columns(sheet, before, count).unwrap();
        }
    }
}

fn seen(engine: &TestEngine, width: u32) -> Vec<String> {
    (1..=FIRST + MEMBERS + 5)
        .flat_map(|row| (4..4 + width).map(move |column| (row, column)))
        .map(
            |(row, column)| match engine.get_cell_value(MODEL, row, column) {
                Some(LiteralValue::Number(value)) => format!("{:016x}", value.to_bits()),
                Some(LiteralValue::Error(error)) => format!("{:?}", error.kind),
                other => format!("{other:?}"),
            },
        )
        .collect()
}

fn taken(engine: &TestEngine) -> u64 {
    engine.criteria_kernel_members_for_test() + engine.criteria_bound_calls_for_test()
}

/// The members that the index answered, at each calculation: the first one and one for each step.
/// Every calculation gives the results of a calculation of each cell alone.
fn agree(formulas: &[&str], criteria: &[LiteralValue], steps: &[Step]) -> Vec<u64> {
    let formulas: Vec<String> = formulas.iter().map(|formula| formula.to_string()).collect();
    let run = |family_execution, enable_parallel| {
        let config = EvalConfig {
            family_execution,
            enable_parallel,
            ..EvalConfig::default()
        };
        let mut engine = open(&formulas, criteria, config);
        engine.evaluate_all().unwrap();
        let mut counts = vec![taken(&engine)];
        let mut results = vec![seen(&engine, formulas.len() as u32)];
        for step in steps {
            let before = taken(&engine);
            apply(&mut engine, step);
            engine.evaluate_all().unwrap();
            counts.push(taken(&engine) - before);
            results.push(seen(&engine, formulas.len() as u32));
        }
        (results, counts)
    };
    let (alone, none) = run(false, false);
    assert!(none.iter().all(|&count| count == 0));
    let (parallel, _) = run(true, true);
    let (indexed, counts) = run(true, false);
    for (at, expected) in alone.iter().enumerate() {
        assert_eq!(
            &indexed[at], expected,
            "calculation {at} of {formulas:?} {steps:?}"
        );
        assert_eq!(
            &parallel[at], expected,
            "parallel, calculation {at} of {formulas:?} {steps:?}"
        );
    }
    counts
}

fn names() -> Vec<LiteralValue> {
    ["north", "South", "West", "none"].map(text).to_vec()
}

fn months() -> Vec<LiteralValue> {
    (0..9).map(|month| number(f64::from(month))).collect()
}

const SUM: &str = "=SUMIFS(INDEX(Data!$A:$XFD,0,$B$1),INDEX(Data!$A:$XFD,0,$B$2),$A{r})";

#[test]
fn a_calculated_column_takes_the_index() {
    for formula in [
        SUM,
        "=IFERROR(SUMIFS(INDEX(Data!$A:$XFD,0,$B$1),INDEX(Data!$A:$XFD,0,$B$2),$A{r}),0)",
        "=SUMIFS(INDEX(Data!$A:$XFD,0,MATCH($B$4,Data!$1:$1,0)),INDEX(Data!$A:$XFD,0,MATCH(\"H1\",Data!$1:$1,0)),$A{r})",
        "=SUMIFS(INDEX(Data!A:H,0,$B$1),INDEX(Data!A:H,0,$B$2),$A{r},INDEX(Data!A:H,0,$B$3),\">2\")",
        "=SUMIFS(INDEX(Data!$A$2:$H$90,0,$B$1),INDEX(Data!$B$2:$H$90,0,$B$3+1),\">1\",INDEX(Data!$A$2:$H$90,0,1),$A{r})",
        "=SUMIFS(INDEX(Data!$A$1:$XFD$1048576,0,$B$1),INDEX(Data!$1:$1048576,0,$B$2),$A{r})",
        "=SUMIFS(Data!$E:$E,INDEX(Data!$A:$XFD,0,$B$2),$A{r})",
        "=SUMIFS(INDEX(Data!$A:$XFD,0,$B$1),Data!$C:$C,$A{r})*2+1",
        "=COUNTIFS(INDEX(Data!$A:$XFD,0,$B$2),$A{r},INDEX(Data!$A:$XFD,0,2),$B$5)",
        "=AVERAGEIFS(INDEX(Data!$A:$XFD,0,$B$1),INDEX(Data!$A:$XFD,0,$B$2),$A{r})",
    ] {
        let counts = agree(&[formula], &names(), &[]);
        assert!(counts[0] >= TAKEN, "{formula}: {counts:?}");
    }
}

#[test]
fn other_forms_keep_the_usual_path() {
    for formula in [
        // Another row than 0, also a calculated 0.
        "=SUMIFS(INDEX(Data!$A:$XFD,2,$B$1),INDEX(Data!$A:$XFD,2,$B$2),$A{r})",
        "=SUMIFS(INDEX(Data!$A:$XFD,$C$1,$B$1),INDEX(Data!$A:$XFD,$C$1,$B$2),$A{r})",
        // The column is another one in each row of the family.
        "=SUMIFS(INDEX(Data!$A:$XFD,0,MOD(ROW(),3)+3),INDEX(Data!$A:$XFD,0,$B$2),$A{r})",
        "=SUMIFS(INDEX(Data!$A:$XFD,0,LEN($A{r})),INDEX(Data!$A:$XFD,0,$B$2),$A{r})",
        "=SUMIFS(INDEX(Data!$A:$XFD,0,$B$1+0*RAND()),INDEX(Data!$A:$XFD,0,$B$2),$A{r})",
        // The range is another one in each row of the family.
        "=SUMIFS(INDEX(Data!$A{r}:$H99,0,$B$1),INDEX(Data!$A{r}:$H99,0,$B$2),$A{r})",
        // A row, all columns, and an area.
        "=SUMIFS(INDEX(Data!$A:$XFD,3,0),INDEX(Data!$A:$XFD,4,0),$A{r})",
        "=SUMIFS(INDEX(Data!$A:$H,0,0),INDEX(Data!$A:$H,0,0),$A{r})",
        "=SUMIFS(INDEX((Data!$A:$B,Data!$D:$F),0,1,2),INDEX(Data!$A:$XFD,0,$B$2),$A{r})",
        "=SUMIFS(OFFSET(Data!$A:$A,0,$B$1-1),INDEX(Data!$A:$XFD,0,$B$2),$A{r})",
        // The size of the summed range follows the criteria range, so the cells it reads are recorded.
        "=SUMIF(INDEX(Data!$A:$XFD,0,$B$2),$A{r},INDEX(Data!$A:$XFD,0,$B$1))",
        // Ranges of different heights are `#VALUE!`.
        "=SUMIFS(INDEX(Data!$A$2:$H$90,0,$B$1),INDEX(Data!$A$2:$H$60,0,$B$2),$A{r})",
    ] {
        assert_eq!(agree(&[formula], &names(), &[]), [0], "{formula}");
    }
}

/// The members of a run of `members` formulas that the index answered.
fn count(members: u32, criteria: &[LiteralValue], formula: &str) -> u64 {
    let config = EvalConfig {
        enable_parallel: false,
        ..EvalConfig::default()
    };
    let mut engine = open(&[], criteria, config);
    for (row, criterion) in (FIRST..FIRST + members).zip(criteria.iter().cycle()) {
        let criterion = criterion.clone();
        engine.set_cell_value(MODEL, row, 1, criterion).unwrap();
        let formula = parse(formula.replace("{r}", &row.to_string())).unwrap();
        engine.set_cell_formula(MODEL, row, 4, formula).unwrap();
    }
    engine.evaluate_all().unwrap();
    taken(&engine)
}

/// An index for each of many short runs costs more than it saves.
#[test]
fn a_short_run_keeps_the_usual_path() {
    for formula in [SUM, &SUM.replacen('=', "=1+", 1)] {
        assert_eq!(count(super::MIN_RUN - 1, &names(), formula), 0, "{formula}");
        assert!(
            count(2 * super::MIN_RUN, &names(), formula) > 0,
            "{formula}"
        );
    }
    // The rule is not for columns that the formula names.
    let written = "=SUMIFS(Data!$E$2:$E$80,Data!$A$2:$A$80,$A{r})";
    assert!(count(super::MIN_RUN - 1, &names(), written) > 0);
}

/// The limit is higher where every criterion is a comparison.
#[test]
fn a_short_run_of_comparisons_keeps_the_usual_path() {
    let range = "INDEX(Data!$A:$XFD,0,$B$3)";
    let sum = "=SUMIFS(INDEX(Data!$A:$XFD,0,$B$1)";
    for criterion in [">", "<", ">=", "<=", "<>"] {
        for formula in [
            format!("{sum},{range},\"{criterion}\"&$A{{r}})"),
            format!("{sum},{range},\"{criterion}\"&$A{{r}},{range},\"<7\")"),
        ] {
            let below = count(super::MIN_COMPARISON_RUN - 1, &months(), &formula);
            assert_eq!(below, 0, "{formula}");
            let above = count(2 * super::MIN_COMPARISON_RUN, &months(), &formula);
            assert!(above > 0, "{formula}");
        }
    }
    for formula in [
        // One criterion is an equality.
        format!("{sum},{range},\">\"&$A{{r}},INDEX(Data!$A:$XFD,0,$B$2),$A{{r}})"),
        format!("{sum},{range},\"=\"&$A{{r}})"),
        // The rule is not for columns that the formula names.
        "=SUMIFS(Data!$E$2:$E$80,Data!$C$2:$C$80,\">\"&$A{r})".to_string(),
    ] {
        assert!(
            count(2 * super::MIN_RUN, &months(), &formula) > 0,
            "{formula}"
        );
    }
}

/// Members with a column number of their own as a literal are one family with a literal slot.
#[test]
fn a_literal_column_of_its_own_is_not_taken_from_another_member() {
    for formula in [
        "=SUMIFS(INDEX(Data!$A:$XFD,0,{k}),INDEX(Data!$A:$XFD,0,1),$A{r})",
        "=IFERROR(SUMIFS(INDEX(Data!$A:$XFD,0,4),INDEX(Data!$A:$XFD,0,{k}),\">\"&{k}),0)",
        "=SUMIFS(INDEX(Data!$A:$XFD,0,$B$1),INDEX(Data!$A:$XFD,0,3),{k})",
    ] {
        agree(
            &[formula],
            &names(),
            &[Step::Set(DATA, 9, 5, number(1000.5))],
        );
    }
}

#[test]
fn the_column_changes_between_two_calculations() {
    let columns = [
        (number(4.0), true),
        (number(6.0), true),
        (number(2.7), true),
        (LiteralValue::Boolean(true), true),
        (text("4"), true),
        (error(ExcelErrorKind::Div), false),
        (number(0.0), false),
        (LiteralValue::Empty, false),
        (text("x"), false),
        (number(0.4), false),
        (number(-1.0), false),
        (number(16385.0), false),
        (number(8.0), true),
        (number(5.0), true),
    ];
    let wrapped =
        "=IFERROR(SUMIFS(INDEX(Data!$A:$XFD,0,$B$1),INDEX(Data!$A:$XFD,0,$B$2),$A{r}),-7)";
    let counted = "=COUNTIFS(INDEX(Data!$A:$XFD,0,$B$2),$A{r},INDEX(Data!$A:$XFD,0,2),$B$5)";
    for (place, formula) in [(1, SUM), (1, wrapped), (2, SUM), (2, wrapped), (2, counted)] {
        let steps: Vec<Step> = columns
            .iter()
            .map(|(column, _)| Step::Set(MODEL, place, 2, column.clone()))
            .collect();
        let counts = agree(&[formula], &names(), &steps);
        for ((column, expected), count) in columns.iter().zip(&counts[1..]) {
            assert_eq!(
                *count >= TAKEN,
                *expected,
                "{formula} with {column:?} in B{place}"
            );
            assert!(
                *expected || *count == 0,
                "{formula} with {column:?} in B{place}"
            );
        }
    }
}

/// A range where the column number is expected is an array, or the cell in the member's own row.
#[test]
fn a_column_read_from_a_range_gives_the_usual_results() {
    let steps: Vec<Step> = (0..MEMBERS)
        .step_by(3)
        .map(|member| Step::Set(MODEL, FIRST + member, 2, number(f64::from(member % 2 + 4))))
        .collect();
    for column in [
        "$B$10:$B$49",
        "ABS($B$10:$B$49)",
        "+$B$10:$B$49",
        "$B$10:$B$10",
        "@$B$10:$B$49",
        // A call that gives a range, of which `@` takes the cell in the member's own row.
        "@INDEX($B$1:$B$49,0)",
        "ABS(@INDEX($B$1:$B$49,0))",
        "MATCH(@INDEX($B$1:$B$49,0),Data!$C$1:$C$90,0)",
        "ABS(INDEX($B$1:$B$49,0))",
        "INDEX($B$1:$B$49,0)+0",
        "-(-INDEX($B$1:$B$49,0))",
    ] {
        let formula = format!(
            "=IFERROR(SUMIFS(INDEX(Data!$A:$XFD,0,{column}),INDEX(Data!$A:$XFD,0,1),$A{{r}}),-1)"
        );
        agree(&[&formula], &names(), &steps);
        agree(
            &[&formula.replace("=IFERROR(", "=").replace(",-1)", "")],
            &names(),
            &steps,
        );
    }
}

/// `INDEX` cuts a range that is open at one end to the filled rows, and the usual path does not.
#[test]
fn a_range_open_at_one_end_gives_the_usual_results() {
    let steps = [
        Step::Set(DATA, 60, 1, LiteralValue::Empty),
        Step::Set(DATA, 120, 5, number(4.0)),
        // The criteria column is the longest one now, so only its height is that of the sheet.
        Step::Set(DATA, 130, 1, text("north")),
    ];
    for formula in [
        "=COUNTIFS(INDEX(Data!$A$2:$H,0,1),\"<>\"&$A{r})",
        "=COUNTIFS(INDEX(Data!$A$2:$H$1048576,0,1),\"<>\"&$A{r})",
        "=COUNTIFS(INDEX(Data!$A$1:$H,0,1),\"<>\"&$A{r})",
        "=COUNTIFS(INDEX(Data!$A$1:$H$1048576,0,1),\"<>\"&$A{r})",
        "=COUNTIFS(INDEX(Data!$A$1:$H,0,1),$A{r},Data!$F:$F,\"<>1\")",
        "=COUNTIFS(INDEX(Data!$A:$H,0,1),$A{r},Data!$F$1:$F,\"<>1\")",
        "=SUMIFS(INDEX(Data!$A$1:$H,0,5),Data!$A$1:$A,$A{r})",
        "=SUMIFS(INDEX(Data!$A$1:$H,0,5),INDEX(Data!$A:$H,0,1),$A{r})",
        "=SUMIFS(INDEX(Data!$A$1:$H$1048576,0,5),INDEX(Data!$A:$H,0,1),$A{r})",
        "=SUMIFS(Data!$E$1:$E,INDEX(Data!$A:$H,0,1),$A{r})",
        "=COUNTIFS(INDEX(Data!$A$2:$H,0,1),$A{r},INDEX(Data!$A$2:$H,0,6),\"<>1\")",
        "=SUMIFS(INDEX(Data!$A$2:$H,0,5),Data!$A$2:$A,$A{r})",
        "=SUMIFS(INDEX(Data!$A$2:$H,0,6),INDEX(Data!$A$2:$H,0,1),$A{r})",
        "=SUMIFS(Data!$E$2:$E,INDEX(Data!$A$2:$H,0,1),$A{r})",
        "=COUNTIFS(INDEX(Data!$A:$H,0,1),\"<>\"&$A{r},Data!$E:$E,\"<>x\")",
    ] {
        agree(&[formula], &names(), &steps);
        agree(&[&formula.replacen('=', "=1*", 1)], &names(), &steps);
    }
}

/// `SUMIF` with two inputs and `COUNTIF` sum and count the criteria range itself.
#[test]
fn single_criterion_forms_over_one_range_take_the_index() {
    let steps = [
        Step::Set(DATA, 40, 3, number(7.0)),
        Step::Set(MODEL, 3, 2, number(5.0)),
    ];
    for formula in [
        "=SUMIF(INDEX(Data!$A:$XFD,0,$B$3),\">\"&$A{r})",
        "=AVERAGEIF(INDEX(Data!$A:$XFD,0,$B$3),\">\"&$A{r})",
        "=COUNTIF(INDEX(Data!$A:$XFD,0,$B$3),\">\"&$A{r})",
    ] {
        agree(&[formula], &months()[..5], &steps);
        let long = count(2 * super::MIN_COMPARISON_RUN, &months(), formula);
        assert!(long > 0, "{formula}");
    }
    agree(
        &["=COUNTIF(INDEX(Data!$A:$XFD,0,1),$A{r})"],
        &names(),
        &steps,
    );
}

/// The position is the result of another formula, on the sheet of the model or of the data.
#[test]
fn a_position_that_is_a_formula_is_followed() {
    let run = |family_execution| {
        let mut engine = open(
            &[
                "=SUMIFS(INDEX(Data!$A:$XFD,0,$C$1),INDEX(Data!$A:$XFD,0,1),$A{r})".into(),
                "=SUMIFS(INDEX(Data!$A:$H,0,Data!$K$1),INDEX(Data!$A:$H,0,1),$A{r})".into(),
            ],
            &names(),
            EvalConfig {
                family_execution,
                enable_parallel: false,
                ..EvalConfig::default()
            },
        );
        for (sheet, column) in [(MODEL, 3), (DATA, 11)] {
            let formula = parse("=Model!$B$1-Data!$J$1").unwrap();
            engine.set_cell_formula(sheet, 1, column, formula).unwrap();
        }
        engine.evaluate_all().unwrap();
        let mut results = vec![seen(&engine, 2)];
        for step in [
            Step::Set(DATA, 1, 10, number(1.0)),
            Step::Set(MODEL, 1, 2, number(7.0)),
            Step::Set(DATA, 12, 6, number(99.5)),
        ] {
            apply(&mut engine, &step);
            engine.evaluate_all().unwrap();
            results.push(seen(&engine, 2));
        }
        (results, taken(&engine))
    };
    let ((indexed, count), (alone, _)) = (run(true), run(false));
    assert_eq!(indexed, alone);
    assert!(count >= 2 * TAKEN, "{count}");
}

/// A column to the right of every written cell has no stored rows.
#[test]
fn a_column_right_of_the_data_gives_the_usual_results() {
    let steps = [
        Step::Set(MODEL, 1, 2, number(200.0)),
        Step::Set(MODEL, 2, 2, number(200.0)),
        Step::Set(DATA, 20, 200, number(3.0)),
        Step::Set(DATA, 2000, 200, number(4.0)),
    ];
    agree(&[SUM], &names(), &steps);
}

#[test]
fn criteria_of_every_kind_match_the_same_cells() {
    let criteria = [
        text("n*h"),
        text("So~*th"),
        text("?est"),
        text("<>West"),
        text("<>"),
        text(""),
        text("="),
        text("5"),
        text("<>5"),
        text("36459"),
        text(">=5"),
        number(5.0),
        number(0.0),
        LiteralValue::Boolean(true),
        LiteralValue::Empty,
        error(ExcelErrorKind::Na),
    ];
    for function in ["SUMIFS", "AVERAGEIFS"] {
        for column in [1, 3, 6, 7, 8] {
            let formula = format!(
                "={function}(INDEX(Data!$A:$XFD,0,$B$1),INDEX(Data!$A:$XFD,0,{column}),$A{{r}})"
            );
            agree(
                &[&formula],
                &criteria,
                &[Step::Set(MODEL, 1, 2, number(4.0))],
            );
            let count = format!(
                "=COUNTIFS(INDEX(Data!$A:$XFD,0,{column}),$A{{r}},INDEX(Data!$A:$XFD,0,$B$2),\"<>x\")"
            );
            agree(&[&count], &criteria, &[]);
        }
    }
}

#[test]
fn edits_inside_the_columns_and_moved_cells_are_followed() {
    let by_header = "=IFERROR(SUMIFS(INDEX(Data!$A:$XFD,0,MATCH($B$4,Data!$1:$1,0)),INDEX(Data!$A:$XFD,0,MATCH(\"H3\",Data!$1:$1,0)),$A{r}),-1)";
    let bounded = "=SUMIFS(INDEX(Data!$A$2:$H$90,0,$B$1),INDEX(Data!$A$2:$H$90,0,3),$A{r})";
    let steps = [
        Step::Set(DATA, 40, 5, number(1234.5)),
        Step::Set(DATA, 41, 3, number(7.0)),
        Step::Set(DATA, 42, 3, LiteralValue::Empty),
        Step::Set(DATA, 95, 3, number(2.0)),
        Step::Set(DATA, 95, 5, number(17.25)),
        Step::InsertRows(DATA, 20, 2),
        Step::Set(DATA, 20, 5, number(9.5)),
        Step::Set(DATA, 20, 3, number(1.0)),
        Step::DeleteRows(DATA, 50, 3),
        Step::InsertColumns(DATA, 4, 1),
        Step::Set(DATA, 1, 4, text("H5")),
        Step::InsertRows(MODEL, 15, 1),
        Step::Set(DATA, 1, 3, text("gone")),
        Step::Set(DATA, 1, 3, text("H3")),
    ];
    let counts = agree(&[by_header, bounded], &months(), &steps);
    assert!(counts[1] >= TAKEN, "{counts:?}");
}

fn column() -> impl Strategy<Value = LiteralValue> {
    prop_oneof![
        8 => (1..=9u32).prop_map(|column| number(f64::from(column))),
        1 => Just(number(2.5)),
        1 => Just(number(0.0)),
        1 => Just(text("3")),
        1 => Just(LiteralValue::Empty),
        1 => Just(error(ExcelErrorKind::Na)),
    ]
}

fn content() -> impl Strategy<Value = LiteralValue> {
    prop_oneof![
        4 => (0..9u32).prop_map(|value| number(f64::from(value))),
        2 => (-1.0e6..1.0e6f64).prop_map(number),
        3 => prop::sample::select(vec![
            "north", "South", "5", "", "x", "<>x", ">3", "n*", "?est", "<>", "=", "10/26/1999",
        ])
        .prop_map(text),
        1 => Just(LiteralValue::Boolean(true)),
        1 => Just(LiteralValue::Empty),
        1 => Just(error(ExcelErrorKind::Div)),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (2..100u32, 1..9u32, content()).prop_map(|(row, at, value)| Step::Set(DATA, row, at, value)),
        3 => (1..4u32, column()).prop_map(|(row, value)| Step::Set(MODEL, row, 2, value)),
        2 => (FIRST..FIRST + MEMBERS, content()).prop_map(|(row, value)| Step::Set(MODEL, row, 1, value)),
        1 => (2..95u32, 1..3u32).prop_map(|(row, count)| Step::InsertRows(DATA, row, count)),
        1 => (2..80u32, 1..3u32).prop_map(|(row, count)| Step::DeleteRows(DATA, row, count)),
        1 => (2..9u32).prop_map(|before| Step::InsertColumns(DATA, before, 1)),
    ]
}

fn random_formula() -> impl Strategy<Value = String> {
    let columns = prop::sample::select(vec![
        "INDEX(Data!$A:$XFD,0,$B$1)",
        "INDEX(Data!$A:$XFD,0,$B$2)",
        "INDEX(Data!$A:$XFD,0,$B$3)",
        "INDEX(Data!$A:$XFD,0,MATCH($B$4,Data!$1:$1,0))",
        "INDEX(Data!$A:$XFD,0,{k})",
        "INDEX(Data!$A:$XFD,0,@INDEX($A$1:$A$49,0))",
        "INDEX(Data!$A:$XFD,0,MATCH(@INDEX($A$1:$A$49,0),Data!$3:$3,0))",
        "INDEX(Data!$A$2:$H,0,$B$1)",
        "INDEX(Data!$A$2:$H,0,$B$2)",
        "INDEX(Data!$A$2:$H$80,0,$B$2)",
        "INDEX(Data!$A$1:$H,0,$B$1)",
        "INDEX(Data!$A$1:$H,0,$B$2)",
        "INDEX(Data!$A$1:$H$1048576,0,$B$3)",
        "Data!$E$1:$E",
        "Data!$E$2:$E",
        "Data!$C:$C",
    ]);
    let criterion = prop::sample::select(vec!["$A{r}", "$B$5", "\">\"&$A{r}", "\"<>\"&$A{r}", "3"]);
    let function = prop::sample::select(vec!["SUMIFS", "AVERAGEIFS", "COUNTIFS"]);
    let pairs = prop::collection::vec((columns.clone(), criterion), 1..4);
    (function, columns, pairs, any::<bool>()).prop_map(|(function, target, pairs, is_wrapped)| {
        let mut inputs: Vec<&str> = pairs
            .iter()
            .flat_map(|&(range, value)| [range, value])
            .collect();
        if function != "COUNTIFS" {
            inputs.insert(0, target);
        }
        let call = format!("{function}({})", inputs.join(","));
        if is_wrapped {
            format!("=IFERROR({call},-1)")
        } else {
            format!("={call}")
        }
    })
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 16, ..ProptestConfig::default() })]

    #[test]
    fn random_workbooks_give_the_results_of_each_cell_alone(
        formulas in prop::collection::vec(random_formula(), 1..4),
        criteria in prop::collection::vec(content(), 1..12),
        steps in prop::collection::vec(step(), 0..8),
    ) {
        let formulas: Vec<&str> = formulas.iter().map(String::as_str).collect();
        agree(&formulas, &criteria, &steps);
    }
}
