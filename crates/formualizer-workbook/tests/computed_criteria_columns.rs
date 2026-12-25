//! Conditional sums over `INDEX(<columns>,0,<column>)` after edits, moved rows, undo and redo: the
//! results are those of a workbook that evaluates each cell alone.

use formualizer_common::LiteralValue;
use formualizer_workbook::{Workbook, WorkbookConfig};

const ROWS: u32 = 60;
const MEMBERS: u32 = 24;

fn number(value: f64) -> LiteralValue {
    LiteralValue::Number(value)
}

fn text(value: String) -> LiteralValue {
    LiteralValue::Text(value)
}

fn open(is_shared: bool) -> Workbook {
    let mut config = WorkbookConfig::interactive();
    config.eval.family_execution = is_shared;
    let mut workbook = Workbook::new_with_config(config);
    workbook.set_changelog_enabled(true);
    workbook.add_sheet("Data").unwrap();
    workbook.add_sheet("Model").unwrap();
    let mut data = vec![
        ["Name", "Month", "Volume", "Cost"]
            .map(|name| text(name.into()))
            .to_vec(),
    ];
    data.extend((0..ROWS).map(|row| {
        vec![
            text(format!("n{}", row % 4)),
            number(f64::from(row % 6)),
            number(f64::from(row) * 0.1),
            number(f64::from(row * 7 % 13) * 1.37),
        ]
    }));
    workbook.set_values("Data", 1, 1, &data).unwrap();
    let inputs = ["Volume", "Name", "Month"].map(|name| vec![text(name.into())]);
    workbook.set_values("Model", 1, 2, &inputs).unwrap();
    let column = |cell: &str| format!("INDEX(Data!$A:$XFD,0,MATCH({cell},Data!$1:$1,0))");
    for member in 0..MEMBERS {
        let row = 10 + member;
        let criteria = [
            text(format!("n{}", member % 4)),
            number(f64::from(member % 6)),
        ];
        workbook
            .set_values("Model", row, 1, &[criteria.to_vec()])
            .unwrap();
        let pairs = format!("{},$A{row},{},$B{row}", column("$B$2"), column("$B$3"));
        let formulas = [
            format!("=SUMIFS({},{pairs})", column("$B$1")),
            format!("=IFERROR(AVERAGEIFS({},{pairs}),0)", column("$B$1")),
            format!("=COUNTIFS({pairs})"),
        ];
        workbook
            .set_formulas("Model", row, 4, &[formulas.to_vec()])
            .unwrap();
    }
    workbook
}

fn results(workbook: &Workbook) -> Vec<String> {
    (1..=10 + MEMBERS + 3)
        .flat_map(|row| (4..=6).map(move |column| (row, column)))
        .map(
            |(row, column)| match workbook.get_value("Model", row, column) {
                Some(LiteralValue::Number(value)) => format!("{:016x}", value.to_bits()),
                other => format!("{other:?}"),
            },
        )
        .collect()
}

type Edit = (&'static str, fn(&mut Workbook));

#[test]
fn edits_moved_rows_and_undo_give_the_results_of_each_cell_alone() {
    let edits: [Edit; 5] = [
        ("a number in the summed column", |workbook| {
            workbook.set_value("Data", 9, 3, number(500.25)).unwrap();
        }),
        ("the column", |workbook| {
            workbook
                .set_value("Model", 1, 2, text("Cost".into()))
                .unwrap();
        }),
        ("a header that is gone", |workbook| {
            workbook
                .set_value("Data", 1, 4, text("Other".into()))
                .unwrap();
        }),
        ("a name", |workbook| {
            workbook
                .set_value("Data", 12, 1, text("n0".into()))
                .unwrap();
        }),
        ("a row past the data", |workbook| {
            workbook.set_value("Data", 70, 2, number(1.0)).unwrap();
        }),
    ];
    let mut shared = open(true);
    let mut alone = open(false);
    let mut seen = Vec::new();
    let check = |shared: &mut Workbook, alone: &mut Workbook, what: &str| {
        shared.evaluate_all().unwrap();
        alone.evaluate_all().unwrap();
        assert_eq!(results(shared), results(alone), "{what}");
        results(shared)
    };
    seen.push(check(&mut shared, &mut alone, "the first calculation"));
    for (what, edit) in edits {
        edit(&mut shared);
        edit(&mut alone);
        seen.push(check(&mut shared, &mut alone, what));
    }
    for at in (0..edits.len()).rev() {
        shared.undo().unwrap();
        alone.undo().unwrap();
        let after = check(&mut shared, &mut alone, &format!("undo of {}", edits[at].0));
        assert_eq!(after, seen[at], "undo of {}", edits[at].0);
    }
    for (at, (what, _)) in edits.iter().enumerate() {
        shared.redo().unwrap();
        alone.redo().unwrap();
        let after = check(&mut shared, &mut alone, &format!("redo of {what}"));
        assert_eq!(after, seen[at + 1], "redo of {what}");
    }
    for workbook in [&mut shared, &mut alone] {
        workbook.engine_mut().insert_rows("Data", 20, 3).unwrap();
        workbook.engine_mut().insert_rows("Model", 15, 1).unwrap();
    }
    check(&mut shared, &mut alone, "inserted rows");
}
