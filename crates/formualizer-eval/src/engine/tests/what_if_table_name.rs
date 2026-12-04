//! The What-If data-table evaluator is reachable only from the ASTs the XLSX
//! loader builds, also in a workbook a loader enabled tables for (#693 gates
//! the workbook). A typed `_FZ_XLSX_DATA_TABLE(...)` is an unknown function,
//! `#NAME?`. The one exception is writing a data-table cell's own shown
//! formula back to that cell, which keeps the call it already has.

use std::time::Duration;

use crate::engine::arena::ast::XLSX_DATA_TABLE_NODE_NAME;
use crate::engine::{DeadlineResourceBudget, Engine, EvalConfig, EvaluationBudgets};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::{ASTNode, ASTNodeType, parse};

/// A1 = 1 (the input), B1 = A1*2 (the model), C1 = 5 (a trial value).
fn engine() -> Engine<TestWorkbook> {
    let budgets = EvaluationBudgets {
        deadline: DeadlineResourceBudget {
            max_elapsed: Some(Duration::from_secs(10)),
        },
        ..EvaluationBudgets::default()
    };
    let mut e = Engine::new(
        TestWorkbook::default(),
        EvalConfig::default().with_evaluation_budgets(budgets),
    );
    // As a loader does when it installs a table: typed calls must stay
    // `#NAME?` in such a workbook too.
    e.enable_what_if_tables();
    e.set_cell_value("Sheet1", 1, 1, LiteralValue::Number(1.0))
        .unwrap();
    e.set_cell_formula("Sheet1", 1, 2, parse("=A1*2").unwrap())
        .unwrap();
    e.set_cell_value("Sheet1", 1, 3, LiteralValue::Number(5.0))
        .unwrap();
    e
}

/// The loader's AST: parse the text, then rename the root function.
fn loader_ast(text: &str) -> ASTNode {
    let mut ast = parse(text).unwrap();
    let ASTNodeType::Function { name, .. } = &mut ast.node_type else {
        panic!("{text} is not a call");
    };
    *name = XLSX_DATA_TABLE_NODE_NAME.to_string();
    ast
}

fn value(e: &Engine<TestWorkbook>, row: u32, col: u32) -> Option<LiteralValue> {
    e.get_cell_value("Sheet1", row, col)
}

fn is_error(value: &Option<LiteralValue>, kind: ExcelErrorKind) -> bool {
    matches!(value, Some(LiteralValue::Error(e)) if e.kind == kind)
}

#[test]
fn typed_data_table_function_is_name_error() {
    let mut e = engine();
    e.set_cell_formula(
        "Sheet1",
        2,
        1,
        parse("=_FZ_XLSX_DATA_TABLE(B1,C1,A1)").unwrap(),
    )
    .unwrap();
    e.evaluate_all().unwrap();
    let got = value(&e, 2, 1);
    assert!(is_error(&got, ExcelErrorKind::Name), "{got:?}");
    assert_eq!(value(&e, 1, 2), Some(LiteralValue::Number(2.0)));
}

/// Every function name in `ast`, including nested calls.
fn function_names(ast: &ASTNode, names: &mut Vec<String>) {
    match &ast.node_type {
        ASTNodeType::Function { name, args } => {
            names.push(name.clone());
            args.iter().for_each(|arg| function_names(arg, names));
        }
        ASTNodeType::Call { callee, args } => {
            function_names(callee, names);
            args.iter().for_each(|arg| function_names(arg, names));
        }
        ASTNodeType::UnaryOp { expr, .. } => function_names(expr, names),
        ASTNodeType::BinaryOp { left, right, .. } => {
            function_names(left, names);
            function_names(right, names);
        }
        ASTNodeType::Array(rows) => rows
            .iter()
            .flatten()
            .for_each(|item| function_names(item, names)),
        _ => {}
    }
}

/// No parsed function name starts with `#`, so none can be the internal
/// node name. A name can contain `#` (`Table1[#Data]`, `'#X'`), but then it
/// starts with the bracket or quote, and the interpreter compares names
/// exactly.
#[test]
fn reserved_name_cannot_be_typed() {
    for text in [
        "=#XLSX_DATA_TABLE(B1,C1,A1)",
        "=#xlsx_data_table(B1,C1,A1)",
        "=1+#XLSX_DATA_TABLE(B1,C1,A1)",
        "=Sheet1!#XLSX_DATA_TABLE(1)",
        "=LET(x,1,#XLSX_DATA_TABLE(x))",
        "={#XLSX_DATA_TABLE(1)}",
        "=@#XLSX_DATA_TABLE(1)",
        "=_xlfn.#XLSX_DATA_TABLE(1)",
        "='#XLSX_DATA_TABLE'(B1,C1,A1)",
        "=[#XLSX_DATA_TABLE](B1,C1,A1)",
        "=Table1[#Data](1)",
        "=#N/A(1)",
        "=#REF!(1)",
        "=A1#(1)",
        "=SUM(#XLSX_DATA_TABLE(1))",
    ] {
        let Ok(ast) = parse(text) else { continue };
        let mut names = Vec::new();
        function_names(&ast, &mut names);
        for name in names {
            assert!(
                !name.starts_with('#') && name != XLSX_DATA_TABLE_NODE_NAME,
                "{text} parsed to a function named {name:?}"
            );
        }
    }
}

/// Writing a data-table cell's own shown formula back keeps the call; the
/// same text in another cell, or with other arguments, is `#NAME?`.
#[test]
fn own_formula_written_back_keeps_the_data_table() {
    let mut e = engine();
    e.set_cell_formula("Sheet1", 2, 1, loader_ast("=_FZ_XLSX_DATA_TABLE(B1,C1,A1)"))
        .unwrap();
    e.set_cell_formula("Sheet1", 1, 4, parse("=FORMULATEXT(A2)").unwrap())
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(value(&e, 2, 1), Some(LiteralValue::Number(10.0)));

    // FORMULATEXT shows a name that parses.
    let Some(LiteralValue::Text(shown)) = value(&e, 1, 4) else {
        panic!("FORMULATEXT(A2) = {:?}", value(&e, 1, 4));
    };
    assert_eq!(shown, "=_FZ_XLSX_DATA_TABLE(B1,C1,A1)");
    let shown = parse(&shown).unwrap();
    e.set_cell_formula("Sheet1", 2, 1, shown.clone()).unwrap();
    e.set_cell_formula("Sheet1", 3, 1, shown).unwrap();
    e.set_cell_formula(
        "Sheet1",
        2,
        1,
        parse("=_FZ_XLSX_DATA_TABLE(B1,C1,A1)").unwrap(),
    )
    .unwrap();
    e.set_cell_formula("Sheet1", 2, 2, loader_ast("=_FZ_XLSX_DATA_TABLE(B1,C1,A1)"))
        .unwrap();
    e.set_cell_formula(
        "Sheet1",
        2,
        2,
        parse("=_FZ_XLSX_DATA_TABLE(B1,A1,C1)").unwrap(),
    )
    .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(value(&e, 2, 1), Some(LiteralValue::Number(10.0)));
    for (row, col) in [(3, 1), (2, 2)] {
        let got = value(&e, row, col);
        assert!(is_error(&got, ExcelErrorKind::Name), "{row},{col}: {got:?}");
    }
}

#[test]
fn loader_built_data_table_still_evaluates() {
    let mut e = engine();
    // One-input column table: header B1, trial C1 substituted into A1.
    e.set_cell_formula("Sheet1", 2, 1, loader_ast("=_FZ_XLSX_DATA_TABLE(B1,C1,A1)"))
        .unwrap();
    // Anchor form with the eight preserved attribute strings.
    e.set_cell_formula(
        "Sheet1",
        2,
        2,
        loader_ast(r#"=_FZ_XLSX_DATA_TABLE(B1,C1,A1,"A2","","","A1","","","","")"#),
    )
    .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(value(&e, 2, 1), Some(LiteralValue::Number(10.0)));
    assert_eq!(value(&e, 2, 2), Some(LiteralValue::Number(10.0)));
    // The model keeps its live input.
    assert_eq!(value(&e, 1, 2), Some(LiteralValue::Number(2.0)));
}
