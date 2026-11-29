//! Postfix calls evaluate and survive the arena round trip.

use crate::engine::{Engine, EvalConfig, FormulaPlaneMode};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::{ASTNodeType, parse};
use formualizer_parse::pretty::canonical_formula;

const FORMULA: &str = "=LAMBDA(x,x+1)(B1)";

fn engine(mode: FormulaPlaneMode) -> Engine<TestWorkbook> {
    let mut engine = Engine::new(
        TestWorkbook::new(),
        EvalConfig::default().with_formula_plane_mode(mode),
    );
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(2.0))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(FORMULA).unwrap())
        .unwrap();
    engine
}

fn stored_formula(engine: &Engine<TestWorkbook>, row: u32, col: u32) -> String {
    let (ast, _) = engine.get_cell("Sheet1", row, col).expect("cell exists");
    let ast = ast.expect("formula cell");
    assert!(
        matches!(ast.node_type, ASTNodeType::Call { .. }),
        "stored formula must reconstruct as a call, got {:?}",
        ast.node_type
    );
    canonical_formula(&ast)
}

#[test]
fn call_formula_reconstructs_from_the_arena() {
    for mode in [
        FormulaPlaneMode::Off,
        FormulaPlaneMode::AuthoritativeExperimental,
    ] {
        let mut engine = engine(mode);
        assert_eq!(
            stored_formula(&engine, 1, 1),
            canonical_formula(&parse(FORMULA).unwrap()),
            "{mode:?}"
        );
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Number(3.0))
        );
        engine
            .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(9.0))
            .unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Number(10.0))
        );
    }
}

#[test]
fn call_formula_references_follow_structural_edits() {
    for mode in [
        FormulaPlaneMode::Off,
        FormulaPlaneMode::AuthoritativeExperimental,
    ] {
        let mut engine = engine(mode);
        engine.evaluate_all().unwrap();
        engine.insert_rows("Sheet1", 1, 1).unwrap();
        assert_eq!(
            stored_formula(&engine, 2, 1),
            canonical_formula(&parse("=LAMBDA(x,x+1)(B2)").unwrap()),
            "{mode:?}"
        );
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 2, 1),
            Some(LiteralValue::Number(3.0))
        );
    }
}

#[test]
fn curried_calls_distinguish_omissions_from_supplied_values() {
    let cases = [
        ("=LAMBDA(x,x*2)(21)", LiteralValue::Number(42.0)),
        (
            "=_xlfn.LAMBDA(_xlpm.x,_xlfn.LAMBDA(_xlpm.y,_xlpm.x+_xlpm.y))(10)(5)",
            LiteralValue::Number(15.0),
        ),
        (
            "=LET(f,LAMBDA(x,y,ISOMITTED(y)),f(1))",
            LiteralValue::Boolean(true),
        ),
        (
            "=LET(f,LAMBDA(x,y,ISOMITTED(y)),f(1,))",
            LiteralValue::Boolean(true),
        ),
        (
            "=LET(f,LAMBDA(x,y,ISOMITTED(y)),f(1,0))",
            LiteralValue::Boolean(false),
        ),
        (
            "=LET(f,LAMBDA(x,y,ISOMITTED(y)),f(1,\"\"))",
            LiteralValue::Boolean(false),
        ),
        (
            "=_xlfn.LAMBDA(_xlpm.x,_xlpm.y,_xlfn.ISOMITTED(_xlpm.y))(1,)",
            LiteralValue::Boolean(true),
        ),
        (
            "=LAMBDA(x,y,LAMBDA(z,ISOMITTED(y)))(1,)(3)",
            LiteralValue::Boolean(true),
        ),
    ];
    let mut engine = engine(FormulaPlaneMode::AuthoritativeExperimental);
    for (row, (formula, _)) in cases.iter().enumerate() {
        engine
            .set_cell_formula("Sheet1", row as u32 + 3, 1, parse(formula).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    let tree = crate::interpreter::Interpreter::new(&engine, "Sheet1");
    for (row, (formula, expected)) in cases.iter().enumerate() {
        assert_eq!(
            engine.get_cell_value("Sheet1", row as u32 + 3, 1).as_ref(),
            Some(expected),
            "{formula}"
        );
        assert_eq!(
            &tree
                .evaluate_ast(&parse(formula).unwrap())
                .unwrap()
                .into_literal(),
            expected,
            "{formula}"
        );
    }
}

#[test]
fn modern_array_functions_keep_shape_order_and_padding() {
    crate::builtins::load_builtins();
    let workbook = TestWorkbook::new();
    let interpreter = crate::interpreter::Interpreter::new(&workbook, "Sheet1");
    let eval = |formula: &str| {
        interpreter
            .evaluate_ast(&parse(formula).unwrap())
            .map(crate::traits::CalcValue::into_literal)
            .unwrap_or_else(LiteralValue::Error)
    };
    for (formula, expected) in [
        (
            "=TEXTJOIN(\",\",FALSE,BYROW({1,2;3,4},LAMBDA(row_data,SUM(row_data))))",
            "3,7",
        ),
        (
            "=TEXTJOIN(\",\",FALSE,BYCOL({1,2;3,4},LAMBDA(col_data,SUM(col_data))))",
            "4,6",
        ),
        (
            "=TEXTJOIN(\",\",FALSE,MAP({1,2;3,4},{10,20},LAMBDA(x,y,IFNA(x+y,99))))",
            "11,22,99,99",
        ),
        (
            "=LET(k,10,f,LAMBDA(x,x+k),TEXTJOIN(\",\",FALSE,MAP({1,2},f)))",
            "11,12",
        ),
        ("=REDUCE(,{1,2;3,4},LAMBDA(a,v,a&v))", "1234"),
        (
            "=TEXTJOIN(\",\",FALSE,REDUCE(0,{1,2},LAMBDA(a,v,HSTACK(a,v))))",
            "0,1,2",
        ),
        (
            "=TEXTJOIN(\",\",FALSE,SCAN(,{1,2;3,4},LAMBDA(a,v,10*a+v)))",
            "1,12,123,1234",
        ),
        (
            "=TEXTJOIN(\",\",FALSE,MAKEARRAY(2,3,LAMBDA(row_num,col_num,10*row_num+col_num)))",
            "11,12,13,21,22,23",
        ),
        (
            "=TEXTJOIN(\",\",FALSE,WRAPROWS({1;2;3;4;5},2,\"X\"))",
            "1,2,3,4,5,X",
        ),
        (
            "=TEXTJOIN(\",\",FALSE,WRAPCOLS({1,2,3,4,5},2,\"X\"))",
            "1,3,5,2,4,X",
        ),
        (
            "=TEXTJOIN(\",\",FALSE,EXPAND({1;2},3,2,\"X\"))",
            "1,X,2,X,X,X",
        ),
    ] {
        assert_eq!(
            eval(formula),
            LiteralValue::Text(expected.to_owned()),
            "{formula}"
        );
    }
    for (formula, expected) in [
        (
            "=ROWS(BYROW({1,2;3,4},LAMBDA(row_data,SUM(row_data))))",
            2.0,
        ),
        (
            "=COLUMNS(BYCOL({1,2;3,4},LAMBDA(col_data,SUM(col_data))))",
            2.0,
        ),
        ("=COLUMNS(SCAN(0,{1,2;3,4},LAMBDA(a,v,a+v)))", 2.0),
        ("=COLUMNS(WRAPROWS({1;2;3},8))", 3.0),
        ("=COLUMNS(EXPAND({1,2},3))", 2.0),
        ("=ROWS(EXPAND({1;2},,3))", 2.0),
    ] {
        assert_eq!(
            crate::coercion::to_number_strict(&eval(formula)),
            Ok(expected),
            "{formula}"
        );
    }
    use ExcelErrorKind::{Calc, Na, Num, Value};
    for (formula, expected) in [
        ("=LAMBDA(x,y,ISOMITTED(y))(1)", Value),
        ("=(10)(5)", Value),
        ("=MAP({1,2},LAMBDA(x,y,x+y))", Value),
        ("=BYROW({1,2;3,4},LAMBDA(row_data,row_data))", Calc),
        ("=BYCOL({1,2;3,4},LAMBDA(col_data,col_data))", Calc),
        ("=MAKEARRAY(0,2,LAMBDA(row_num,col_num,1))", Value),
        ("=MAKEARRAY(1000000,1000000,LAMBDA(row_num,col_num,1))", Num),
        ("=WRAPROWS({1,2;3,4},2)", Value),
        ("=WRAPCOLS({1,2},0)", Value),
        ("=INDEX(WRAPROWS({1,2,3},2),2,2)", Na),
        ("=EXPAND({1;2},1)", Value),
        ("=EXPAND({1,2},1,1)", Value),
        ("=INDEX(EXPAND({1;2},3),3)", Na),
    ] {
        match eval(formula) {
            LiteralValue::Error(error) => assert_eq!(error.kind, expected, "{formula}"),
            value => panic!("{formula}: expected {expected}, got {value:?}"),
        }
    }
}
