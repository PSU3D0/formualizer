#![cfg(feature = "test-support")]

use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_eval::engine::range_view::RangeView;
use formualizer_eval::engine::{
    CancelToken, Engine, EvalConfig, EvaluationBudgets, ScratchResourceBudget,
};
use formualizer_eval::function::Function;
use formualizer_eval::interpreter::Interpreter;
use formualizer_eval::test_workbook::TestWorkbook;
use formualizer_eval::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_parse::parse;
use std::sync::Arc;

struct ReturnRow(CancelToken);

impl Function for ReturnRow {
    fn name(&self) -> &'static str {
        "RETURNROW"
    }
    fn min_args(&self) -> usize {
        0
    }
    fn eval<'a, 'b, 'c>(
        &self,
        _: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        // Only the return view carries the token, so the first projection poll observes it.
        let view = RangeView::from_owned_rows(
            vec![vec![LiteralValue::Number(3.), LiteralValue::Number(4.)]],
            ctx.date_system(),
        );
        Ok(CalcValue::Range(
            view.with_cancel_token(Some(self.0.clone())),
        ))
    }
}

#[test]
fn iferror_does_not_catch_xlookup_projection_cancellation() {
    formualizer_eval::builtins::load_builtins();
    let token = CancelToken::new();
    let wb = TestWorkbook::new().with_function(Arc::new(ReturnRow(token.clone())));
    let interp = Interpreter::new(&wb, "Sheet1");
    let bare = parse("=XLOOKUP(1,1,RETURNROW())").unwrap();
    let guarded = parse("=IFERROR(XLOOKUP(1,1,RETURNROW()),99)").unwrap();
    assert_eq!(
        interp.evaluate_ast(&guarded).unwrap().into_literal(),
        LiteralValue::Array(vec![vec![
            LiteralValue::Number(3.),
            LiteralValue::Number(4.)
        ]])
    );
    token.cancel();
    for node in [&guarded, &bare] {
        let result = interp.evaluate_ast(node).map(CalcValue::into_literal);
        assert_eq!(result.unwrap_err().kind, ExcelErrorKind::Cancelled);
    }
}

#[test]
fn iferror_still_catches_xlookup_projection_limits() {
    for (cells, bytes) in [(1, 4), (2, 3)] {
        let budgets = EvaluationBudgets {
            scratch: ScratchResourceBudget {
                materialized_array_cells: Some(cells),
                materialized_array_text_bytes: Some(bytes),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig::default().with_evaluation_budgets(budgets),
        );
        for col in 1..=2 {
            engine
                .set_cell_value("Sheet1", 1, col, LiteralValue::Text("xx".into()))
                .unwrap();
        }
        let formula = parse("=IFERROR(XLOOKUP(1,1,A1:B1),99)").unwrap();
        engine.set_cell_formula("Sheet1", 2, 1, formula).unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 2, 1),
            Some(LiteralValue::Number(99.))
        );
    }
}
