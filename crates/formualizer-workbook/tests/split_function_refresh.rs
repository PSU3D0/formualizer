use formualizer_common::{ExcelError, LiteralValue};
use formualizer_eval::{
    function::Function,
    function_registry::register_function,
    traits::{ArgumentHandle, CalcValue, FunctionContext},
};
use formualizer_workbook::{CustomFnOptions, Workbook, WorkbookConfig};
use std::sync::Arc;

#[derive(Debug)]
struct Global(f64);
impl Function for Global {
    fn name(&self) -> &'static str {
        "SPLIT_GLOBAL_FN"
    }
    fn eval<'a, 'b, 'c>(
        &self,
        _: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        Ok(CalcValue::Scalar(LiteralValue::Number(self.0)))
    }
}

fn split_refresh(name: &str, install: impl Fn(&mut Workbook, f64)) {
    let mut wb = Workbook::new_with_config(WorkbookConfig::ephemeral());
    let sheet = "Sheet1";
    let resend = |wb: &mut Workbook, row| {
        wb.set_value(sheet, row, 1, LiteralValue::Number(4.))
            .unwrap()
    };
    install(&mut wb, 11.);
    for row in 1..=3 {
        resend(&mut wb, row);
        wb.set_formula(sheet, row, 2, &format!("={name}(A{row})"))
            .unwrap();
    }
    wb.evaluate_all().unwrap();
    for row in 1..=3 {
        assert_eq!(wb.get_value(sheet, row, 2), Some(LiteralValue::Number(11.)));
    }
    install(&mut wb, 42.);
    resend(&mut wb, 1);
    wb.evaluate_all().unwrap();
    assert_eq!(wb.get_value(sheet, 1, 2), Some(LiteralValue::Number(42.)));
    let pending = (2..=3).any(|row| wb.get_value(sheet, row, 2) != Some(LiteralValue::Number(42.)));
    for row in 2..=3 {
        resend(&mut wb, row);
    }
    let (_, delta) = wb.evaluate_all_with_delta().unwrap();
    assert!(!pending || !delta.is_empty());
    for row in 2..=3 {
        assert_eq!(wb.get_value(sheet, row, 2), Some(LiteralValue::Number(42.)));
    }
}

#[test]
fn global_replacement_across_passes() {
    split_refresh("SPLIT_GLOBAL_FN", |_, value| {
        register_function(Arc::new(Global(value)))
    });
}

#[test]
fn workbook_replacement_across_passes() {
    split_refresh("SPLIT_LOCAL_FN", |wb, value| {
        if value == 42. {
            wb.unregister_custom_function("SPLIT_LOCAL_FN").unwrap();
        }
        wb.register_custom_function(
            "SPLIT_LOCAL_FN",
            CustomFnOptions::default(),
            Arc::new(move |_: &[LiteralValue]| Ok(LiteralValue::Number(value))),
        )
        .unwrap();
    });
}
