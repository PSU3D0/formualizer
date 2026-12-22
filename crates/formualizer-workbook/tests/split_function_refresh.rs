use formualizer_common::{ExcelError, LiteralValue};
use formualizer_eval::{
    engine::named_range::{NameScope, NamedDefinition},
    function::Function,
    function_registry::register_function,
    traits::{ArgumentHandle, CalcValue, FunctionContext},
};
use formualizer_parse::parser::parse;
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

/// Defined names, then the column B formula. `{f}` is the function and `{r}`
/// the row.
type Case = (&'static [(&'static str, &'static str)], &'static str);

const CASES: &[Case] = &[
    (&[], "={f}(A{r})"),
    (&[("Price", "={f}($A1)")], "=Price+0*A{r}"),
    (
        &[("Price", "={f}($A1)"), ("Outer", "=Price")],
        "=Outer+0*A{r}",
    ),
    (&[("Calc", "=LAMBDA(x,{f}(x))")], "=Calc(A{r})"),
];

fn split_refresh(name: &str, install: impl Fn(&mut Workbook, f64)) {
    for skip in [false, true] {
        for &(names, formula) in CASES {
            for relative in [false, true] {
                // A named LAMBDA is only accepted as a caller-relative name.
                if !relative && names.iter().any(|(_, text)| text.contains("LAMBDA")) {
                    continue;
                }
                split_refresh_case(name, &install, skip, names, formula, relative);
            }
        }
    }
}

fn split_refresh_case(
    name: &str,
    install: &impl Fn(&mut Workbook, f64),
    skip: bool,
    names: &[(&str, &str)],
    formula: &str,
    relative: bool,
) {
    let case = format!("{formula} skip={skip} relative={relative}");
    let mut config = WorkbookConfig::ephemeral();
    config.eval.skip_unchanged_literal_writes = skip;
    let mut wb = Workbook::new_with_config(config);
    let sheet = "Sheet1";
    let resend = |wb: &mut Workbook, row| {
        wb.set_value(sheet, row, 1, LiteralValue::Number(4.))
            .unwrap()
    };
    install(&mut wb, 11.);
    for &(defined, text) in names {
        let ast = parse(text.replace("{f}", name)).unwrap();
        let engine = wb.engine_mut();
        if relative {
            engine
                .define_caller_relative_name(defined, ast, NameScope::Workbook)
                .unwrap();
        } else {
            let definition = NamedDefinition::Formula {
                ast,
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            };
            engine
                .define_name(defined, definition, NameScope::Workbook)
                .unwrap();
        }
    }
    for row in 1..=3 {
        resend(&mut wb, row);
        let text = formula
            .replace("{f}", name)
            .replace("{r}", &row.to_string());
        wb.set_formula(sheet, row, 2, &text).unwrap();
    }
    wb.evaluate_all().unwrap();
    let number = |n| Some(LiteralValue::Number(n));
    for row in 1..=3 {
        assert_eq!(wb.get_value(sheet, row, 2), number(11.), "{case}");
    }
    install(&mut wb, 42.);
    resend(&mut wb, 1);
    wb.evaluate_all().unwrap();
    let pending = (2..=3).any(|row| wb.get_value(sheet, row, 2) != number(42.));
    for row in 2..=3 {
        resend(&mut wb, row);
    }
    let (_, delta) = wb.evaluate_all_with_delta().unwrap();
    assert!(!pending || !delta.is_empty(), "{case}");
    for row in 1..=3 {
        assert_eq!(wb.get_value(sheet, row, 2), number(42.), "{case}");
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
