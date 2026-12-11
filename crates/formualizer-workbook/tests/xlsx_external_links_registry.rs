#![cfg(feature = "xlsx-recalc")]
//! Runs in its own process so displacing a global builtin in the function
//! registry cannot race the other external-link tests.

mod support {
    pub mod external_links;
    pub mod source_xlsx;
}

use formualizer_common::{ExcelError, LiteralValue};
use formualizer_eval::function::Function;
use formualizer_eval::function_registry;
use formualizer_eval::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_workbook::{IoError, XlsxRecalculateOptions, recalculate_xlsx_bytes};
use std::sync::Arc;
use support::external_links::{book_link, with_links};
use support::source_xlsx::*;

struct HostSum;
impl Function for HostSum {
    fn name(&self) -> &'static str {
        "SUM"
    }
    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        Ok(CalcValue::Scalar(LiteralValue::Number(0.0)))
    }
}

#[test]
fn rejected_recalculation_does_not_overwrite_host_builtin_override() {
    formualizer_eval::builtins::load_builtins();
    function_registry::register_function(Arc::new(HostSum));
    let (_, before) = function_registry::resolve_with_epoch("", "SUM").unwrap();
    assert!(!before.semantics.trusted_builtin);

    let names = concat!(
        "<definedName name=\"CurrentCase\">Assumptions!$E$1</definedName>",
        "<definedName name=\"CurrentCase\" localSheetId=\"1\">[1]Source!$A$1</definedName>",
    );
    let link = book_link(&["Source"], Some(&[(0, false, &[("A1", "", "9")])]));
    let bytes = with_links(
        &book(
            &[
                Ws::new(
                    "Assumptions",
                    vec![num("A1", 7.0), num("C1", 42.0), num("E1", 3.0)],
                ),
                Ws::new(
                    "Other",
                    vec![formula("A3", "SUM(OFFSET(A1,,,,CurrentCase))")],
                ),
            ],
            names,
        ),
        &[link],
    );

    match recalculate_xlsx_bytes(&bytes, XlsxRecalculateOptions::default()) {
        Err(IoError::Unsupported { feature, .. }) => {
            assert_eq!(feature, "OFFSET over an external reference");
        }
        other => panic!("expected OFFSET refusal, got {other:?}"),
    }

    let (_, after) = function_registry::resolve_with_epoch("", "SUM").unwrap();
    assert!(
        !after.semantics.trusted_builtin,
        "external-link admission must not overwrite a host function override"
    );
}
