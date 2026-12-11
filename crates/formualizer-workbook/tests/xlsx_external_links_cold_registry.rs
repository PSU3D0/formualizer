#![cfg(feature = "xlsx-recalc")]
//! Runs in its own process with a cold global function registry (stock
//! builtins not loaded) to pin the documented registry-order limitation.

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

struct HostOnly697;
impl Function for HostOnly697 {
    fn name(&self) -> &'static str {
        "HOSTONLY697"
    }
    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        Ok(CalcValue::Scalar(LiteralValue::Number(1.0)))
    }
}

/// Pins the documented cold-registry limitation: when a host registers
/// functions before any engine loads the stock builtins, `LocalNames::new`
/// leaves the registry untouched so `SUM`/`OFFSET` do not resolve and case (a1)
/// keeps today's refusal. Lifting this limitation requires a separate follow-up
/// in `formualizer-eval` that inserts only missing builtins under the registry
/// write lock.
#[test]
fn cold_registry_with_host_functions_keeps_todays_refusal() {
    function_registry::register_function(Arc::new(HostOnly697));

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
                    vec![
                        num("A1", 7.0),
                        num("C1", 42.0),
                        num("E1", 3.0),
                        formula("A3", "SUM(OFFSET(A1,,,,CurrentCase))"),
                    ],
                ),
                Ws::new("Other", vec![]),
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

    let (_, host) = function_registry::resolve_with_epoch("", "HOSTONLY697")
        .expect("host registration must remain intact");
    assert!(!host.semantics.trusted_builtin);
    assert_eq!(host.function.name(), "HOSTONLY697");
    assert!(
        function_registry::resolve_with_epoch("", "SUM").is_none(),
        "external-link admission must not initialize stock builtins when host registrations exist"
    );
}
