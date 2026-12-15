use crate::FormulaDialect;
use formualizer::parse::{FormulaDialect as CoreFormulaDialect, FormulaRepair};
use serde::Serialize;
use wasm_bindgen::prelude::*;

/// The JS shape of `FormulaRepair`. Offsets are UTF-8 byte offsets, like
/// token `pos` and `end`.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum JsFormulaRepair {
    NotFormula,
    Valid,
    Repaired {
        formula: String,
        appended: String,
    },
    Unrepairable {
        reason: &'static str,
        span: Option<(usize, usize)>,
        message: String,
    },
}

#[wasm_bindgen(typescript_custom_section)]
const FORMULA_REPAIR_TYPES: &str = r#"
/** Why `repairFormula` could not repair a formula. */
export type UnrepairableReason =
  | "empty"
  | "unmatched_closer"
  | "trailing_operator"
  | "unmatched_bracket"
  | "unterminated_quoted_name"
  | "invalid_error_literal"
  | "invalid_reference"
  | "limit_exceeded"
  | "syntax";

/** The outcome of `repairFormula`. Offsets are UTF-8 bytes. */
export type FormulaRepair =
  | { kind: "not_formula" }
  | { kind: "valid" }
  | { kind: "repaired"; formula: string; appended: string }
  | { kind: "unrepairable"; reason: UnrepairableReason; span: [number, number] | null; message: string };
"#;

/// Check a typed formula and repair it if only closers are missing.
///
/// Returns `{ kind: "not_formula" }`, `{ kind: "valid" }`,
/// `{ kind: "repaired", formula, appended }` or
/// `{ kind: "unrepairable", reason, span: [start, end] | null, message }`.
#[wasm_bindgen(js_name = "repairFormula", unchecked_return_type = "FormulaRepair")]
pub fn repair_formula(formula: &str, dialect: Option<FormulaDialect>) -> Result<JsValue, JsValue> {
    let dialect: CoreFormulaDialect = dialect.map(Into::into).unwrap_or_default();
    let repair = match formualizer::parse::repair_formula_with_dialect(formula, dialect) {
        FormulaRepair::NotFormula => JsFormulaRepair::NotFormula,
        FormulaRepair::Valid => JsFormulaRepair::Valid,
        FormulaRepair::Repaired {
            formula, appended, ..
        } => JsFormulaRepair::Repaired { formula, appended },
        FormulaRepair::Unrepairable {
            reason,
            span,
            message,
            ..
        } => JsFormulaRepair::Unrepairable {
            reason: reason.as_str(),
            span,
            message,
        },
        other => {
            return Err(JsValue::from_str(&format!(
                "unsupported repair outcome: {other:?}"
            )));
        }
    };
    // `span` is `null`, not missing, when it is unknown.
    repair
        .serialize(
            &serde_wasm_bindgen::Serializer::new()
                .serialize_maps_as_objects(true)
                .serialize_missing_as_null(true),
        )
        .map_err(|e| JsValue::from_str(&e.to_string()))
}
