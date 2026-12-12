use formualizer::eval::builtins::{BuiltinFunctionInfo, catalog};
use serde::Serialize;
use std::sync::OnceLock;
use wasm_bindgen::prelude::*;

#[wasm_bindgen(typescript_custom_section)]
const BUILTIN_CATALOG_TYPES: &str = r#"
/** One argument slot of a builtin function. */
export interface BuiltinArgInfo {
  /** Lower-case name, for example `lookup_value`. */
  name: string;
  /** The documented signature requires this slot. */
  required: boolean;
}

/**
 * The slots of `args` that a call can repeat: `args[start]` to
 * `args[start + len - 1]`. `SUM` repeats `{start: 1, len: 1}` (number2),
 * `SUMIFS` repeats `{start: 3, len: 2}` (criteria_range2, criteria2).
 *
 * Every repeated slot is optional, and its name ends in the number of its
 * first repetition: the k-th repetition of `number2` is `number{k + 1}`.
 * When that number is above 1, the slot `len` places earlier has the
 * previous number (`criteria_range1`), except COUNTBLANK's `range`.
 * Slots after the run come once, after the last repetition (LET's
 * `calculation`, MAP's `lambda`); they can be optional (SWITCH's `default`).
 */
export interface BuiltinArgRepeat {
  start: number;
  len: number;
}

/** The documented signature of one builtin function. */
export interface BuiltinFunctionInfo {
  /** Canonical upper-case name, for example `STDEV.S`. */
  name: string;
  /** Other upper-case names that resolve to this function, for example `STDEV`. */
  aliases: string[];
  /** One plain-text sentence describing what the function returns. */
  description: string;
  /** Number of required slots in the documented signature. */
  minArgs: number;
  /** Documented maximum: `args.length`, or null when `repeat` is set. */
  maxArgs: number | null;
  /** Argument slots in call order; the slots of `repeat` appear once. */
  args: BuiltinArgInfo[];
  /** The slots a call can repeat; null exactly when `maxArgs` is not null. */
  repeat: BuiltinArgRepeat | null;
  /**
   * Recalculated on every recalculation whether or not its inputs changed:
   * NOW, TODAY, RAND, RANDBETWEEN, RANDARRAY, INDIRECT and OFFSET.
   */
  volatile: boolean;
  /**
   * The function's page in the function reference, relative to its root
   * (`docs/reference/functions/`), for example `math/sumifs`.
   */
  docsPath: string;
}
"#;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsFunction {
    name: &'static str,
    aliases: &'static [&'static str],
    description: &'static str,
    min_args: usize,
    max_args: Option<usize>,
    args: Vec<JsArg>,
    repeat: Option<JsRepeat>,
    volatile: bool,
    docs_path: &'static str,
}

#[derive(Serialize)]
struct JsArg {
    name: &'static str,
    required: bool,
}

#[derive(Serialize)]
struct JsRepeat {
    start: usize,
    len: usize,
}

fn to_js_shape(info: &BuiltinFunctionInfo) -> JsFunction {
    JsFunction {
        name: info.name,
        aliases: info.aliases,
        description: info.description,
        min_args: info.min_args,
        max_args: info.max_args,
        args: info
            .args
            .iter()
            .map(|arg| JsArg {
                name: arg.name,
                required: arg.required,
            })
            .collect(),
        repeat: info.repeat.map(|repeat| JsRepeat {
            start: repeat.start,
            len: repeat.len,
        }),
        volatile: info.volatile,
        docs_path: info.docs_path,
    }
}

/// The catalog as JSON, built on first use. One `JSON.parse` per call is
/// several times faster than building the objects through `Reflect.set`.
fn catalog_json() -> Result<&'static str, JsValue> {
    static JSON: OnceLock<String> = OnceLock::new();
    if let Some(json) = JSON.get() {
        return Ok(json);
    }
    let entries = catalog().iter().map(to_js_shape).collect::<Vec<_>>();
    let json = serde_json::to_string(&entries)
        .map_err(|err| JsValue::from_str(&format!("listBuiltinFunctions: {err}")))?;
    Ok(JSON.get_or_init(|| json))
}

/// The documented signature of every builtin function, sorted by name.
///
/// Needs no workbook. Custom functions are listed by `Workbook.listFunctions`.
/// Use for editor hints only. Evaluation may accept other arities.
/// Each call returns new objects. Cache the result for repeated lookups.
#[wasm_bindgen(
    js_name = "listBuiltinFunctions",
    unchecked_return_type = "BuiltinFunctionInfo[]"
)]
pub fn list_builtin_functions() -> Result<JsValue, JsValue> {
    js_sys::JSON::parse(catalog_json()?)
}
