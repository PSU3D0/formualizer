use crate::errors::workbook_error_to_js;
use crate::utils::{js_error, js_error_with_cause, js_type_error};
use formualizer::common::error::{ExcelError, ExcelErrorKind};
use serde::Deserialize;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use wasm_bindgen::prelude::*;

/// A JS value handed to the engine's progress callback. The wasm build has one
/// thread (no `atomics` target feature, checked in `Cargo.toml` and
/// `.cargo/config.toml`), so the value is never touched from another thread;
/// `ProgressCallback` requires `Send`.
struct OnlyThread<T>(T);
// SAFETY: wasm32-unknown-unknown without the `atomics` feature has one thread.
unsafe impl<T> Send for OnlyThread<T> {}

pub(crate) fn recalc_job_active_error() -> ExcelError {
    ExcelError::new(ExcelErrorKind::Value)
        .with_message(
            "recalculation job is active; use step_recalc, prioritize_recalc, or cancel_recalc",
        )
        .with_extra(formualizer::common::ExcelErrorExtra::RecalcJobActive)
}

#[derive(Default)]
struct JsCallbackRegistry {
    next_id: u64,
    callbacks: BTreeMap<u64, js_sys::Function>,
}

impl JsCallbackRegistry {
    fn insert(&mut self, callback: js_sys::Function) -> u64 {
        self.next_id = self.next_id.wrapping_add(1).max(1);
        let id = self.next_id;
        self.callbacks.insert(id, callback);
        id
    }

    fn remove(&mut self, callback_id: u64) {
        self.callbacks.remove(&callback_id);
    }

    /// The callback registered under `callback_id`. The caller invokes it
    /// after releasing the registry: a callback may register or unregister
    /// functions, or free a workbook, while it runs.
    fn get(&self, callback_id: u64) -> Result<js_sys::Function, ExcelError> {
        self.callbacks.get(&callback_id).cloned().ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Value)
                .with_message("JS callback is no longer registered")
        })
    }
}

thread_local! {
    static JS_CALLBACK_REGISTRY: RefCell<JsCallbackRegistry> = RefCell::new(JsCallbackRegistry::default());
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsWorkbookLoadOptions {
    /// XLSX reader: `native` (default) or `calamine` (compatibility alias).
    backend: Option<String>,
    #[serde(skip)]
    load_limits: Option<JsXlsxLoadLimits>,
    span_evaluation: Option<bool>,
    /// Enable or disable changelog recording for undo/redo.
    enable_changelog: Option<bool>,
    /// Cycle detection mode: `"static"` | `"runtime"` (spec §2).
    cycle_detection: Option<String>,
    /// Cycle policy for live cycles: `"error"` | `"iterate"` (spec §2).
    /// `"iterate"` implies runtime detection.
    cycle_policy: Option<String>,
    /// Iterative-calculation max passes per SCC per recalc (Excel default 100).
    iterate_max_iterations: Option<u32>,
    /// Iterative-calculation absolute convergence threshold (Excel default 0.001).
    iterate_max_change: Option<f64>,
    max_work_units: Option<u64>,
    max_eval_time_ms: Option<u64>,
}

#[wasm_bindgen(typescript_custom_section)]
const XLSX_LOAD_LIMIT_TYPES: &str = r#"
/** Ordinary XLSX limits. Omitted fields inherit Rust defaults; zero means zero.
 * Values must be non-negative safe integers within the host allocation width.
 */
export interface XlsxLoadLimits {
    /** Compressed input bytes admitted after JS-to-WASM transfer. */
    maxInputBytes?: number;
    /** ZIP directory entry count. */
    maxEntries?: number;
    /** Aggregate actual output bytes of consumed parts. */
    maxExpandedBytes?: number;
    /** Actual output bytes per consumed part. */
    maxPartBytes?: number;
    /** XML nesting depth for consumed parts. */
    maxXmlDepth?: number;
}
"#;

#[derive(Debug, Default)]
struct JsXlsxLoadLimits {
    max_input_bytes: Option<usize>,
    max_entries: Option<usize>,
    max_expanded_bytes: Option<usize>,
    max_part_bytes: Option<usize>,
    max_xml_depth: Option<usize>,
}

impl JsXlsxLoadLimits {
    fn parse(value: &JsValue) -> Result<Self, JsValue> {
        if !value.is_object() || value.is_null() || js_sys::Array::is_array(value) {
            return Err(js_error("loadLimits must be an object"));
        }
        let mut limits = Self::default();
        for key in js_sys::Reflect::own_keys(value)? {
            let name = key
                .as_string()
                .ok_or_else(|| js_error("unknown loadLimits key (symbol)"))?;
            let field = match name.as_str() {
                "maxInputBytes" => &mut limits.max_input_bytes,
                "maxEntries" => &mut limits.max_entries,
                "maxExpandedBytes" => &mut limits.max_expanded_bytes,
                "maxPartBytes" => &mut limits.max_part_bytes,
                "maxXmlDepth" => &mut limits.max_xml_depth,
                _ => return Err(js_error(format!("unknown loadLimits key: {name}"))),
            };
            let number = js_sys::Reflect::get(value, &key)?.as_f64().ok_or_else(|| {
                js_error(format!(
                    "loadLimits.{name} must be a non-negative safe integer"
                ))
            })?;
            if !number.is_finite()
                || number < 0.0
                || number.fract() != 0.0
                || number > 9_007_199_254_740_991.0
            {
                return Err(js_error(format!(
                    "loadLimits.{name} must be a non-negative safe integer"
                )));
            }
            // The safe-integer check makes this cast exact. Check both the
            // index and allocation representations before conversion to usize;
            // do not rely on Rust's saturating float-to-integer casts.
            let integer = number as u64;
            let host = usize::try_from(integer)
                .map_err(|_| js_error(format!("loadLimits.{name} exceeds host index width")))?;
            if host > isize::MAX as usize || host.checked_add(1).is_none() {
                return Err(js_error(format!(
                    "loadLimits.{name} exceeds host allocation width"
                )));
            }
            *field = Some(host);
        }
        Ok(limits)
    }

    #[cfg(feature = "xlsx-recalc")]
    fn core_limits(&self) -> formualizer::workbook::XlsxLoadLimits {
        let defaults = formualizer::workbook::XlsxLoadLimits::default();
        formualizer::workbook::XlsxLoadLimits {
            max_input_bytes: self.max_input_bytes.unwrap_or(defaults.max_input_bytes),
            max_entries: self.max_entries.unwrap_or(defaults.max_entries),
            max_expanded_bytes: self
                .max_expanded_bytes
                .unwrap_or(defaults.max_expanded_bytes),
            max_part_bytes: self.max_part_bytes.unwrap_or(defaults.max_part_bytes),
            max_xml_depth: self.max_xml_depth.unwrap_or(defaults.max_xml_depth),
        }
    }
}

fn workbook_config_from_options(
    options: Option<JsValue>,
) -> Result<formualizer::workbook::WorkbookConfig, JsValue> {
    let parsed = parse_workbook_load_options(options)?;
    if parsed.load_limits.is_some() {
        return Err(js_error("loadLimits is supported only for XLSX loading"));
    }
    workbook_config_from_parsed(&parsed)
}

fn parse_workbook_load_options(options: Option<JsValue>) -> Result<JsWorkbookLoadOptions, JsValue> {
    Ok(match options {
        Some(value) if !value.is_null() && !value.is_undefined() => {
            let limits = js_sys::Reflect::get(&value, &JsValue::from_str("loadLimits"))?;
            let load_limits = if limits.is_undefined()
                && !js_sys::Reflect::has(&value, &JsValue::from_str("loadLimits"))?
            {
                None
            } else {
                Some(JsXlsxLoadLimits::parse(&limits)?)
            };
            let mut parsed = serde_wasm_bindgen::from_value::<JsWorkbookLoadOptions>(value)
                .map_err(|e| js_error(format!("invalid workbook load options: {e}")))?;
            parsed.load_limits = load_limits;
            parsed
        }
        _ => JsWorkbookLoadOptions::default(),
    })
}

fn workbook_config_from_parsed(
    parsed: &JsWorkbookLoadOptions,
) -> Result<formualizer::workbook::WorkbookConfig, JsValue> {
    use formualizer::eval::engine::{CycleDetection, CyclePolicy};
    let mut cfg = formualizer::workbook::WorkbookConfig::interactive();
    if let Some(enabled) = parsed.span_evaluation {
        cfg = cfg.with_span_evaluation(enabled);
    }
    if let Some(enabled) = parsed.enable_changelog {
        cfg = cfg.with_changelog(enabled);
    }

    // Cycle / iterative-calculation config (RFC #113, spec §2). Build the
    // CycleConfig from the optional fields, defaulting to the engine's current
    // value, then validate so an invalid combo surfaces as a JS error instead
    // of the engine's build-time panic.
    let mut cycle = cfg.eval.cycle;
    let mut iterating = matches!(cycle.policy, CyclePolicy::Iterate { .. });
    let (mut max_iterations, mut max_change) = match cycle.policy {
        CyclePolicy::Iterate {
            max_iterations,
            max_change,
        } => (max_iterations, max_change),
        CyclePolicy::Error => (
            CyclePolicy::EXCEL_DEFAULT_MAX_ITERATIONS,
            CyclePolicy::EXCEL_DEFAULT_MAX_CHANGE,
        ),
    };

    if let Some(detection) = parsed.cycle_detection.as_deref() {
        cycle.detection = match detection {
            "static" => CycleDetection::Static,
            "runtime" => CycleDetection::Runtime,
            other => {
                return Err(js_error(format!(
                    "invalid cycleDetection: {other}. Use 'static' or 'runtime'."
                )));
            }
        };
    }
    if let Some(policy) = parsed.cycle_policy.as_deref() {
        match policy {
            "error" => iterating = false,
            "iterate" => {
                iterating = true;
                // Iteration requires runtime detection (spec §2): promote it
                // unless the caller explicitly asked for static (which then
                // fails validation below with a clear message).
                if parsed.cycle_detection.is_none() {
                    cycle.detection = CycleDetection::Runtime;
                }
            }
            other => {
                return Err(js_error(format!(
                    "invalid cyclePolicy: {other}. Use 'error' or 'iterate'."
                )));
            }
        }
    }
    if let Some(n) = parsed.iterate_max_iterations {
        iterating = true;
        max_iterations = n;
        if parsed.cycle_detection.is_none() {
            cycle.detection = CycleDetection::Runtime;
        }
    }
    if let Some(d) = parsed.iterate_max_change {
        iterating = true;
        max_change = d;
        if parsed.cycle_detection.is_none() {
            cycle.detection = CycleDetection::Runtime;
        }
    }
    cycle.policy = if iterating {
        CyclePolicy::Iterate {
            max_iterations,
            max_change,
        }
    } else {
        CyclePolicy::Error
    };
    cycle
        .validate()
        .map_err(|msg| js_error(format!("invalid cycle config: {msg}")))?;
    cfg.eval.cycle = cycle;
    if let Some(max_work_units) = parsed.max_work_units {
        cfg.eval.evaluation_budgets.work.max_work_units = Some(max_work_units);
    }
    if let Some(max_eval_time_ms) = parsed.max_eval_time_ms {
        cfg.eval.evaluation_budgets.deadline.max_elapsed =
            Some(Duration::from_millis(max_eval_time_ms));
    }

    Ok(cfg)
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsRegisterFunctionOptions {
    min_args: Option<usize>,
    max_args: Option<usize>,
    volatile: Option<bool>,
    thread_safe: Option<bool>,
    deterministic: Option<bool>,
    allow_override_builtin: Option<bool>,
}

#[derive(Debug)]
struct JsCustomFnHandler {
    callback_id: u64,
}

impl JsCustomFnHandler {
    fn new(callback_id: u64) -> Self {
        Self { callback_id }
    }
}

impl formualizer::workbook::CustomFnHandler for JsCustomFnHandler {
    fn call(
        &self,
        args: &[formualizer::LiteralValue],
    ) -> Result<formualizer::LiteralValue, ExcelError> {
        let js_args = js_sys::Array::new();
        for arg in args {
            js_args.push(&literal_to_js(arg));
        }

        // The registry is not borrowed while JavaScript runs.
        let callback =
            JS_CALLBACK_REGISTRY.with(|registry| registry.borrow().get(self.callback_id))?;
        let value = callback
            .apply(&JsValue::UNDEFINED, &js_args)
            .map_err(js_exception_to_excel_value)?;
        js_to_literal(&value).map_err(js_exception_to_excel_value)
    }
}

fn normalize_custom_function_name(name: &str) -> Result<String, JsValue> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(js_error("Function name cannot be empty"));
    }
    Ok(trimmed.to_ascii_uppercase())
}

fn register_js_callback(callback: js_sys::Function) -> u64 {
    JS_CALLBACK_REGISTRY.with(|registry| registry.borrow_mut().insert(callback))
}

fn unregister_js_callback(callback_id: u64) {
    JS_CALLBACK_REGISTRY.with(|registry| registry.borrow_mut().remove(callback_id));
}

/// Excel's grid limits, mirroring `formualizer_common::coord`.
const MAX_ROW: u32 = 1_048_576;
const MAX_COL: u32 = 16_384;

pub(crate) fn validate_cell_coords(row: u32, col: u32) -> Result<(), JsValue> {
    if row == 0 || col == 0 {
        return Err(js_error(format!(
            "row/col are 1-based (row={row}, col={col})"
        )));
    }
    // Reject before engine `Coord` packing asserts — surface out-of-grid as a JS error.
    if row > MAX_ROW || col > MAX_COL {
        return Err(js_error(format!(
            "row/col exceed the maximum supported cell {MAX_ROW}x{MAX_COL} (row={row}, col={col})"
        )));
    }
    Ok(())
}

/// Validate a batch write anchor plus extent after the payload is marshalled,
/// so a block that would run off the grid is rejected up front.
fn validate_block(start_row: u32, start_col: u32, rows: usize, cols: usize) -> Result<(), JsValue> {
    validate_cell_coords(start_row, start_col)?;
    if rows == 0 || cols == 0 {
        return Ok(());
    }
    let last_row = (start_row as u64) + rows.saturating_sub(1) as u64;
    let last_col = (start_col as u64) + cols.saturating_sub(1) as u64;
    if last_row > MAX_ROW as u64 {
        return Err(js_error(format!(
            "block ending at row {last_row} exceeds maximum {MAX_ROW}"
        )));
    }
    if last_col > MAX_COL as u64 {
        return Err(js_error(format!(
            "block ending at col {last_col} exceeds maximum {MAX_COL}"
        )));
    }
    Ok(())
}

/// Inclusive 1-based rectangle: ordered and within the Excel grid.
fn validate_range_coords(
    start_row: u32,
    start_col: u32,
    end_row: u32,
    end_col: u32,
) -> Result<(), JsValue> {
    validate_cell_coords(start_row, start_col)?;
    validate_cell_coords(end_row, end_col)?;
    if start_row > end_row || start_col > end_col {
        return Err(js_error(format!(
            "range must have start <= end (got start=({start_row},{start_col}), end=({end_row},{end_col}))"
        )));
    }
    Ok(())
}

fn validate_table_range(range: (u32, u32, u32, u32)) -> Result<(), JsValue> {
    let (start_row, start_col, end_row, end_col) = range;
    validate_range_coords(start_row, start_col, end_row, end_col)
}

pub(crate) fn parse_target_coord(
    raw: Option<f64>,
    label: &str,
    index: u32,
) -> Result<u32, JsValue> {
    let value = raw.ok_or_else(|| js_error(format!("invalid {label} at index {index}")))?;
    if !value.is_finite() || value.fract() != 0.0 || value < 1.0 || value > u32::MAX as f64 {
        return Err(js_error(format!(
            "invalid {label} at index {index}: expected a 1-based integer coordinate"
        )));
    }
    Ok(value as u32)
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsEvalPlanOptions {
    build_graph_if_needed: Option<bool>,
}

fn parse_custom_function_options(
    raw: Option<JsValue>,
) -> Result<formualizer::workbook::CustomFnOptions, JsValue> {
    let parsed = if let Some(value) = raw {
        if value.is_null() || value.is_undefined() {
            JsRegisterFunctionOptions::default()
        } else {
            serde_wasm_bindgen::from_value::<JsRegisterFunctionOptions>(value)
                .map_err(|err| js_error(format!("invalid custom function options: {err}")))?
        }
    } else {
        JsRegisterFunctionOptions::default()
    };

    let mut options = formualizer::workbook::CustomFnOptions::default();
    if let Some(v) = parsed.min_args {
        options.min_args = v;
    }
    if parsed.max_args.is_some() {
        options.max_args = parsed.max_args;
    }
    if let Some(v) = parsed.volatile {
        options.volatile = v;
    }
    if let Some(v) = parsed.thread_safe {
        options.thread_safe = v;
    }
    if let Some(v) = parsed.deterministic {
        options.deterministic = v;
    }
    if let Some(v) = parsed.allow_override_builtin {
        options.allow_override_builtin = v;
    }

    Ok(options)
}

fn sanitize_js_error_detail(detail: &str) -> String {
    let normalized = detail
        .replace(['\r', '\n'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");

    if normalized.chars().count() <= 240 {
        return normalized;
    }

    let mut truncated = String::new();
    for ch in normalized.chars().take(240) {
        truncated.push(ch);
    }
    truncated.push_str("...");
    truncated
}

fn js_exception_to_excel_value(err: JsValue) -> ExcelError {
    if let Some(error) = err.dyn_ref::<js_sys::Error>() {
        let error_name = error.name();
        let detail = sanitize_js_error_detail(&error.message().as_string().unwrap_or_default());
        let message = if detail.is_empty() {
            format!("JS callback threw {error_name}")
        } else {
            format!("JS callback threw {error_name}: {detail}")
        };
        return ExcelError::new(ExcelErrorKind::Value).with_message(message);
    }

    if let Some(detail) = err.as_string() {
        let detail = sanitize_js_error_detail(&detail);
        let message = if detail.is_empty() {
            "JS callback threw".to_string()
        } else {
            format!("JS callback threw: {detail}")
        };
        return ExcelError::new(ExcelErrorKind::Value).with_message(message);
    }

    let detail = js_sys::JSON::stringify(&err)
        .ok()
        .and_then(|value| value.as_string())
        .map(|value| sanitize_js_error_detail(&value))
        .unwrap_or_else(|| "non-string exception".to_string());

    ExcelError::new(ExcelErrorKind::Value).with_message(format!("JS callback threw: {detail}"))
}

fn parse_js_error_object(value: &JsValue) -> Result<Option<ExcelError>, JsValue> {
    if !value.is_object() || value.is_null() {
        return Ok(None);
    }

    let type_prop = js_sys::Reflect::get(value, &JsValue::from_str("type"))?;
    let kind_prop = js_sys::Reflect::get(value, &JsValue::from_str("kind"))?;

    let (code_prop, allowed_keys): (&str, &[&str]) =
        if type_prop.as_string().as_deref() == Some("Error") {
            ("value", &["type", "value", "message"])
        } else if kind_prop.as_string().as_deref() == Some("error") {
            ("code", &["kind", "code", "message"])
        } else {
            return Ok(None);
        };

    let object: &js_sys::Object = value.unchecked_ref();
    for key in js_sys::Object::keys(object).iter() {
        let Some(key_str) = key.as_string() else {
            continue;
        };
        if !allowed_keys.contains(&key_str.as_str()) {
            return Err(js_type_error(format!(
                "unexpected error object key `{key_str}`; expected one of {}",
                allowed_keys.join(", ")
            )));
        }
    }

    let code_val = js_sys::Reflect::get(value, &JsValue::from_str(code_prop))?;
    let code = code_val.as_string().ok_or_else(|| {
        js_type_error(format!(
            "error object requires a string `{code_prop}` (e.g. \"#CIRC!\")"
        ))
    })?;
    let kind = ExcelErrorKind::try_parse(&code)
        .ok_or_else(|| js_type_error(format!("unknown Excel error code: {code:?}")))?;
    let mut err = ExcelError::new(kind);

    let message_val = js_sys::Reflect::get(value, &JsValue::from_str("message"))?;
    if !message_val.is_undefined() && !message_val.is_null() {
        let msg = message_val
            .as_string()
            .ok_or_else(|| js_type_error("error object `message` must be a string"))?;
        err = err.with_message(msg);
    }

    Ok(Some(err))
}

pub(crate) fn js_to_scalar_literal(value: &JsValue) -> Result<formualizer::LiteralValue, JsValue> {
    use formualizer::LiteralValue;

    if value.is_null() || value.is_undefined() {
        return Ok(LiteralValue::Empty);
    }

    if let Some(b) = value.as_bool() {
        return Ok(LiteralValue::Boolean(b));
    }

    if let Some(s) = value.as_string() {
        return Ok(LiteralValue::Text(s));
    }

    if let Some(n) = value.as_f64() {
        if n == 0.0 && n.is_sign_negative() {
            return Ok(LiteralValue::Number(n));
        }
        if n.fract() == 0.0 && n.is_finite() && n >= i64::MIN as f64 && n <= i64::MAX as f64 {
            return Ok(LiteralValue::Int(n as i64));
        }
        return Ok(LiteralValue::Number(n));
    }

    if value.is_bigint() {
        const MAX_SAFE_I64: i64 = 1_i64 << 53;
        let text = js_sys::BigInt::from(value.clone())
            .to_string(10)
            .ok()
            .and_then(|s| s.as_string())
            .ok_or_else(|| js_type_error("failed to convert BigInt cell value"))?;
        let parsed = text.parse::<i64>().map_err(|_| {
            js_type_error(format!(
                "BigInt value {text} exceeds exact IEEE-754 f64 range (±2^53); cast explicitly to string or number"
            ))
        })?;
        if !(-MAX_SAFE_I64..=MAX_SAFE_I64).contains(&parsed) {
            return Err(js_type_error(format!(
                "BigInt value {parsed} exceeds exact IEEE-754 f64 range (±2^53); cast explicitly to string or number"
            )));
        }
        return Ok(LiteralValue::Number(parsed as f64));
    }

    if js_sys::Array::is_array(value) {
        return Err(js_type_error(
            "nested arrays are not valid scalar cell values",
        ));
    }

    if let Some(date) = value.dyn_ref::<js_sys::Date>() {
        let ms = date.get_time();
        if !ms.is_finite() {
            return Ok(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Num)));
        }
        let Some(dt_utc) = chrono::DateTime::from_timestamp_millis(ms as i64) else {
            return Ok(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Num)));
        };
        let naive = dt_utc.naive_utc();
        if naive.time() == chrono::NaiveTime::MIN {
            return Ok(LiteralValue::Date(naive.date()));
        }
        return Ok(LiteralValue::DateTime(naive));
    }

    if let Some(err) = parse_js_error_object(value)? {
        return Ok(LiteralValue::Error(err));
    }

    Err(js_type_error(
        "unsupported cell value: expected null, undefined, boolean, number, string, Date, or error object ({ type: 'Error', value } or { kind: 'error', code })",
    ))
}

pub(crate) fn js_to_literal(value: &JsValue) -> Result<formualizer::LiteralValue, JsValue> {
    use formualizer::LiteralValue;

    if js_sys::Array::is_array(value) {
        let arr = js_sys::Array::from(value);
        let has_nested_rows = arr.iter().any(|item| js_sys::Array::is_array(&item));

        if has_nested_rows {
            let mut rows = Vec::with_capacity(arr.length() as usize);
            for item in arr.iter() {
                if js_sys::Array::is_array(&item) {
                    let row_arr = js_sys::Array::from(&item);
                    let mut row = Vec::with_capacity(row_arr.length() as usize);
                    for cell in row_arr.iter() {
                        row.push(js_to_scalar_literal(&cell)?);
                    }
                    rows.push(row);
                } else {
                    rows.push(vec![js_to_scalar_literal(&item)?]);
                }
            }
            return Ok(LiteralValue::Array(rows));
        }

        let mut row = Vec::with_capacity(arr.length() as usize);
        for cell in arr.iter() {
            row.push(js_to_scalar_literal(&cell)?);
        }
        return Ok(LiteralValue::Array(vec![row]));
    }

    js_to_scalar_literal(value)
}

pub(crate) enum BindingValue {
    Empty,
    Boolean(bool),
    Number(f64),
    Text(String),
    Array(Vec<Vec<BindingValue>>),
    Date(String),
    DateTime(String),
    Time(String),
    Duration(String),
    Pending,
    Error {
        display: String,
        code: String,
        message: Option<String>,
    },
}

pub(crate) fn binding_value(value: &formualizer::LiteralValue) -> BindingValue {
    match value {
        formualizer::LiteralValue::Empty => BindingValue::Empty,
        formualizer::LiteralValue::Boolean(value) => BindingValue::Boolean(*value),
        formualizer::LiteralValue::Int(value) => BindingValue::Number(*value as f64),
        formualizer::LiteralValue::Number(value) => BindingValue::Number(*value),
        formualizer::LiteralValue::Text(value) => BindingValue::Text(value.clone()),
        formualizer::LiteralValue::Array(rows) => BindingValue::Array(
            rows.iter()
                .map(|row| row.iter().map(binding_value).collect())
                .collect(),
        ),
        formualizer::LiteralValue::Date(value) => BindingValue::Date(value.to_string()),
        formualizer::LiteralValue::DateTime(value) => BindingValue::DateTime(value.to_string()),
        formualizer::LiteralValue::Time(value) => BindingValue::Time(value.to_string()),
        formualizer::LiteralValue::Duration(value) => BindingValue::Duration(format!("{value:?}")),
        formualizer::LiteralValue::Pending => BindingValue::Pending,
        formualizer::LiteralValue::Error(error) => BindingValue::Error {
            display: error.to_string(),
            code: error.kind.to_string(),
            message: error.message().map(str::to_owned),
        },
    }
}

fn binding_value_to_js(value: BindingValue) -> JsValue {
    match value {
        BindingValue::Empty => JsValue::NULL,
        BindingValue::Boolean(value) => JsValue::from_bool(value),
        BindingValue::Number(value) => JsValue::from_f64(value),
        BindingValue::Text(value)
        | BindingValue::Date(value)
        | BindingValue::DateTime(value)
        | BindingValue::Time(value)
        | BindingValue::Duration(value) => JsValue::from_str(&value),
        BindingValue::Array(rows) => {
            let outer = js_sys::Array::new();
            for row in rows {
                let array = js_sys::Array::new();
                for cell in row {
                    array.push(&binding_value_to_js(cell));
                }
                outer.push(&array);
            }
            outer.into()
        }
        BindingValue::Pending => JsValue::from_str("Pending"),
        BindingValue::Error { display, .. } => JsValue::from_str(&display),
    }
}

pub(crate) fn literal_to_js(value: &formualizer::LiteralValue) -> JsValue {
    match value {
        formualizer::LiteralValue::Date(date) => {
            let milliseconds = date
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp_millis();
            js_sys::Date::new(&JsValue::from_f64(milliseconds as f64)).into()
        }
        formualizer::LiteralValue::DateTime(datetime) => {
            let milliseconds = datetime.and_utc().timestamp_millis();
            js_sys::Date::new(&JsValue::from_f64(milliseconds as f64)).into()
        }
        _ => binding_value_to_js(binding_value(value)),
    }
}

fn set(obj: &js_sys::Object, key: &str, value: JsValue) -> Result<(), JsValue> {
    js_sys::Reflect::set(obj, &JsValue::from_str(key), &value)
        .map(|_| ())
        .map_err(|err| js_error_with_cause(format!("failed to set `{key}`"), err))
}

const PACKED_MODE_DENSE_ROW_MAJOR: u8 = 0;
const PACKED_MODE_DENSE_COL_MAJOR: u8 = 1;
const PACKED_MODE_SPARSE: u8 = 2;
const WIRE_TAG_EMPTY: u8 = 0;
const WIRE_TAG_NUMBER: u8 = 1;
const WIRE_TAG_SKIP: u8 = 255;

fn write_range_report_to_js(
    report: formualizer::workbook::WriteRangeReport,
) -> Result<JsValue, JsValue> {
    let obj = js_sys::Object::new();
    set(&obj, "startRow", JsValue::from_f64(report.start_row as f64))?;
    set(&obj, "startCol", JsValue::from_f64(report.start_col as f64))?;
    set(&obj, "endRow", JsValue::from_f64(report.end_row as f64))?;
    set(&obj, "endCol", JsValue::from_f64(report.end_col as f64))?;
    set(
        &obj,
        "historyCleared",
        JsValue::from_bool(report.history_cleared),
    )?;
    Ok(obj.into())
}

#[cfg(feature = "arrow-ipc")]
fn format_arrow_ipc_error(err: impl std::fmt::Display) -> JsValue {
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("compression")
        || lower.contains("lz4")
        || lower.contains("zstd")
        || lower.contains("codec")
    {
        js_error(format!(
            "Arrow IPC batch uses compression which is disabled in the WASM `arrow-ipc` build (uncompressed IPC streams/files are supported): {msg}"
        ))
    } else {
        js_error(format!("Arrow IPC decode failed: {msg}"))
    }
}

#[cfg(feature = "arrow-ipc")]
fn parse_arrow_ipc_headers_option(options: Option<JsValue>) -> Result<bool, JsValue> {
    let Some(val) = options else {
        return Ok(false);
    };
    if val.is_null() || val.is_undefined() {
        return Ok(false);
    }
    reject_unknown_keys(&val, "setArrowIpc", &["headers"])?;
    let headers_val = js_sys::Reflect::get(&val, &JsValue::from_str("headers"))?;
    if headers_val.is_undefined() {
        return Ok(false);
    }
    headers_val
        .as_bool()
        .ok_or_else(|| js_type_error("setArrowIpc: `headers` must be a boolean"))
}

#[wasm_bindgen(typescript_custom_section)]
const TABLE_TYPESCRIPT: &'static str = r#"
/** Shape accepted by `Workbook.addTable`. */
export interface TableDefinition {
  /** Table name used by structured references, e.g. `Table1[Amount]`. */
  name: string;
  /** Sheet containing the table. */
  sheet: string;
  /** `[firstRow, firstCol, lastRow, lastCol]`, 1-based and inclusive, covering
   *  the header row when `headerRow` is true. */
  range: [number, number, number, number];
  /** Column names; must match the width of `range`. */
  headers: string[];
  /** Whether the first row of `range` is a header row. Defaults to `true`. */
  headerRow?: boolean;
  /** Whether the last row of `range` is a totals row. Defaults to `false`. */
  totalsRow?: boolean;
}

/** Shape returned by `Workbook.getTables`. */
export interface TableMetadata {
  name: string;
  sheet: string;
  range: [number, number, number, number];
  headers: string[];
  headerRow: boolean;
  totalsRow: boolean;
}
"#;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(typescript_type = "TableDefinition")]
    pub type TableDefinitionValue;

    #[wasm_bindgen(typescript_type = "TableMetadata[]")]
    pub type TableMetadataArray;
}

/// Reject own enumerable keys that are not in `allowed`.
pub(crate) fn reject_unknown_keys(
    value: &JsValue,
    context: &str,
    allowed: &[&str],
) -> Result<(), JsValue> {
    if !value.is_object() {
        return Err(js_error(format!("{context}: expected an object")));
    }
    let object: &js_sys::Object = value.unchecked_ref();
    for key in js_sys::Object::keys(object).iter() {
        let Some(key) = key.as_string() else { continue };
        if !allowed.contains(&key.as_str()) {
            return Err(js_error(format!(
                "{context}: unknown field `{key}`; expected one of {}",
                allowed.join(", ")
            )));
        }
    }
    Ok(())
}

/// Shape accepted by `Workbook.addTable`.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct JsTableDefinition {
    name: String,
    sheet: String,
    /// `[firstRow, firstCol, lastRow, lastCol]`, 1-based and inclusive.
    range: (u32, u32, u32, u32),
    headers: Vec<String>,
    #[serde(default = "js_table_header_row_default")]
    header_row: bool,
    #[serde(default)]
    totals_row: bool,
}

fn js_table_header_row_default() -> bool {
    true
}

fn parse_eval_plan_options(raw: Option<JsValue>) -> Result<JsEvalPlanOptions, JsValue> {
    if let Some(value) = raw {
        if value.is_null() || value.is_undefined() {
            Ok(JsEvalPlanOptions::default())
        } else {
            serde_wasm_bindgen::from_value::<JsEvalPlanOptions>(value)
                .map_err(|err| js_error(format!("invalid eval plan options: {err}")))
        }
    } else {
        Ok(JsEvalPlanOptions::default())
    }
}

fn eval_plan_to_js(plan: &formualizer::EvalPlan) -> Result<JsValue, JsValue> {
    let obj = js_sys::Object::new();
    set(
        &obj,
        "total_vertices_to_evaluate",
        JsValue::from_f64(plan.total_vertices_to_evaluate as f64),
    )?;
    let layers = js_sys::Array::new();
    for layer in &plan.layers {
        let entry = js_sys::Object::new();
        set(
            &entry,
            "vertex_count",
            JsValue::from_f64(layer.vertex_count as f64),
        )?;
        set(
            &entry,
            "parallel_eligible",
            JsValue::from_bool(layer.parallel_eligible),
        )?;
        let sample_cells = js_sys::Array::new();
        for cell in &layer.sample_cells {
            sample_cells.push(&JsValue::from_str(cell));
        }
        set(&entry, "sample_cells", sample_cells.into())?;
        layers.push(&entry);
    }
    set(&obj, "layers", layers.into())?;
    set(
        &obj,
        "cycles_detected",
        JsValue::from_f64(plan.cycles_detected as f64),
    )?;
    set(
        &obj,
        "dirty_count",
        JsValue::from_f64(plan.dirty_count as f64),
    )?;
    set(
        &obj,
        "volatile_count",
        JsValue::from_f64(plan.volatile_count as f64),
    )?;
    set(
        &obj,
        "parallel_enabled",
        JsValue::from_bool(plan.parallel_enabled),
    )?;
    set(
        &obj,
        "estimated_parallel_layers",
        JsValue::from_f64(plan.estimated_parallel_layers as f64),
    )?;
    let targets = js_sys::Array::new();
    for cell in &plan.target_cells {
        targets.push(&JsValue::from_str(cell));
    }
    set(&obj, "target_cells", targets.into())?;
    Ok(obj.into())
}

#[wasm_bindgen]
pub struct Workbook {
    pub(crate) inner: Arc<RwLock<formualizer::workbook::Workbook>>,
    pub(crate) job_generation: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) driver_generation: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) cancel_flag: Arc<std::sync::atomic::AtomicBool>,
    callback_ids: Arc<RwLock<BTreeMap<String, u64>>>,
}

impl Default for Workbook {
    fn default() -> Self {
        Self {
            inner: Arc::new(RwLock::new(formualizer::workbook::Workbook::new())),
            job_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            driver_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            cancel_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            callback_ids: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }
}

impl Clone for Workbook {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            job_generation: Arc::clone(&self.job_generation),
            driver_generation: Arc::clone(&self.driver_generation),
            cancel_flag: Arc::clone(&self.cancel_flag),
            callback_ids: Arc::clone(&self.callback_ids),
        }
    }
}

impl Drop for Workbook {
    fn drop(&mut self) {
        if Arc::strong_count(&self.callback_ids) != 1 {
            return;
        }

        let mut ids = match self.callback_ids.write() {
            Ok(ids) => ids,
            Err(_) => return,
        };

        for callback_id in ids.values().copied().collect::<Vec<_>>() {
            unregister_js_callback(callback_id);
        }
        ids.clear();
    }
}

impl Workbook {
    /// A handle on a workbook the core built.
    #[cfg(feature = "xlsx-recalc")]
    pub(crate) fn from_core(workbook: formualizer::workbook::Workbook) -> Self {
        Self {
            inner: Arc::new(RwLock::new(workbook)),
            job_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            driver_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            cancel_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            callback_ids: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }
}

#[wasm_bindgen]
impl Workbook {
    /// Construct an empty workbook, optionally with load options, e.g.
    /// `{ cyclePolicy: "iterate", iterateMaxIterations: 50 }` to enable
    /// iterative calculation for circular references (RFC #113, spec §2).
    ///
    /// `new Workbook()` (no arguments) behaves exactly as before: the
    /// missing/undefined/null options map to the default interactive config.
    #[wasm_bindgen(constructor)]
    pub fn new(options: Option<JsValue>) -> Result<Workbook, JsValue> {
        let cfg = workbook_config_from_options(options)?;
        Ok(Workbook {
            inner: Arc::new(RwLock::new(
                formualizer::workbook::Workbook::new_with_config(cfg),
            )),
            job_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            driver_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            cancel_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            callback_ids: Arc::new(RwLock::new(BTreeMap::new())),
        })
    }

    /// Construct from a JSON workbook string (feature: json)
    #[wasm_bindgen(js_name = "fromJson")]
    pub fn from_json(json: String) -> Result<Workbook, JsValue> {
        Self::from_json_with_options(json, None)
    }

    /// Construct from a JSON workbook string with options, e.g.
    /// `{ spanEvaluation: true }` to opt into experimental FormulaPlane spans.
    #[wasm_bindgen(js_name = "fromJsonWithOptions")]
    pub fn from_json_with_options(
        json: String,
        options: Option<JsValue>,
    ) -> Result<Workbook, JsValue> {
        #[cfg(feature = "json")]
        {
            use formualizer::workbook::backends::JsonAdapter;
            use formualizer::workbook::traits::SpreadsheetReader;
            let cfg = workbook_config_from_options(options)?;
            let adapter = <JsonAdapter as SpreadsheetReader>::open_bytes(json.into_bytes())
                .map_err(|e| js_error(format!("open failed: {e}")))?;
            let wb = formualizer::workbook::Workbook::from_reader(
                adapter,
                formualizer::workbook::LoadStrategy::EagerAll,
                cfg,
            )
            .map_err(|e| js_error(format!("load failed: {e}")))?;
            Ok(Workbook {
                inner: Arc::new(RwLock::new(wb)),
                job_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                driver_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                cancel_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                callback_ids: Arc::new(RwLock::new(BTreeMap::new())),
            })
        }
        #[cfg(not(feature = "json"))]
        {
            let _ = (json, options);
            Err(js_error("json feature not enabled"))
        }
    }

    /// Construct from XLSX bytes using the native Compatible reader.
    #[wasm_bindgen(js_name = "fromXlsxBytes")]
    pub fn from_xlsx_bytes(bytes: Vec<u8>) -> Result<Workbook, JsValue> {
        Self::from_xlsx_bytes_with_options(bytes, None)
    }

    /// Construct from XLSX bytes with options, e.g. `{ backend: "native" }`
    /// for the native reader, or `{ spanEvaluation: true }` for spans.
    /// Native is the default; `calamine` is a compatibility alias.
    /// `loadLimits` accepts optional maxInputBytes, maxEntries, maxExpandedBytes,
    /// maxPartBytes and maxXmlDepth non-negative safe integers within host width.
    /// Partial limits inherit Rust defaults; zero means zero. Unknown keys fail.
    /// Limits apply before core admission, after the JS-to-WASM byte transfer.
    #[wasm_bindgen(js_name = "fromXlsxBytesWithOptions")]
    pub fn from_xlsx_bytes_with_options(
        bytes: Vec<u8>,
        options: Option<JsValue>,
    ) -> Result<Workbook, JsValue> {
        let parsed = parse_workbook_load_options(options)?;
        #[cfg(not(any(feature = "calamine", feature = "xlsx-recalc")))]
        {
            let _ = bytes;
            match parsed.backend.as_deref().unwrap_or("native") {
                "calamine" => Err(js_error("calamine feature not enabled")),
                "native" => Err(js_error("native backend requires the xlsx-recalc feature")),
                other => Err(js_error(format!(
                    "invalid XLSX backend: {other}. Use 'calamine' or 'native'."
                ))),
            }
        }
        #[cfg(any(feature = "calamine", feature = "xlsx-recalc"))]
        {
            let wb = match parsed.backend.as_deref().unwrap_or("native") {
                "native" | "calamine" => {
                    #[cfg(feature = "xlsx-recalc")]
                    {
                        use formualizer::workbook::backends::NativeXlsxAdapter;
                        let limits = parsed
                            .load_limits
                            .as_ref()
                            .map(JsXlsxLoadLimits::core_limits)
                            .unwrap_or_default();
                        let cfg = workbook_config_from_parsed(&parsed)?;
                        // wasm-bindgen has already transferred the input Vec;
                        // limits apply before core admission, not that transfer.
                        let adapter = NativeXlsxAdapter::open_bytes_with_limits(bytes, limits)
                            .map_err(|e| js_error(format!("open failed: {e}")))?;
                        formualizer::workbook::Workbook::from_reader(
                            adapter,
                            formualizer::workbook::LoadStrategy::EagerAll,
                            cfg,
                        )
                        .map_err(|e| js_error(format!("load failed: {e}")))?
                    }
                    #[cfg(not(feature = "xlsx-recalc"))]
                    return Err(js_error("native backend requires the xlsx-recalc feature"));
                }
                other => {
                    return Err(js_error(format!(
                        "invalid XLSX backend: {other}. Use 'calamine' or 'native'."
                    )));
                }
            };
            Ok(Workbook {
                inner: Arc::new(RwLock::new(wb)),
                job_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                driver_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                cancel_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                callback_ids: Arc::new(RwLock::new(BTreeMap::new())),
            })
        }
    }

    #[wasm_bindgen(js_name = "addSheet")]
    pub fn add_sheet(&self, name: String) -> Result<(), JsValue> {
        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .add_sheet(&name)
            .map_err(|e| js_error(format!("add_sheet failed: {e}")))
    }

    #[wasm_bindgen(js_name = "sheetNames")]
    pub fn sheet_names(&self) -> Result<js_sys::Array, JsValue> {
        let arr = js_sys::Array::new();
        let names = self
            .inner
            .try_read()
            .map_err(crate::recalc::lock_error)?
            .sheet_names();
        for s in names.into_iter() {
            arr.push(&JsValue::from_str(&s));
        }
        Ok(arr)
    }

    /// Register a workbook-local custom function backed by a JavaScript callback.
    #[wasm_bindgen(js_name = "registerFunction")]
    pub fn register_function(
        &self,
        name: String,
        callback: js_sys::Function,
        options: Option<JsValue>,
    ) -> Result<(), JsValue> {
        let canonical_name = normalize_custom_function_name(&name)?;
        let options = parse_custom_function_options(options)?;
        let callback_id;
        {
            // Locked first: a refused lock leaves no callback registered.
            let mut wb = self.inner.try_write().map_err(crate::recalc::lock_error)?;
            callback_id = register_js_callback(callback);
            let handler = Arc::new(JsCustomFnHandler::new(callback_id));
            if let Err(err) = wb.register_custom_function(&name, options, handler) {
                unregister_js_callback(callback_id);
                return Err(js_error(format!(
                    "register_function failed for {canonical_name}: {err}"
                )));
            }
        }

        let mut callback_ids = match self.callback_ids.write() {
            Ok(ids) => ids,
            Err(_) => {
                unregister_js_callback(callback_id);
                let _ = self
                    .inner
                    .try_write()
                    .map_err(crate::recalc::lock_error)?
                    .unregister_custom_function(&name);
                return Err(js_error("failed to lock callback registry for write"));
            }
        };
        if let Some(previous_id) = callback_ids.insert(canonical_name, callback_id) {
            unregister_js_callback(previous_id);
        }

        Ok(())
    }

    /// Unregister a previously registered workbook-local custom function.
    #[wasm_bindgen(js_name = "unregisterFunction")]
    pub fn unregister_function(&self, name: String) -> Result<(), JsValue> {
        let canonical_name = normalize_custom_function_name(&name)?;

        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .unregister_custom_function(&name)
            .map_err(|err| js_error(format!("unregister_function failed for {name}: {err}")))?;

        if let Some(callback_id) = self
            .callback_ids
            .write()
            .map_err(|_| js_error("failed to lock callback registry for write"))?
            .remove(&canonical_name)
        {
            unregister_js_callback(callback_id);
        }

        Ok(())
    }

    /// List workbook-local custom functions and metadata.
    #[wasm_bindgen(js_name = "listFunctions")]
    pub fn list_functions(&self) -> Result<js_sys::Array, JsValue> {
        let wb = self.inner.try_read().map_err(crate::recalc::lock_error)?;

        let out = js_sys::Array::new();
        for info in wb.list_custom_functions() {
            let obj = js_sys::Object::new();
            set(&obj, "name", JsValue::from_str(&info.name))?;
            set(
                &obj,
                "minArgs",
                JsValue::from_f64(info.options.min_args as f64),
            )?;
            if let Some(max_args) = info.options.max_args {
                set(&obj, "maxArgs", JsValue::from_f64(max_args as f64))?;
            } else {
                set(&obj, "maxArgs", JsValue::NULL)?;
            }
            set(&obj, "volatile", JsValue::from_bool(info.options.volatile))?;
            set(
                &obj,
                "threadSafe",
                JsValue::from_bool(info.options.thread_safe),
            )?;
            set(
                &obj,
                "deterministic",
                JsValue::from_bool(info.options.deterministic),
            )?;
            set(
                &obj,
                "allowOverrideBuiltin",
                JsValue::from_bool(info.options.allow_override_builtin),
            )?;
            out.push(&obj);
        }

        Ok(out)
    }

    /// Define a native table over cells that already exist.
    ///
    /// `definition` is `{ name, sheet, range: [firstRow, firstCol, lastRow,
    /// lastCol], headers: string[], headerRow?: boolean, totalsRow?: boolean }`.
    /// `range` is 1-based and inclusive, and covers the header row when
    /// `headerRow` is true (default `true`); `totalsRow` defaults to `false`.
    ///
    /// Tables are metadata over existing cells, so populate the region first.
    /// Unknown keys are rejected rather than ignored.
    #[wasm_bindgen(js_name = "addTable")]
    pub fn add_table(&self, definition: TableDefinitionValue) -> Result<(), JsValue> {
        let definition: JsValue = definition.into();
        // serde's `deny_unknown_fields` does not fire through serde_wasm_bindgen,
        // and a silently ignored key is exactly the failure this API is meant to
        // avoid, so the keys are checked explicitly.
        reject_unknown_keys(
            &definition,
            "addTable",
            &[
                "name",
                "sheet",
                "range",
                "headers",
                "headerRow",
                "totalsRow",
            ],
        )?;
        let definition: JsTableDefinition = serde_wasm_bindgen::from_value(definition)
            .map_err(|err| js_error(format!("invalid table definition: {err}")))?;
        validate_table_range(definition.range)?;
        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .define_table(
                &definition.name,
                &definition.sheet,
                definition.range,
                definition.headers,
                definition.header_row,
                definition.totals_row,
            )
            .map_err(|e| js_error(format!("addTable failed: {e}")))
    }

    /// Metadata for every defined table, ordered by name.
    #[wasm_bindgen(js_name = "getTables")]
    pub fn get_tables(&self) -> Result<TableMetadataArray, JsValue> {
        let wb = self.inner.try_read().map_err(crate::recalc::lock_error)?;
        let out = js_sys::Array::new();
        for table in wb.tables() {
            let obj = js_sys::Object::new();
            set(&obj, "name", JsValue::from_str(&table.name))?;
            set(&obj, "sheet", JsValue::from_str(&table.sheet))?;
            let range = js_sys::Array::new();
            range.push(&JsValue::from_f64(table.start_row as f64));
            range.push(&JsValue::from_f64(table.start_col as f64));
            range.push(&JsValue::from_f64(table.end_row as f64));
            range.push(&JsValue::from_f64(table.end_col as f64));
            set(&obj, "range", range.into())?;
            let headers = js_sys::Array::new();
            for header in &table.headers {
                headers.push(&JsValue::from_str(header));
            }
            set(&obj, "headers", headers.into())?;
            set(&obj, "headerRow", JsValue::from_bool(table.header_row))?;
            set(&obj, "totalsRow", JsValue::from_bool(table.totals_row))?;
            out.push(&obj);
        }
        Ok(out.unchecked_into())
    }

    #[wasm_bindgen(js_name = "getNamedRanges")]
    pub fn get_named_ranges(&self, sheet: Option<String>) -> Result<js_sys::Array, JsValue> {
        let wb = self.inner.try_read().map_err(crate::recalc::lock_error)?;
        let engine = wb.engine();

        let entries = if let Some(sheet_name) = sheet.as_deref() {
            let sheet_id = engine
                .sheet_id(sheet_name)
                .ok_or_else(|| js_error(format!("Sheet not found: {sheet_name}")))?;
            engine.named_ranges_snapshot_for_sheet(sheet_id)
        } else {
            engine.named_ranges_snapshot()
        };

        let out = js_sys::Array::new();
        for entry in entries {
            let obj = js_sys::Object::new();
            set(&obj, "name", JsValue::from_str(&entry.name))?;

            match entry.scope {
                formualizer::eval::engine::named_range::NameScope::Workbook => {
                    set(&obj, "scope", JsValue::from_str("workbook"))?;
                    set(&obj, "scope_sheet", JsValue::NULL)?;
                }
                formualizer::eval::engine::named_range::NameScope::Sheet(sheet_id) => {
                    set(&obj, "scope", JsValue::from_str("sheet"))?;
                    set(
                        &obj,
                        "scope_sheet",
                        JsValue::from_str(engine.sheet_name(sheet_id)),
                    )?;
                }
            }

            match entry.definition {
                formualizer::eval::engine::named_range::NamedDefinition::Cell(cell) => {
                    set(&obj, "kind", JsValue::from_str("cell"))?;
                    set(
                        &obj,
                        "sheet",
                        JsValue::from_str(engine.sheet_name(cell.sheet_id)),
                    )?;
                    let row = cell.coord.row() + 1;
                    let col = cell.coord.col() + 1;
                    set(&obj, "start_row", JsValue::from_f64(row as f64))?;
                    set(&obj, "start_col", JsValue::from_f64(col as f64))?;
                    set(&obj, "end_row", JsValue::from_f64(row as f64))?;
                    set(&obj, "end_col", JsValue::from_f64(col as f64))?;
                }
                formualizer::eval::engine::named_range::NamedDefinition::Range(range) => {
                    set(&obj, "kind", JsValue::from_str("range"))?;
                    set(
                        &obj,
                        "start_sheet",
                        JsValue::from_str(engine.sheet_name(range.start.sheet_id)),
                    )?;
                    set(
                        &obj,
                        "end_sheet",
                        JsValue::from_str(engine.sheet_name(range.end.sheet_id)),
                    )?;
                    set(
                        &obj,
                        "start_row",
                        JsValue::from_f64((range.start.coord.row() + 1) as f64),
                    )?;
                    set(
                        &obj,
                        "start_col",
                        JsValue::from_f64((range.start.coord.col() + 1) as f64),
                    )?;
                    set(
                        &obj,
                        "end_row",
                        JsValue::from_f64((range.end.coord.row() + 1) as f64),
                    )?;
                    set(
                        &obj,
                        "end_col",
                        JsValue::from_f64((range.end.coord.col() + 1) as f64),
                    )?;
                    if range.start.sheet_id == range.end.sheet_id {
                        set(
                            &obj,
                            "sheet",
                            JsValue::from_str(engine.sheet_name(range.start.sheet_id)),
                        )?;
                    }
                }
                formualizer::eval::engine::named_range::NamedDefinition::Literal(value) => {
                    set(&obj, "kind", JsValue::from_str("literal"))?;
                    set(&obj, "value", literal_to_js(&value))?;
                }
                formualizer::eval::engine::named_range::NamedDefinition::Formula { .. } => {
                    set(&obj, "kind", JsValue::from_str("formula"))?;
                }
            }

            out.push(&obj);
        }

        Ok(out)
    }

    /// Get a sheet facade by name (creates if missing)
    #[wasm_bindgen(js_name = "sheet")]
    pub fn sheet(&self, name: String) -> Result<Sheet, JsValue> {
        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .add_sheet(&name)
            .map_err(|e| js_error(format!("failed to ensure sheet exists: {e}")))?;

        Ok(Sheet {
            wb: self.inner.clone(),
            driver_generation: Arc::clone(&self.driver_generation),
            name,
        })
    }

    /// Choose temporal output as native JS dates (default) or numeric serials.
    ///
    /// A workbook from `Workbook.openPreserving` reads dates and times as
    /// serial numbers (what an XLSX cache stores): `"native"` throws there and
    /// changes nothing, while `"serial"` is accepted and keeps the source
    /// attached.
    #[wasm_bindgen(js_name = "setTemporalEgress")]
    pub fn set_temporal_egress(&self, policy: String) -> Result<(), JsValue> {
        let policy = match policy.to_ascii_lowercase().as_str() {
            "native" => formualizer::eval::engine::TemporalEgress::Native,
            "serial" => formualizer::eval::engine::TemporalEgress::Serial,
            _ => return Err(js_error("temporal egress must be 'native' or 'serial'")),
        };
        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .set_temporal_egress(policy)
            .map_err(workbook_error_to_js)
    }

    #[wasm_bindgen(js_name = "setValue")]
    pub fn set_value(
        &self,
        sheet: String,
        row: u32,
        col: u32,
        value: JsValue,
    ) -> Result<(), JsValue> {
        validate_cell_coords(row, col)?;

        let lv = js_to_scalar_literal(&value)?;
        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .set_value(&sheet, row, col, lv)
            .map_err(|e| js_error(format!("set_value failed for {sheet}!R{row}C{col}: {e}")))
    }

    #[wasm_bindgen(js_name = "setFormula")]
    pub fn set_formula(
        &self,
        sheet: String,
        row: u32,
        col: u32,
        formula: String,
    ) -> Result<(), JsValue> {
        validate_cell_coords(row, col)?;

        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .set_formula(&sheet, row, col, &formula)
            .map_err(|e| js_error(format!("set_formula failed for {sheet}!R{row}C{col}: {e}")))
    }

    #[wasm_bindgen(js_name = "evaluateCell")]
    pub fn evaluate_cell(&self, sheet: String, row: u32, col: u32) -> Result<JsValue, JsValue> {
        validate_cell_coords(row, col)?;

        let result = {
            let mut wb = self.inner.try_write().map_err(crate::recalc::lock_error)?;
            if self
                .driver_generation
                .load(std::sync::atomic::Ordering::SeqCst)
                != 0
            {
                Err(formualizer::workbook::IoError::Engine(
                    recalc_job_active_error(),
                ))
            } else {
                wb.evaluate_cell(&sheet, row, col)
            }
        };
        let v = result.map_err(workbook_error_to_js)?;
        Ok(literal_to_js(&v))
    }

    #[wasm_bindgen(js_name = "evaluateAll")]
    pub fn evaluate_all(&self) -> Result<(), JsValue> {
        self.evaluate_all_with_progress(None)
    }

    /// Evaluate everything pending, as `evaluateAll()` does, and report progress.
    ///
    /// `onProgress(done, total)` is called about 5 to 10 times a second from
    /// inside this call, with `done` never decreasing and never above `total`,
    /// and a last call with `done === total` on success. `total` can grow once
    /// or twice. If it throws, the evaluation still finishes, the workbook
    /// stays complete and usable, and the first error is thrown afterwards. It
    /// must not call this workbook (the workbook is busy: the call fails with
    /// `REENTRANT_CALL`); `cancel()` is allowed.
    #[wasm_bindgen(js_name = "evaluateAllWithProgress")]
    #[allow(non_snake_case)]
    pub fn evaluate_all_with_progress(
        &self,
        onProgress: Option<js_sys::Function>,
    ) -> Result<(), JsValue> {
        let mut wb = self.inner.try_write().map_err(crate::recalc::lock_error)?;
        if wb.has_active_recalc_job()
            || self
                .driver_generation
                .load(std::sync::atomic::Ordering::SeqCst)
                != 0
        {
            drop(wb);
            return Err(workbook_error_to_js(
                formualizer::workbook::IoError::Engine(recalc_job_active_error()),
            ));
        }
        self.cancel_flag
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let thrown: Arc<std::sync::Mutex<Option<OnlyThread<JsValue>>>> = Arc::default();
        let callback = onProgress.map(|function| {
            let function = OnlyThread(function);
            let slot = thrown.clone();
            Box::new(move |done: u64, total: u64| -> Result<(), ExcelError> {
                match function.0.call2(
                    &JsValue::UNDEFINED,
                    &JsValue::from_f64(done as f64),
                    &JsValue::from_f64(total as f64),
                ) {
                    Ok(_) => Ok(()),
                    Err(error) => {
                        slot.lock().unwrap().get_or_insert(OnlyThread(error));
                        Err(ExcelError::new(ExcelErrorKind::Value)
                            .with_message("progress callback threw".to_string()))
                    }
                }
            }) as formualizer::eval::engine::ProgressCallback
        });
        let cancel = formualizer::eval::engine::CancelToken::from_flag(self.cancel_flag.clone());
        let result = wb.with_progress(callback, |wb| wb.evaluate_all_cancellable(cancel));
        drop(wb);
        match result {
            Ok(_) => Ok(()),
            Err(error) => match thrown.lock().unwrap().take() {
                Some(OnlyThread(value)) => Err(value),
                None => Err(workbook_error_to_js(error)),
            },
        }
    }

    #[wasm_bindgen(js_name = "evaluateCells")]
    pub fn evaluate_cells(&self, targets: js_sys::Array) -> Result<js_sys::Array, JsValue> {
        let mut target_vec = Vec::with_capacity(targets.length() as usize);
        for i in 0..targets.length() {
            let item = targets.get(i);
            let arr: js_sys::Array = item.into();
            let sheet = arr
                .get(0)
                .as_string()
                .ok_or_else(|| js_error(format!("invalid sheet name at index {i}")))?;
            let row = parse_target_coord(arr.get(1).as_f64(), "row", i)?;
            let col = parse_target_coord(arr.get(2).as_f64(), "col", i)?;
            validate_cell_coords(row, col)?;
            target_vec.push((sheet, row, col));
        }

        let refs: Vec<(&str, u32, u32)> = target_vec
            .iter()
            .map(|(sheet, row, col)| (sheet.as_str(), *row, *col))
            .collect();

        let mut wb = self.inner.try_write().map_err(crate::recalc::lock_error)?;
        if wb.has_active_recalc_job()
            || self
                .driver_generation
                .load(std::sync::atomic::Ordering::SeqCst)
                != 0
        {
            drop(wb);
            return Err(workbook_error_to_js(
                formualizer::workbook::IoError::Engine(recalc_job_active_error()),
            ));
        }
        self.cancel_flag
            .store(false, std::sync::atomic::Ordering::SeqCst);

        let results = wb.evaluate_cells_cancellable(
            &refs,
            formualizer::eval::engine::CancelToken::from_flag(self.cancel_flag.clone()),
        );
        drop(wb);
        let results = results.map_err(workbook_error_to_js)?;

        let out = js_sys::Array::new();
        for v in results {
            out.push(&literal_to_js(&v));
        }
        Ok(out)
    }

    #[wasm_bindgen(js_name = "getEvalPlan")]
    pub fn get_eval_plan(
        &self,
        targets: js_sys::Array,
        options: Option<JsValue>,
    ) -> Result<JsValue, JsValue> {
        let mut target_vec = Vec::with_capacity(targets.length() as usize);
        for i in 0..targets.length() {
            let item = targets.get(i);
            let arr: js_sys::Array = item.into();
            let sheet = arr
                .get(0)
                .as_string()
                .ok_or_else(|| js_error(format!("invalid sheet name at index {i}")))?;
            let row = parse_target_coord(arr.get(1).as_f64(), "row", i)?;
            let col = parse_target_coord(arr.get(2).as_f64(), "col", i)?;
            validate_cell_coords(row, col)?;
            target_vec.push((sheet, row, col));
        }

        let refs: Vec<(&str, u32, u32)> = target_vec
            .iter()
            .map(|(s, r, c)| (s.as_str(), *r, *c))
            .collect();
        let options = parse_eval_plan_options(options)?;
        let build_graph_if_needed = options.build_graph_if_needed.unwrap_or(true);

        let mut wb = self.inner.try_write().map_err(crate::recalc::lock_error)?;
        let plan = wb
            .get_eval_plan_with_options(&refs, build_graph_if_needed)
            .map_err(|e| js_error(format!("get_eval_plan failed: {e}")))?;
        eval_plan_to_js(&plan)
    }

    #[wasm_bindgen]
    pub fn cancel(&self) {
        self.cancel_flag
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[wasm_bindgen(js_name = "resetCancel")]
    pub fn reset_cancel(&self) {
        self.cancel_flag
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    // ----- Changelog / Undo / Redo -----
    #[wasm_bindgen(js_name = "changelogEnabled")]
    pub fn changelog_enabled(&self) -> Result<bool, JsValue> {
        let wb = self.inner.try_read().map_err(crate::recalc::lock_error)?;
        Ok(wb.changelog_enabled())
    }

    #[wasm_bindgen(js_name = "canUndo")]
    pub fn can_undo(&self) -> Result<bool, JsValue> {
        let wb = self.inner.try_read().map_err(crate::recalc::lock_error)?;
        Ok(wb.can_undo())
    }

    #[wasm_bindgen(js_name = "canRedo")]
    pub fn can_redo(&self) -> Result<bool, JsValue> {
        let wb = self.inner.try_read().map_err(crate::recalc::lock_error)?;
        Ok(wb.can_redo())
    }

    #[wasm_bindgen(js_name = "setChangelogEnabled")]
    pub fn set_changelog_enabled(&self, enabled: bool) -> Result<(), JsValue> {
        let mut wb = self.inner.try_write().map_err(crate::recalc::lock_error)?;
        wb.set_changelog_enabled(enabled);
        Ok(())
    }

    #[wasm_bindgen(js_name = "beginAction")]
    pub fn begin_action(&self, description: String) -> Result<(), JsValue> {
        let mut wb = self.inner.try_write().map_err(crate::recalc::lock_error)?;
        wb.begin_action(description);
        Ok(())
    }

    #[wasm_bindgen(js_name = "endAction")]
    pub fn end_action(&self) -> Result<(), JsValue> {
        let mut wb = self.inner.try_write().map_err(crate::recalc::lock_error)?;
        wb.end_action();
        Ok(())
    }

    /// Undo the most recent workbook edit.
    ///
    /// Throws an error (`kind: "HistoryDisabled"`, `code: "HISTORY_DISABLED"`)
    /// if changelog recording is disabled and no explicit action journal is present.
    #[wasm_bindgen]
    pub fn undo(&self) -> Result<(), JsValue> {
        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .undo()
            .map_err(workbook_error_to_js)
    }

    /// Redo the most recently undone edit.
    ///
    /// Throws an error (`kind: "HistoryDisabled"`, `code: "HISTORY_DISABLED"`)
    /// if changelog recording is disabled and no explicit action journal is present.
    #[wasm_bindgen]
    pub fn redo(&self) -> Result<(), JsValue> {
        self.inner
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .redo()
            .map_err(workbook_error_to_js)
    }

    /// Telemetry from runtime SCC / iterative-calculation evaluation during
    /// the most recent evaluation request (RFC #113, spec §10).
    ///
    /// Mirrors the engine accessor of the same name: counters reset at the
    /// start of every evaluation request, so this always describes the LAST
    /// `evaluateAll()` / `evaluateCell(s)` call. All-zero when cycle
    /// detection is `"static"` or nothing cyclic was evaluated.
    #[wasm_bindgen(js_name = "lastCycleTelemetry")]
    pub fn last_cycle_telemetry(&self) -> Result<JsValue, JsValue> {
        let wb = self.inner.try_read().map_err(crate::recalc::lock_error)?;
        let t = wb.engine().last_cycle_telemetry();

        let obj = js_sys::Object::new();
        set(&obj, "staticSccs", JsValue::from_f64(t.static_sccs as f64))?;
        set(
            &obj,
            "phantomSccs",
            JsValue::from_f64(t.phantom_sccs as f64),
        )?;
        set(
            &obj,
            "liveCyclesWitnessed",
            JsValue::from_f64(t.live_cycles_witnessed as f64),
        )?;
        set(
            &obj,
            "circCellsStamped",
            JsValue::from_f64(t.circ_cells_stamped as f64),
        )?;
        set(
            &obj,
            "settlePassesTotal",
            JsValue::from_f64(t.settle_passes_total as f64),
        )?;
        set(
            &obj,
            "maxPassesSingleScc",
            JsValue::from_f64(t.max_passes_single_scc as f64),
        )?;
        set(
            &obj,
            "iteratedSccs",
            JsValue::from_f64(t.iterated_sccs as f64),
        )?;
        set(
            &obj,
            "convergedSccs",
            JsValue::from_f64(t.converged_sccs as f64),
        )?;
        set(&obj, "cappedSccs", JsValue::from_f64(t.capped_sccs as f64))?;
        set(
            &obj,
            "maxAbsDeltaAtStop",
            JsValue::from_f64(t.max_abs_delta_at_stop),
        )?;
        set(
            &obj,
            "nanConverged",
            JsValue::from_f64(t.nan_converged as f64),
        )?;
        set(&obj, "reusedSccs", JsValue::from_f64(t.reused_sccs as f64))?;
        set(
            &obj,
            "reusedSccMembers",
            JsValue::from_f64(t.reused_scc_members as f64),
        )?;
        // u128 -> u64 saturation mirrors the Python binding; the u64 -> f64
        // conversion is then lossless for any realistic duration.
        set(
            &obj,
            "elapsedMs",
            JsValue::from_f64(u64::try_from(t.elapsed_ms).unwrap_or(u64::MAX) as f64),
        )?;
        Ok(obj.into())
    }

    /// Internal helper exposing the workbook's active Excel date system (`"1900"` or `"1904"`)
    /// so JS/TS bulk packers convert JS `Date` values using the workbook's actual epoch.
    #[wasm_bindgen(js_name = "_dateSystem", skip_typescript)]
    pub fn date_system(&self) -> Result<String, JsValue> {
        let wb = self.inner.try_read().map_err(crate::recalc::lock_error)?;
        Ok(match wb.eval_config().date_system {
            formualizer::DateSystem::Excel1900 => "1900".to_string(),
            formualizer::DateSystem::Excel1904 => "1904".to_string(),
        })
    }

    pub(crate) fn inner_arc(&self) -> Arc<RwLock<formualizer::workbook::Workbook>> {
        Arc::clone(&self.inner)
    }
}

#[wasm_bindgen]
pub struct Sheet {
    wb: Arc<RwLock<formualizer::workbook::Workbook>>,
    driver_generation: Arc<std::sync::atomic::AtomicU64>,
    name: String,
}

#[wasm_bindgen]
impl Sheet {
    #[wasm_bindgen(js_name = "setValue")]
    pub fn set_value(&self, row: u32, col: u32, value: JsValue) -> Result<(), JsValue> {
        validate_cell_coords(row, col)?;

        let lv = js_to_scalar_literal(&value)?;
        self.wb
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .set_value(&self.name, row, col, lv)
            .map_err(|e| {
                js_error(format!(
                    "set_value failed for {sheet}!R{row}C{col}: {e}",
                    sheet = self.name
                ))
            })
    }

    #[wasm_bindgen(js_name = "setFormula")]
    pub fn set_formula(&self, row: u32, col: u32, formula: String) -> Result<(), JsValue> {
        validate_cell_coords(row, col)?;

        self.wb
            .try_write()
            .map_err(crate::recalc::lock_error)?
            .set_formula(&self.name, row, col, &formula)
            .map_err(|e| {
                js_error(format!(
                    "set_formula failed for {sheet}!R{row}C{col}: {e}",
                    sheet = self.name
                ))
            })
    }

    #[wasm_bindgen(js_name = "getValue")]
    pub fn get_value(&self, row: u32, col: u32) -> Result<JsValue, JsValue> {
        validate_cell_coords(row, col)?;

        let v = self
            .wb
            .try_read()
            .map_err(crate::recalc::lock_error)?
            .get_value(&self.name, row, col)
            .unwrap_or(formualizer::LiteralValue::Empty);
        Ok(literal_to_js(&v))
    }

    #[wasm_bindgen(js_name = "getFormula")]
    pub fn get_formula(&self, row: u32, col: u32) -> Result<Option<String>, JsValue> {
        validate_cell_coords(row, col)?;
        Ok(self
            .wb
            .try_read()
            .map_err(crate::recalc::lock_error)?
            .get_formula(&self.name, row, col))
    }

    #[wasm_bindgen(js_name = "setValues")]
    pub fn set_values(
        &self,
        start_row: u32,
        start_col: u32,
        data: js_sys::Array,
    ) -> Result<JsValue, JsValue> {
        // data: Array<Array<any>> — marshal first so block extent is known.
        let mut rows: Vec<Vec<formualizer::LiteralValue>> =
            Vec::with_capacity(data.length() as usize);
        for r in 0..data.length() {
            let row_val = data.get(r);
            let row_arr = row_val
                .dyn_into::<js_sys::Array>()
                .map_err(|_| js_type_error(format!("setValues row {} must be an array", r + 1)))?;
            let mut row_vec = Vec::with_capacity(row_arr.length() as usize);
            for c in 0..row_arr.length() {
                row_vec.push(js_to_scalar_literal(&row_arr.get(c))?);
            }
            rows.push(row_vec);
        }
        let width = rows.iter().map(Vec::len).max().unwrap_or(0);
        validate_block(start_row, start_col, rows.len(), width)?;

        let mut wb = self.wb.try_write().map_err(crate::recalc::lock_error)?;
        let report = wb
            .set_values(&self.name, start_row, start_col, &rows)
            .map_err(workbook_error_to_js)?;
        write_range_report_to_js(report)
    }

    /// Internal helper exposing the workbook's active Excel date system (`"1900"` or `"1904"`)
    /// so JS/TS bulk packers convert JS `Date` values using the workbook's actual epoch.
    #[wasm_bindgen(js_name = "_dateSystem", skip_typescript)]
    pub fn date_system(&self) -> Result<String, JsValue> {
        let wb = self.wb.try_read().map_err(crate::recalc::lock_error)?;
        Ok(match wb.eval_config().date_system {
            formualizer::DateSystem::Excel1900 => "1900".to_string(),
            formualizer::DateSystem::Excel1904 => "1904".to_string(),
        })
    }

    /// Single private packed bulk-write entry point backing TS `setValues`, `setColumns`,
    /// and `setCells`. Hidden from generated `.d.ts`; signature is internal and may evolve.
    ///
    /// `mode`:
    /// - `0`: dense row-major (`start_row`, `start_col`, `nrows`, `ncols`; may contain `255 = Skip` for ragged rows)
    /// - `1`: dense column-major (`start_row`, `start_col`, `nrows`, `ncols`)
    /// - `2`: sparse (`rows`, `cols`, `tags`, `numbers`)
    #[wasm_bindgen(js_name = "_setPackedBlock", skip_typescript)]
    #[allow(clippy::too_many_arguments)]
    pub fn set_packed_block(
        &self,
        mode: u8,
        start_row: u32,
        start_col: u32,
        nrows: u32,
        ncols: u32,
        tags: &[u8],
        numbers: &[f64],
        string_bytes: &[u8],
        string_offsets: &[u32],
        rows: &[u32],
        cols: &[u32],
    ) -> Result<JsValue, JsValue> {
        use formualizer::workbook::{CellBatch, ColumnData, PackedColumnBlock, WriteRangeReport};

        if tags.len() != numbers.len() {
            return Err(js_error(format!(
                "_setPackedBlock: tags length ({}) does not match numbers length ({})",
                tags.len(),
                numbers.len()
            )));
        }

        let report = match mode {
            PACKED_MODE_SPARSE => {
                if rows.len() != cols.len() || rows.len() != tags.len() {
                    return Err(js_error(format!(
                        "_setPackedBlock sparse: mismatched lengths (rows={}, cols={}, tags={}, numbers={})",
                        rows.len(),
                        cols.len(),
                        tags.len(),
                        numbers.len()
                    )));
                }
                let batch = CellBatch {
                    rows,
                    cols,
                    tags,
                    numbers,
                    text_bytes: string_bytes,
                    text_offsets: string_offsets,
                };
                self.wb
                    .try_write()
                    .map_err(crate::recalc::lock_error)?
                    .set_cells(&self.name, &batch)
                    .map_err(workbook_error_to_js)?
            }
            PACKED_MODE_DENSE_COL_MAJOR => {
                if !rows.is_empty() || !cols.is_empty() {
                    return Err(js_error(
                        "_setPackedBlock dense column-major mode must not pass sparse rows/cols",
                    ));
                }
                let nrows_usize = nrows as usize;
                let ncols_usize = ncols as usize;
                validate_block(start_row, start_col, nrows_usize, ncols_usize)?;
                let expected = nrows_usize
                    .checked_mul(ncols_usize)
                    .ok_or_else(|| js_error("_setPackedBlock: nrows * ncols overflow"))?;
                if tags.len() != expected {
                    return Err(js_error(format!(
                        "_setPackedBlock dense column-major: expected {expected} cells ({nrows}x{ncols}), got {}",
                        tags.len()
                    )));
                }
                if nrows_usize == 0 || ncols_usize == 0 {
                    WriteRangeReport::default()
                } else {
                    let mut columns: Vec<ColumnData<'_>> = Vec::with_capacity(ncols_usize);
                    for c in 0..ncols_usize {
                        let lo = c * nrows_usize;
                        let hi = lo + nrows_usize;
                        let col_tags = &tags[lo..hi];
                        let col_nums = &numbers[lo..hi];
                        if col_tags.iter().all(|&t| t == WIRE_TAG_NUMBER) {
                            columns.push(ColumnData::Float64 {
                                values: col_nums,
                                validity: None,
                            });
                        } else if col_tags.iter().all(|&t| t == WIRE_TAG_EMPTY) {
                            columns.push(ColumnData::Null { len: nrows_usize });
                        } else {
                            columns.push(ColumnData::Mixed(PackedColumnBlock {
                                tags: col_tags,
                                numbers: col_nums,
                                text_bytes: string_bytes,
                                text_offsets: string_offsets,
                            }));
                        }
                    }
                    self.wb
                        .try_write()
                        .map_err(crate::recalc::lock_error)?
                        .set_columns(&self.name, start_row, start_col, &columns)
                        .map_err(workbook_error_to_js)?
                }
            }
            PACKED_MODE_DENSE_ROW_MAJOR => {
                if !rows.is_empty() || !cols.is_empty() {
                    return Err(js_error(
                        "_setPackedBlock dense row-major mode must not pass sparse rows/cols",
                    ));
                }
                let nrows_usize = nrows as usize;
                let ncols_usize = ncols as usize;
                validate_block(start_row, start_col, nrows_usize, ncols_usize)?;
                let expected = nrows_usize
                    .checked_mul(ncols_usize)
                    .ok_or_else(|| js_error("_setPackedBlock: nrows * ncols overflow"))?;
                if tags.len() != expected {
                    return Err(js_error(format!(
                        "_setPackedBlock dense row-major: expected {expected} cells ({nrows}x{ncols}), got {}",
                        tags.len()
                    )));
                }
                if nrows_usize == 0 || ncols_usize == 0 {
                    WriteRangeReport::default()
                } else if tags.contains(&WIRE_TAG_SKIP) {
                    // Ragged rows encoded with private Skip = 255 sentinel: emit only non-Skip cells
                    // through `Workbook::set_cells` so trailing cells past short rows are never overwritten.
                    let mut sp_rows = Vec::with_capacity(expected);
                    let mut sp_cols = Vec::with_capacity(expected);
                    let mut sp_tags = Vec::with_capacity(expected);
                    let mut sp_nums = Vec::with_capacity(expected);
                    for r in 0..nrows_usize {
                        let base = r * ncols_usize;
                        let abs_row = start_row + r as u32;
                        for c in 0..ncols_usize {
                            let tag = tags[base + c];
                            if tag == WIRE_TAG_SKIP {
                                continue;
                            }
                            sp_rows.push(abs_row);
                            sp_cols.push(start_col + c as u32);
                            sp_tags.push(tag);
                            sp_nums.push(numbers[base + c]);
                        }
                    }
                    let batch = CellBatch {
                        rows: &sp_rows,
                        cols: &sp_cols,
                        tags: &sp_tags,
                        numbers: &sp_nums,
                        text_bytes: string_bytes,
                        text_offsets: string_offsets,
                    };
                    self.wb
                        .try_write()
                        .map_err(crate::recalc::lock_error)?
                        .set_cells(&self.name, &batch)
                        .map_err(workbook_error_to_js)?
                } else if ncols_usize == 1 {
                    let col = if tags.iter().all(|&t| t == WIRE_TAG_NUMBER) {
                        ColumnData::Float64 {
                            values: numbers,
                            validity: None,
                        }
                    } else if tags.iter().all(|&t| t == WIRE_TAG_EMPTY) {
                        ColumnData::Null { len: nrows_usize }
                    } else {
                        ColumnData::Mixed(PackedColumnBlock {
                            tags,
                            numbers,
                            text_bytes: string_bytes,
                            text_offsets: string_offsets,
                        })
                    };
                    self.wb
                        .try_write()
                        .map_err(crate::recalc::lock_error)?
                        .set_columns(&self.name, start_row, start_col, &[col])
                        .map_err(workbook_error_to_js)?
                } else {
                    // Transpose rectangular row-major block into column-major slices so it flows
                    // directly through `Workbook::set_columns` without allocating `LiteralValue`/`String`s.
                    let mut col_tags_bufs: Vec<Vec<u8>> = (0..ncols_usize)
                        .map(|_| Vec::with_capacity(nrows_usize))
                        .collect();
                    let mut col_nums_bufs: Vec<Vec<f64>> = (0..ncols_usize)
                        .map(|_| Vec::with_capacity(nrows_usize))
                        .collect();
                    let mut col_all_num = vec![true; ncols_usize];
                    let mut col_all_empty = vec![true; ncols_usize];
                    for r in 0..nrows_usize {
                        let base = r * ncols_usize;
                        for c in 0..ncols_usize {
                            let tag = tags[base + c];
                            let num = numbers[base + c];
                            if tag != WIRE_TAG_NUMBER {
                                col_all_num[c] = false;
                            }
                            if tag != WIRE_TAG_EMPTY {
                                col_all_empty[c] = false;
                            }
                            col_tags_bufs[c].push(tag);
                            col_nums_bufs[c].push(num);
                        }
                    }
                    let mut columns: Vec<ColumnData<'_>> = Vec::with_capacity(ncols_usize);
                    for c in 0..ncols_usize {
                        if col_all_num[c] {
                            columns.push(ColumnData::Float64 {
                                values: &col_nums_bufs[c],
                                validity: None,
                            });
                        } else if col_all_empty[c] {
                            columns.push(ColumnData::Null { len: nrows_usize });
                        } else {
                            columns.push(ColumnData::Mixed(PackedColumnBlock {
                                tags: &col_tags_bufs[c],
                                numbers: &col_nums_bufs[c],
                                text_bytes: string_bytes,
                                text_offsets: string_offsets,
                            }));
                        }
                    }
                    self.wb
                        .try_write()
                        .map_err(crate::recalc::lock_error)?
                        .set_columns(&self.name, start_row, start_col, &columns)
                        .map_err(workbook_error_to_js)?
                }
            }
            other => {
                return Err(js_error(format!(
                    "_setPackedBlock: unknown mode {other} (expected 0=row-major, 1=col-major, 2=sparse)"
                )));
            }
        };

        write_range_report_to_js(report)
    }

    /// Stream an uncompressed Apache Arrow IPC stream or file into this worksheet one
    /// `RecordBatch` at a time starting at 1-based `(startRow, startCol)`.
    ///
    /// Available only when `formualizer-wasm` is compiled with `--features arrow-ipc`.
    #[cfg(feature = "arrow-ipc")]
    #[wasm_bindgen(js_name = "setArrowIpc")]
    pub fn set_arrow_ipc(
        &self,
        start_row: u32,
        start_col: u32,
        bytes: &[u8],
        options: Option<JsValue>,
    ) -> Result<JsValue, JsValue> {
        validate_cell_coords(start_row, start_col)?;
        let headers = parse_arrow_ipc_headers_option(options)?;
        if bytes.is_empty() {
            return Err(js_error("setArrowIpc: Arrow IPC payload is empty"));
        }

        let mut wb = self.wb.try_write().map_err(crate::recalc::lock_error)?;
        let cursor = std::io::Cursor::new(bytes);
        let report = if bytes.len() >= 6 && &bytes[..6] == b"ARROW1" {
            let reader = arrow_ipc::reader::FileReader::try_new(cursor, None)
                .map_err(format_arrow_ipc_error)?;
            wb.set_record_batches(&self.name, start_row, start_col, reader, headers)
                .map_err(|e| match e {
                    formualizer::workbook::IoError::Backend { ref message, .. } => {
                        format_arrow_ipc_error(message)
                    }
                    other => workbook_error_to_js(other),
                })?
        } else {
            let reader = arrow_ipc::reader::StreamReader::try_new(cursor, None)
                .map_err(format_arrow_ipc_error)?;
            wb.set_record_batches(&self.name, start_row, start_col, reader, headers)
                .map_err(|e| match e {
                    formualizer::workbook::IoError::Backend { ref message, .. } => {
                        format_arrow_ipc_error(message)
                    }
                    other => workbook_error_to_js(other),
                })?
        };
        write_range_report_to_js(report)
    }

    #[wasm_bindgen(js_name = "setFormulas")]
    pub fn set_formulas(
        &self,
        start_row: u32,
        start_col: u32,
        data: js_sys::Array,
    ) -> Result<(), JsValue> {
        // data: Array<Array<string>> — marshal first so block extent is known.
        let mut rows: Vec<Vec<String>> = Vec::with_capacity(data.length() as usize);
        for r in 0..data.length() {
            let row_val = data.get(r);
            let row_arr: js_sys::Array = row_val.into();
            let mut row_vec = Vec::with_capacity(row_arr.length() as usize);
            for c in 0..row_arr.length() {
                let s = row_arr.get(c).as_string().unwrap_or_default();
                row_vec.push(s);
            }
            rows.push(row_vec);
        }
        let width = rows.iter().map(Vec::len).max().unwrap_or(0);
        validate_block(start_row, start_col, rows.len(), width)?;

        let mut wb = self.wb.try_write().map_err(crate::recalc::lock_error)?;
        wb.begin_action("batch: set formulas".to_string());
        let res = wb
            .set_formulas(&self.name, start_row, start_col, &rows)
            .map_err(|e| {
                js_error(format!(
                    "set_formulas failed for {sheet}!R{start_row}C{start_col}: {e}",
                    sheet = self.name
                ))
            });
        wb.end_action();
        res
    }

    #[wasm_bindgen(js_name = "evaluateCell")]
    pub fn evaluate_cell(&self, row: u32, col: u32) -> Result<JsValue, JsValue> {
        validate_cell_coords(row, col)?;

        let result = {
            let mut wb = self.wb.try_write().map_err(crate::recalc::lock_error)?;
            if self
                .driver_generation
                .load(std::sync::atomic::Ordering::SeqCst)
                != 0
            {
                Err(formualizer::workbook::IoError::Engine(
                    recalc_job_active_error(),
                ))
            } else {
                wb.evaluate_cell(&self.name, row, col)
            }
        };
        let v = result.map_err(workbook_error_to_js)?;
        Ok(literal_to_js(&v))
    }

    /// Read a rectangular range of values as a 2D array (no evaluation)
    #[wasm_bindgen(js_name = "readRange")]
    pub fn read_range(
        &self,
        start_row: u32,
        start_col: u32,
        end_row: u32,
        end_col: u32,
    ) -> Result<js_sys::Array, JsValue> {
        validate_range_coords(start_row, start_col, end_row, end_col)?;
        let addr = formualizer::workbook::RangeAddress::new(
            &self.name, start_row, start_col, end_row, end_col,
        )
        .map_err(JsValue::from)?;
        let vals = self
            .wb
            .try_read()
            .map_err(crate::recalc::lock_error)?
            .read_range(&addr);
        let outer = js_sys::Array::new();
        for row in vals {
            let arr = js_sys::Array::new();
            for v in row {
                arr.push(&literal_to_js(&v));
            }
            outer.push(&arr);
        }
        Ok(outer)
    }
}
