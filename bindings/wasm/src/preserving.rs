//! `Workbook.openPreserving` and the methods of a workbook that keeps its
//! source XLSX package: edit and recalculate for as many rounds as needed,
//! then write the package back with only the edited cells and the formula
//! caches changed.
use crate::Workbook;
use crate::errors::workbook_error_to_js;
use crate::utils::{js_error, js_type_error};
use crate::workbook::{js_to_scalar_literal, parse_target_coord, validate_cell_coords};
use formualizer::LiteralValue;
use formualizer::workbook::{IoError, PreservationState, XlsxCellContent, XlsxCellEdit};
use js_sys::{Array, Reflect, Uint8Array};
use serde_json::json;
use wasm_bindgen::prelude::*;

/// A state error (no source attached, no completed full pass, a released
/// source) is an `Error` carrying the reason alone, with
/// `kind: "PreservingState"`. Everything else is reported as by any other
/// workbook method.
fn preserving_error_to_js(error: IoError) -> JsValue {
    match error {
        IoError::Backend { backend, message } if backend == "xlsx-preserving" => {
            let error = js_sys::Error::new(&message);
            let _ = Reflect::set(&error, &"kind".into(), &"PreservingState".into());
            error.into()
        }
        other => workbook_error_to_js(other),
    }
}

/// The content of one edit, converted as `setValue` converts a value: `null`
/// and `undefined` clear the cell, and a `Date` becomes a serial number in
/// the workbook's date system.
fn edit_content(
    value: &JsValue,
    date_system: formualizer::DateSystem,
) -> Result<XlsxCellContent, JsValue> {
    Ok(match js_to_scalar_literal(value)? {
        LiteralValue::Empty => XlsxCellContent::Clear,
        LiteralValue::Boolean(b) => XlsxCellContent::Boolean(b),
        LiteralValue::Text(text) => XlsxCellContent::Text(text),
        LiteralValue::Error(_) | LiteralValue::Array(_) | LiteralValue::Pending => {
            return Err(js_type_error(
                "an error, array or pending value cannot be written to a source-preserving workbook",
            ));
        }
        other => XlsxCellContent::Number(
            other
                .as_serial_number_for(date_system)
                .ok_or_else(|| js_type_error("the value has no XLSX cell form"))?,
        ),
    })
}

/// One `applyPreservingEdits` entry: `[sheet, row, column, value]`, or an
/// object with `sheet`, `row`, `column` and exactly one of `value` and
/// `formula`.
fn parse_edit(
    item: &JsValue,
    index: u32,
    date_system: formualizer::DateSystem,
) -> Result<XlsxCellEdit, JsValue> {
    let shape = || {
        js_type_error(format!(
            "edit {index} must be [sheet, row, column, value] or {{ sheet, row, column, value | formula }}"
        ))
    };
    let (sheet, row, column, content) = if Array::is_array(item) {
        let parts = Array::from(item);
        if parts.length() != 4 {
            return Err(shape());
        }
        (
            parts.get(0),
            parts.get(1),
            parts.get(2),
            edit_content(&parts.get(3), date_system)?,
        )
    } else if item.is_object() && !item.is_null() {
        let mut has_value = false;
        let mut has_formula = false;
        for key in Reflect::own_keys(item)? {
            match key.as_string().as_deref() {
                Some("sheet" | "row" | "column") => {}
                Some("value") => has_value = true,
                Some("formula") => has_formula = true,
                _ => return Err(js_type_error(format!("edit {index} has an unknown field"))),
            }
        }
        let get = |key: &str| Reflect::get(item, &key.into());
        let content = match (has_value, has_formula) {
            (true, false) => edit_content(&get("value")?, date_system)?,
            (false, true) => {
                XlsxCellContent::Formula(get("formula")?.as_string().ok_or_else(|| {
                    js_type_error(format!("edit {index}: formula must be a string"))
                })?)
            }
            _ => {
                return Err(js_type_error(format!(
                    "edit {index} needs exactly one of value and formula"
                )));
            }
        };
        (get("sheet")?, get("row")?, get("column")?, content)
    } else {
        return Err(shape());
    };
    let sheet = sheet
        .as_string()
        .ok_or_else(|| js_type_error(format!("edit {index}: sheet must be a string")))?;
    let row = parse_target_coord(row.as_f64(), "row", index)?;
    let col = parse_target_coord(column.as_f64(), "column", index)?;
    validate_cell_coords(row, col)?;
    Ok(XlsxCellEdit {
        sheet,
        row,
        col,
        content,
    })
}

#[wasm_bindgen]
impl Workbook {
    /// Open XLSX bytes for editing and recalculation that keeps everything it
    /// does not touch.
    ///
    /// The workbook is used like any other (`evaluateAll`, `sheet(..).getValue`,
    /// `setValue`, for as many rounds as needed) and `toPreservedXlsxBytes()`
    /// then returns the source package with only the edited cells and the
    /// recalculated formula caches changed.
    ///
    /// `options` and `errorLocationLimit` are those of `recalculateXlsxBytes`,
    /// and the package is admitted as that function admits it. This is a
    /// stricter reader than `fromXlsxBytes`, and it evaluates formulas as Excel
    /// stored them, so the two can compute different values for one file.
    ///
    /// The source package and its expanded worksheets stay in linear memory
    /// until `closePreserving()`. `free()` alone does not release them while
    /// a `Sheet`, `RecalcJob` or `SheetPortSession` of this workbook is alive.
    #[wasm_bindgen(js_name = "openPreserving")]
    pub fn open_preserving(
        bytes: Uint8Array,
        options: JsValue,
        error_location_limit: Option<u32>,
    ) -> Result<Workbook, JsValue> {
        let options = crate::xlsx_recalc_options(&options, error_location_limit)?;
        // Checked before the typed array is copied into linear memory.
        if bytes.length() as usize > options.limits.max_input_bytes {
            return Err(js_error(
                "open preserving XLSX failed: input size limit exceeded",
            ));
        }
        // One allocation the workbook then owns: no transient second copy.
        let mut source: std::sync::Arc<[u8]> =
            std::iter::repeat_n(0u8, bytes.length() as usize).collect();
        bytes.copy_to(std::sync::Arc::get_mut(&mut source).expect("sole owner"));
        formualizer::workbook::Workbook::open_preserving(source, options)
            .map(Workbook::from_core)
            .map_err(preserving_error_to_js)
    }

    /// Whether the source package of `openPreserving` is attached: a
    /// `toPreservedXlsxBytes()` will be possible after a full `evaluateAll()`.
    #[wasm_bindgen(getter, js_name = "hasPreservingSink")]
    pub fn has_preserving_sink(&self) -> Result<bool, JsValue> {
        Ok(self.job_read()?.has_preserving_sink())
    }

    /// Where the workbook stands with respect to a source-preserving save:
    /// `{ state, pass, edits, saveBlockedBy, lastPass }`. `saveBlockedBy` is
    /// why `toPreservedXlsxBytes()` would throw now, or null.
    #[wasm_bindgen(js_name = "preservationStatus")]
    pub fn preservation_status(&self) -> Result<JsValue, JsValue> {
        let status = self.job_read()?.preservation_status();
        crate::recalc::to_js(&json!({
            "state": match status.state {
                PreservationState::None => "none",
                PreservationState::Ingested => "ingested",
                PreservationState::Clean => "clean",
                PreservationState::Dirty => "dirty",
                PreservationState::Poisoned => "poisoned",
                PreservationState::Invalidated => "invalidated",
                _ => "unknown",
            },
            "pass": status.pass,
            "edits": status.edits,
            "saveBlockedBy": status.save_blocked_by,
            "lastPass": status.last_pass.map(|report| json!({
                "pass": report.pass,
                "computedVertices": report.computed_vertices,
                "cycleErrors": report.cycle_errors,
                "elapsedMs": report.elapsed.as_secs_f64() * 1000.0,
                "volatileRecomputed": report.volatile_recomputed,
                "clockNowUtc": report.clock_now_utc.map(|now| {
                    now.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                }),
            })),
        }))
    }

    /// Edit cells of a workbook from `openPreserving`, all or none.
    ///
    /// Each entry is `[sheet, row, column, value]` or
    /// `{ sheet, row, column, value }`, with 1-based coordinates and a value
    /// as `setValue` takes it (`null` clears the cell). `{ ..., formula }` is
    /// the shape of a formula edit; those are not available yet and are
    /// refused. Every edit is checked against the source before anything
    /// changes: one refused edit throws and leaves the workbook as it was.
    #[wasm_bindgen(js_name = "applyPreservingEdits")]
    pub fn apply_preserving_edits(&self, edits: JsValue) -> Result<(), JsValue> {
        if !Array::is_array(&edits) {
            return Err(js_type_error("edits must be an array"));
        }
        let date_system = self.job_read()?.engine().config.date_system;
        // Host values are read before the workbook is locked.
        let edits = Array::from(&edits)
            .iter()
            .enumerate()
            .map(|(index, item)| parse_edit(&item, index as u32, date_system))
            .collect::<Result<Vec<_>, _>>()?;
        self.job_write()?
            .apply_preserving_edits(&edits)
            .map_err(preserving_error_to_js)
    }

    /// Undo every edit of one cell: it gets back the value or formula it had
    /// when the workbook was opened. Returns whether the cell had been
    /// edited. `undo()` throws on a source-preserving workbook; this is its
    /// undo.
    #[wasm_bindgen(js_name = "revertPreservingCell")]
    pub fn revert_preserving_cell(
        &self,
        sheet: String,
        row: u32,
        col: u32,
    ) -> Result<bool, JsValue> {
        validate_cell_coords(row, col)?;
        self.job_write()?
            .revert_preserving_cell(&sheet, row, col)
            .map_err(preserving_error_to_js)
    }

    /// The source package with the edited cells and the last full pass's
    /// formula caches written into it, as the object `recalculateXlsxBytes`
    /// returns (`bytes` is a `Uint8Array`).
    ///
    /// Needs a completed `evaluateAll()` with nothing changed since
    /// (`preservationStatus().state === "clean"`); it never evaluates, and
    /// throws with the reason otherwise. Calling it again in the same state
    /// gives the same bytes.
    #[wasm_bindgen(js_name = "toPreservedXlsxBytes")]
    pub fn to_preserved_xlsx_bytes(&self) -> Result<JsValue, JsValue> {
        let (result, config) = {
            let wb = self.job_read()?;
            // The engine's configuration is what the passes ran under: its
            // seed and clock mode are what replays this result.
            (wb.to_preserved_xlsx_bytes(), wb.engine().config.clone())
        };
        crate::xlsx_result_to_js(result.map_err(preserving_error_to_js)?, config)
    }

    /// Release the source package and everything kept for a
    /// source-preserving save. Nothing is written. Returns whether a source
    /// was attached. The workbook keeps its values and stays readable;
    /// `toPreservedXlsxBytes()` throws afterwards.
    #[wasm_bindgen(js_name = "closePreserving")]
    pub fn close_preserving(&self) -> Result<bool, JsValue> {
        Ok(self.job_write()?.detach_preserving())
    }
}
