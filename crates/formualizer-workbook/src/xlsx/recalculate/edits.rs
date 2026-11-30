//! Cell edits made between a first and a final evaluation, written back into
//! the source package with the recalculated caches.
//!
//! A caller reads the first evaluation through [`XlsxRecalcView`], returns the
//! cells to change, and the run applies them to the engine, evaluates again
//! (incrementally) and publishes. Each edited cell's `<c>` element is replaced
//! (keeping its cell format) or inserted at its place in the row; nothing else
//! in the package changes.
use super::*;
use sheet::{RowEntry, SourceIndex};

/// What an edited cell holds.
#[derive(Clone, Debug, PartialEq)]
pub enum XlsxCellContent {
    Number(f64),
    Text(String),
    Boolean(bool),
    /// Formula text, with or without the leading `=`.
    Formula(String),
    /// No value (the cell keeps its format).
    Empty,
}

/// One cell to change before the final evaluation. Rows and columns are
/// one-based.
#[derive(Clone, Debug, PartialEq)]
pub struct XlsxCellEdit {
    pub sheet: String,
    pub row: u32,
    pub col: u32,
    pub content: XlsxCellContent,
}

/// Read access to the first evaluation's results.
pub struct XlsxRecalcView<'e> {
    pub(super) engine: &'e Engine<WBResolver>,
    pub(super) sheets: Vec<String>,
}

impl XlsxRecalcView<'_> {
    /// A cell's current value; `None` for a sheet that does not exist.
    pub fn value(&self, sheet: &str, row: u32, col: u32) -> Option<LiteralValue> {
        self.engine.sheet_id(sheet)?;
        Some(
            self.engine
                .get_cell_value(sheet, row, col)
                .unwrap_or(LiteralValue::Empty),
        )
    }

    /// The value of the single cell a workbook-scoped defined name refers
    /// to; `None` for other names.
    pub fn name_value(&self, name: &str) -> Option<LiteralValue> {
        use formualizer_eval::engine::named_range::NamedDefinition;
        let sheet_id = self.engine.sheet_id(self.sheets.first()?)?;
        let cell = match &self.engine.resolve_name_entry(name, sheet_id)?.definition {
            NamedDefinition::Cell(cell) => *cell,
            NamedDefinition::Range(range) if range.start == range.end => range.start,
            _ => return None,
        };
        let sheet = self.engine.sheet_name(cell.sheet_id).to_string();
        self.value(&sheet, cell.coord.row() + 1, cell.coord.col() + 1)
    }

    /// Worksheet names in workbook order.
    pub fn sheet_names(&self) -> &[String] {
        &self.sheets
    }
}

/// The caller's step between the two evaluations.
pub type DecideEdits<'a> =
    dyn FnMut(&XlsxRecalcView<'_>) -> Result<Vec<XlsxCellEdit>, IoError> + 'a;

/// Check `edits` against the source, record them on their sheet plans and
/// apply them to the engine.
pub(super) fn apply(
    engine: &mut Engine<WBResolver>,
    sheets: &[package::Sheet],
    plans: &mut [SheetPlan],
    edits: Vec<XlsxCellEdit>,
) -> Result<(), IoError> {
    for edit in edits {
        let at = sheets
            .iter()
            .position(|s| s.name == edit.sheet)
            .ok_or_else(|| unsupported("edit on a missing worksheet", &edit.sheet))?;
        let place = format!(
            "{}!{}{}",
            edit.sheet,
            formualizer_common::col_letters_from_1based(edit.col)
                .map_err(|_| unsupported("edit outside the grid", "worksheet"))?,
            edit.row
        );
        if edit.row == 0 || edit.row > 1_048_576 || edit.col == 0 || edit.col > 16_384 {
            return Err(unsupported("edit outside the grid", place));
        }
        let plan = &mut plans[at];
        if plan.ownership.anchors.values().any(|anchor| {
            let f = anchor.footprint;
            (f.first_row..=f.last_row).contains(&edit.row)
                && (f.first_col..=f.last_col).contains(&edit.col)
        }) {
            return Err(unsupported("edit inside an array formula's cells", place));
        }
        if plan.cells.iter().any(|m| {
            (m.row, m.col) == (edit.row, edit.col)
                && m.formula_kind == "shared"
                && m.shared_range.is_some()
        }) {
            return Err(unsupported("edit of a shared formula's first cell", place));
        }
        match &edit.content {
            XlsxCellContent::Formula(text) => {
                let text = format!("={}", text.trim_start_matches('='));
                let ast = formualizer_parse::parser::parse(&text)
                    .map_err(|e| unsupported(format!("unparseable edit formula: {e}"), &place))?;
                engine.set_cell_formula(&edit.sheet, edit.row, edit.col, ast)?;
            }
            content => {
                let value = match content {
                    XlsxCellContent::Number(n) if n.is_finite() => LiteralValue::Number(*n),
                    XlsxCellContent::Number(_) => {
                        return Err(unsupported("non-finite edit value", place));
                    }
                    XlsxCellContent::Text(t) => LiteralValue::Text(t.clone()),
                    XlsxCellContent::Boolean(b) => LiteralValue::Boolean(*b),
                    XlsxCellContent::Empty | XlsxCellContent::Formula(_) => LiteralValue::Empty,
                };
                engine.set_cell_value(&edit.sheet, edit.row, edit.col, value)?;
            }
        }
        plan.edited.insert((edit.row, edit.col));
        plan.edits
            .retain(|e| (e.row, e.col) != (edit.row, edit.col));
        plan.edits.push(edit);
    }
    Ok(())
}

/// Source patches that write a sheet's edited cells, formula caches read at
/// the final engine state.
pub(super) fn sheet_patches(
    engine: &Engine<WBResolver>,
    sheet: &package::Sheet,
    plan: &SheetPlan,
    options: &XlsxRecalculateOptions,
) -> Result<Vec<Patch>, IoError> {
    if plan.edits.is_empty() {
        return Ok(Vec::new());
    }
    let (mut observed, mut logical) = (0usize, 0u64);
    let sheet::Scanned::Done(scan) = sheet::scan(
        &plan.data,
        options,
        sheet::ScanStrategy::Indexed,
        &mut observed,
        &mut logical,
    )?
    else {
        return Err(unsupported("unindexed edited worksheet", &sheet.name));
    };
    let index = scan
        .index
        .ok_or_else(|| unsupported("unindexed edited worksheet", &sheet.name))?;
    let xml = plan.data.as_slice();
    let mut edits: Vec<&XlsxCellEdit> = plan.edits.iter().collect();
    edits.sort_by_key(|e| (e.row, e.col));
    let mut patches = Vec::new();
    let mut i = 0;
    while i < edits.len() {
        let row = edits[i].row;
        let mut j = i;
        while j < edits.len() && edits[j].row == row {
            j += 1;
        }
        let group = &edits[i..j];
        match index.rows.binary_search_by_key(&row, |r| r.row) {
            Ok(at) => row_patches(engine, xml, &index, &index.rows[at], group, &mut patches)?,
            Err(at) => new_row_patch(engine, xml, &index, at, row, group, &mut patches)?,
        }
        i = j;
    }
    Ok(patches)
}

fn row_patches(
    engine: &Engine<WBResolver>,
    xml: &[u8],
    index: &SourceIndex,
    row: &RowEntry,
    edits: &[&XlsxCellEdit],
    patches: &mut Vec<Patch>,
) -> Result<(), IoError> {
    let prefix = element_prefix(&row.qualified, "row");
    let cells = &index.cells[row.cells.clone()];
    let mut inserted = String::new();
    for edit in edits {
        if let Some(cell) = cells.iter().find(|c| c.col == edit.col) {
            let style = attribute(&xml[cell.span.start..cell.open_end], "s");
            patches.push(Patch {
                span: cell.span.clone(),
                replacement: cell_xml(engine, prefix, edit, style)?.into_bytes(),
            });
            continue;
        }
        let next = cells.iter().find(|c| c.col > edit.col);
        let element = cell_xml(engine, prefix, edit, None)?;
        match next {
            Some(next) => {
                // A following cell without `r` takes its column from the cell
                // before it, which the inserted cell would change.
                if attribute(&xml[next.span.start..next.open_end], "r").is_none()
                    && next.col != edit.col + 1
                {
                    return Err(unsupported(
                        "edit would move a following cell without an address",
                        edit_place(edit),
                    ));
                }
                patches.push(Patch {
                    span: next.span.start..next.span.start,
                    replacement: element.into_bytes(),
                });
            }
            None => inserted.push_str(&element),
        }
    }
    if !inserted.is_empty() {
        if row.empty {
            let open = &xml[row.span.start..row.span.end];
            let open = std::str::from_utf8(open)
                .map_err(|_| unsupported("non-UTF-8 row", "worksheet"))?
                .trim_end_matches("/>")
                .trim_end();
            patches.push(Patch {
                span: row.span.clone(),
                replacement: format!("{open}>{inserted}</{}>", row.qualified).into_bytes(),
            });
        } else {
            let close = format!("</{}>", row.qualified);
            let at = row.span.end.saturating_sub(close.len());
            if xml.get(at..row.span.end) != Some(close.as_bytes()) {
                return Err(unsupported("unrecognised row end tag", "worksheet"));
            }
            patches.push(Patch {
                span: at..at,
                replacement: inserted.into_bytes(),
            });
        }
    }
    Ok(())
}

fn new_row_patch(
    engine: &Engine<WBResolver>,
    xml: &[u8],
    index: &SourceIndex,
    at: usize,
    row: u32,
    edits: &[&XlsxCellEdit],
    patches: &mut Vec<Patch>,
) -> Result<(), IoError> {
    let qualified = index
        .rows
        .first()
        .map_or("row", |r| r.qualified.as_str())
        .to_string();
    let prefix = element_prefix(&qualified, "row");
    let mut cells = String::new();
    for edit in edits {
        cells.push_str(&cell_xml(engine, prefix, edit, None)?);
    }
    let element = format!("<{qualified} r=\"{row}\">{cells}</{qualified}>");
    if let Some(next) = index.rows.get(at) {
        // A following row without `r` takes its number from the row before it.
        if attribute(&xml[next.span.start..next.open_end], "r").is_none() && next.row != row + 1 {
            return Err(unsupported(
                "edit would move a following row without a number",
                edit_place(edits[0]),
            ));
        }
        patches.push(Patch {
            span: next.span.start..next.span.start,
            replacement: element.into_bytes(),
        });
    } else if index.sheet_data_empty {
        let data = std::str::from_utf8(&xml[index.sheet_data.clone()])
            .map_err(|_| unsupported("non-UTF-8 sheetData", "worksheet"))?;
        let name = data
            .trim_start_matches('<')
            .split(|c: char| c.is_whitespace() || c == '/' || c == '>')
            .next()
            .unwrap_or("sheetData");
        let open = data.trim_end_matches("/>").trim_end();
        patches.push(Patch {
            span: index.sheet_data.clone(),
            replacement: format!("{open}>{element}</{name}>").into_bytes(),
        });
    } else {
        let data = &xml[index.sheet_data.clone()];
        let close = data
            .iter()
            .rposition(|b| *b == b'<')
            .ok_or_else(|| unsupported("unrecognised sheetData end tag", "worksheet"))?;
        let at = index.sheet_data.start + close;
        patches.push(Patch {
            span: at..at,
            replacement: element.into_bytes(),
        });
    }
    Ok(())
}

/// `<c>` for an edit; formula caches come from the engine's final state.
fn cell_xml(
    engine: &Engine<WBResolver>,
    prefix: &str,
    edit: &XlsxCellEdit,
    style: Option<&str>,
) -> Result<String, IoError> {
    let address = format!(
        "{}{}",
        formualizer_common::col_letters_from_1based(edit.col)
            .map_err(|_| unsupported("edit outside the grid", "worksheet"))?,
        edit.row
    );
    let style = style.map(|s| format!(" s=\"{s}\"")).unwrap_or_default();
    let open = |kind: Option<&str>| {
        let kind = kind.map(|t| format!(" t=\"{t}\"")).unwrap_or_default();
        format!("<{prefix}c r=\"{address}\"{style}{kind}")
    };
    Ok(match &edit.content {
        XlsxCellContent::Empty => format!("{}/>", open(None)),
        XlsxCellContent::Number(n) => {
            format!("{}><{prefix}v>{n}</{prefix}v></{prefix}c>", open(None))
        }
        XlsxCellContent::Boolean(b) => format!(
            "{}><{prefix}v>{}</{prefix}v></{prefix}c>",
            open(Some("b")),
            u8::from(*b)
        ),
        XlsxCellContent::Text(text) => {
            let space =
                if text.starts_with(char::is_whitespace) || text.ends_with(char::is_whitespace) {
                    " xml:space=\"preserve\""
                } else {
                    ""
                };
            format!(
                "{}><{prefix}is><{prefix}t{space}>{}</{prefix}t></{prefix}is></{prefix}c>",
                open(Some("inlineStr")),
                quick_xml::escape::escape(text.as_str())
            )
        }
        XlsxCellContent::Formula(text) => {
            let value = engine
                .get_cell_value(&edit.sheet, edit.row, edit.col)
                .unwrap_or(LiteralValue::Empty);
            let cache = Cache::from_value(value, engine.config.date_system)?;
            let formula = quick_xml::escape::escape(text.trim_start_matches('='));
            let value = match cache {
                Cache::Empty => String::new(),
                ref cache => format!("<{prefix}v>{}</{prefix}v>", cache.text()),
            };
            format!(
                "{}><{prefix}f>{formula}</{prefix}f>{value}</{prefix}c>",
                open(cache.kind())
            )
        }
    })
}

fn edit_place(edit: &XlsxCellEdit) -> String {
    format!("{} R{}C{}", edit.sheet, edit.row, edit.col)
}

/// `x:` for `x:row`, empty for `row`.
fn element_prefix<'q>(qualified: &'q str, local: &str) -> &'q str {
    qualified.strip_suffix(local).unwrap_or("")
}

/// An unprefixed attribute's raw value in a start tag.
fn attribute<'t>(tag: &'t [u8], name: &str) -> Option<&'t str> {
    let tag = std::str::from_utf8(tag).ok()?;
    let mut rest = tag.split_once(char::is_whitespace)?.1;
    loop {
        rest = rest.trim_start();
        let (key, after) = rest.split_once('=')?;
        let after = after.trim_start();
        let quote = after.chars().next()?;
        if quote != '"' && quote != '\'' {
            return None;
        }
        let (value, tail) = after[1..].split_once(quote)?;
        if key.trim() == name {
            return Some(value);
        }
        rest = tail;
    }
}

#[cfg(test)]
mod tests {
    use super::attribute;

    #[test]
    fn attribute_reads_raw_values_in_either_quote() {
        let tag = br#"<c r="A1" s='12' t="str">"#;
        assert_eq!(attribute(tag, "s"), Some("12"));
        assert_eq!(attribute(tag, "r"), Some("A1"));
        assert_eq!(attribute(b"<c s=\"3\"/>", "r"), None);
    }
}
