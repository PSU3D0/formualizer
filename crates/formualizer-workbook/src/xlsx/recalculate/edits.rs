//! Literal cell edits on a source-preserving workbook.
//!
//! The source package is never rewritten. Edits live in a per-sheet overlay
//! keyed by cell, each entry holding what the cell now contains and what the
//! engine held before its first edit. A target is classified once, when it is
//! first edited, from the source alone: the formula marks, the prior array
//! footprints, the data-table and table rectangles, and a worksheet index
//! that keeps only the rows being edited. A refused edit changes nothing.
//! Publication reads the overlay through [`SheetEdits::cells`].
use super::sheet::{CellStartTag, IndexedCell, RowWindow, SourceIndex, SourceRect};
use super::{IoError, SheetPlan, XlsxRecalculateOptions, package, unsupported};
use crate::cache_recalculate::{XlsxCellContent, XlsxCellEdit};
use crate::workbook::WBResolver;
use formualizer_common::{DateSystem, LiteralValue};
use formualizer_eval::engine::Engine;
use formualizer_parse::ASTNode;
use std::collections::BTreeMap;
use std::ops::Range;

/// What an edited cell holds, as it will be written.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum EditValue {
    Number(f64),
    Text(String),
    Boolean(bool),
    Clear,
}
impl EditValue {
    /// Check and normalise caller content. Formulas are not editable yet.
    pub(super) fn from_content(content: &XlsxCellContent, place: &str) -> Result<Self, IoError> {
        Ok(match content {
            XlsxCellContent::Number(n) => Self::number(*n, place)?,
            XlsxCellContent::Text(text) => Self::text(text, place)?,
            XlsxCellContent::Boolean(b) => Self::Boolean(*b),
            XlsxCellContent::Clear => Self::Clear,
            XlsxCellContent::Formula(_) => {
                return Err(unsupported(
                    "formula edit on a source-preserving workbook",
                    place,
                ));
            }
        })
    }
    /// A value a `Workbook` setter was given. Dates and times are written as
    /// serials; the cell keeps its style.
    pub(super) fn from_literal(
        value: &LiteralValue,
        system: DateSystem,
        place: &str,
    ) -> Result<Self, IoError> {
        Ok(match value {
            LiteralValue::Empty => Self::Clear,
            LiteralValue::Boolean(b) => Self::Boolean(*b),
            LiteralValue::Text(text) => Self::text(text, place)?,
            LiteralValue::Error(_) => {
                return Err(unsupported(
                    "error literal edit on a source-preserving workbook",
                    place,
                ));
            }
            LiteralValue::Array(_) | LiteralValue::Pending => {
                return Err(unsupported(
                    "array or pending edit on a source-preserving workbook",
                    place,
                ));
            }
            other => Self::number(
                other
                    .as_serial_number_for(system)
                    .ok_or_else(|| unsupported("unrepresentable edit value", place))?,
                place,
            )?,
        })
    }
    fn number(n: f64, place: &str) -> Result<Self, IoError> {
        if !n.is_finite() {
            return Err(unsupported("non-finite number edit", place));
        }
        Ok(Self::Number(if n == 0.0 { 0.0 } else { n }))
    }
    fn text(text: &str, place: &str) -> Result<Self, IoError> {
        if !text.chars().all(|c| {
            matches!(c, '\t' | '\n' | '\r' | ' '..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}')
        }) {
            return Err(unsupported("XML-invalid character in edit text", place));
        }
        // `_xHHHH_` is an escape to Excel and plain text to other readers.
        if text.as_bytes().windows(7).any(|w| {
            w[0] == b'_'
                && w[1] == b'x'
                && w[6] == b'_'
                && w[2..6].iter().all(u8::is_ascii_hexdigit)
        }) {
            return Err(unsupported("escape-looking edit text (_xHHHH_)", place));
        }
        if text.encode_utf16().take(32_768).count() > 32_767 {
            return Err(unsupported(
                "edit text longer than 32,767 characters",
                place,
            ));
        }
        Ok(Self::Text(text.to_owned()))
    }
    /// The value the engine is given.
    pub(crate) fn literal(&self) -> LiteralValue {
        match self {
            Self::Number(n) => LiteralValue::Number(*n),
            Self::Text(text) => LiteralValue::Text(text.clone()),
            Self::Boolean(b) => LiteralValue::Boolean(*b),
            Self::Clear => LiteralValue::Empty,
        }
    }
    pub(super) fn content(&self) -> XlsxCellContent {
        match self {
            Self::Number(n) => XlsxCellContent::Number(*n),
            Self::Text(text) => XlsxCellContent::Text(text.clone()),
            Self::Boolean(b) => XlsxCellContent::Boolean(*b),
            Self::Clear => XlsxCellContent::Clear,
        }
    }
    /// Whether an engine value is this content (same type, same value).
    fn is(&self, value: &LiteralValue, system: DateSystem) -> bool {
        match (self, value) {
            (Self::Clear, LiteralValue::Empty) => true,
            (Self::Boolean(a), LiteralValue::Boolean(b)) => a == b,
            (Self::Text(a), LiteralValue::Text(b)) => a == b,
            (Self::Number(_), LiteralValue::Boolean(_)) => false,
            (Self::Number(a), other) => other.as_serial_number_for(system) == Some(*a),
            _ => false,
        }
    }
}

/// Where the source serializes an edited cell.
#[derive(Clone, Debug)]
pub(crate) struct ExistingCell {
    /// Start tag through end tag, or the whole self-closing element.
    pub(super) span: Range<usize>,
    pub(super) open_end: usize,
    pub(super) empty: bool,
    pub(super) tag: CellStartTag,
}

/// One edited cell.
#[derive(Debug)]
pub(crate) struct OverlayEntry {
    pub(super) value: EditValue,
    /// The engine's own value and formula before the first edit: what
    /// reverting the cell restores.
    pub(crate) prior_value: LiteralValue,
    pub(crate) prior_formula: Option<ASTNode>,
    /// Index into `SheetPlan::cells` when the source cell is a formula.
    pub(super) source_formula: Option<usize>,
    /// `None` when the source has no `<c>` at this address.
    pub(super) existing: Option<ExistingCell>,
}

/// Rectangles sorted by first row, with the furthest row any earlier one
/// reaches, so a probe stops at the first rectangle that cannot contain it.
#[derive(Debug, Default)]
struct RectSet {
    rects: Vec<SourceRect>,
    reach: Vec<u32>,
}
impl RectSet {
    fn new(mut rects: Vec<SourceRect>) -> Self {
        rects.sort_by_key(|r| (r.first_row, r.first_col));
        let mut furthest = 0;
        let reach = rects
            .iter()
            .map(|r| {
                furthest = furthest.max(r.last_row);
                furthest
            })
            .collect();
        Self { rects, reach }
    }
    fn find(&self, row: u32, col: u32) -> Option<SourceRect> {
        let end = self.rects.partition_point(|r| r.first_row <= row);
        for i in (0..end).rev() {
            if self.reach[i] < row {
                break;
            }
            if self.rects[i].contains(row, col) {
                return Some(self.rects[i]);
            }
        }
        None
    }
}

/// The source facts an edit on one worksheet is classified against.
#[derive(Debug)]
pub(super) struct EditIndex {
    /// Every row; the cells of the rows in `window`.
    pub index: SourceIndex,
    tags: Vec<CellStartTag>,
    unaddressed_rows: Vec<u32>,
    window: RowWindow,
    merges: RectSet,
    footprints: RectSet,
    data_tables: RectSet,
    /// The header row and the totals row of every table: what the table
    /// part says these cells hold.
    table_rows: RectSet,
    /// What a block of rows is scanned inside; `None` when the worksheet's
    /// own start tags could not be taken apart, and every new block then
    /// costs a scan of the whole worksheet.
    frame: Option<Frame>,
}

/// The start tags a row of the worksheet is read under (the root's and
/// `sheetData`'s, with their namespace declarations) and the end tags that
/// close them. A block of rows between the two is a well-formed worksheet
/// that reads as it does in place.
#[derive(Debug)]
struct Frame {
    open: Vec<u8>,
    close: Vec<u8>,
    /// The `sheetData` prefix (`p:` or empty): what a row may be written in.
    prefix: String,
}
impl Frame {
    fn new(data: &[u8], index: &SourceIndex) -> Option<Self> {
        use quick_xml::events::Event;
        if index.sheet_data_empty {
            return None;
        }
        let mut reader = quick_xml::Reader::from_reader(data);
        let (root, root_name) = loop {
            let start = usize::try_from(reader.buffer_position()).ok()?;
            match reader.read_event().ok()? {
                Event::Start(element) => {
                    let end = usize::try_from(reader.buffer_position()).ok()?;
                    break (start..end, element.name().as_ref().to_vec());
                }
                Event::Decl(_) | Event::Comment(_) | Event::PI(_) | Event::Text(_) => {}
                _ => return None,
            }
        };
        if root.end > index.sheet_data.start {
            return None;
        }
        let sheet_data = data.get(index.sheet_data.start..index.sheet_data_open_end)?;
        let name: Vec<u8> = sheet_data
            .get(1..)?
            .iter()
            .take_while(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b'/' | b'>'))
            .copied()
            .collect();
        let prefix = match std::str::from_utf8(&name).ok()?.rsplit_once(':') {
            Some((prefix, _)) => format!("{prefix}:"),
            None => String::new(),
        };
        let mut open = data.get(root)?.to_vec();
        open.extend_from_slice(sheet_data);
        let mut close = b"</".to_vec();
        close.extend_from_slice(&name);
        close.extend_from_slice(b"></");
        close.extend_from_slice(&root_name);
        close.push(b'>');
        Some(Self {
            open,
            close,
            prefix,
        })
    }
}

/// The cells of one block of rows, as a scan of that block alone found them.
struct Block {
    first_row: u32,
    cells: Vec<IndexedCell>,
    tags: Vec<CellStartTag>,
    unaddressed_rows: Vec<u32>,
}

/// One worksheet's edits.
#[derive(Debug, Default)]
pub(super) struct SheetEdits {
    pub cells: BTreeMap<(u32, u32), OverlayEntry>,
    pub index: Option<EditIndex>,
    /// Edited cells the source does not serialize.
    inserted: u64,
    /// The furthest row and column the sheet has reached, counting inserted
    /// cells (it does not shrink when one is reverted).
    extent: (u32, u32),
}

/// One `<c>` of the calculation chain.
#[derive(Debug)]
struct ChainEntry {
    /// The worksheet (plan index) and cell, when the entry names a known one.
    cell: Option<(usize, u32, u32)>,
    /// The effective `i` (sheet id): its own, or the one it inherits.
    id: Option<u32>,
    explicit: bool,
    span: Range<usize>,
    /// Just after the element name: where an attribute can be inserted.
    name_end: usize,
}
#[derive(Debug)]
pub(super) struct CalcChain {
    pub part: String,
    pub data: Vec<u8>,
    entries: Vec<ChainEntry>,
    /// The root has a child that is not a chain entry (an extension list,
    /// say): what it holds is not known, so the chain is not patched.
    opaque: bool,
}
#[derive(Debug, Default)]
enum ChainState {
    #[default]
    Unread,
    Absent,
    Present(CalcChain),
    /// Members declared as a chain that cannot be patched with confidence:
    /// they go when a formula leaves the sheet.
    Unclear(Vec<String>),
}

/// An undo record of one overlay change inside an open action.
struct Undo {
    sheet: usize,
    key: (u32, u32),
    was: Option<OverlayEntry>,
    /// The worksheet's extent before the change.
    extent: (u32, u32),
}
/// What removing entries does to the calculation chain.
#[derive(Debug, PartialEq)]
pub(super) enum ChainEdit {
    Unchanged,
    Replace(Vec<u8>),
    /// The part goes, with its relationship: no entry is left, or the
    /// chain cannot be shown to stop naming every cell that left it.
    Remove,
}
/// What the edits do to the package's calculation chain members.
#[derive(Debug, PartialEq)]
pub(super) enum ChainPlan {
    Unchanged,
    Replace(String, Vec<u8>),
    /// These members go, with every workbook relationship and content-type
    /// declaration that names them.
    Remove(Vec<String>),
}
/// Whether an entry adds a cell to the serialized source.
fn inserts(entry: &OverlayEntry) -> u64 {
    u64::from(entry.existing.is_none() && entry.value != EditValue::Clear)
}

/// Every worksheet's edits and what classifying them needed.
#[derive(Default)]
pub(super) struct Overlay {
    pub sheets: Vec<SheetEdits>,
    chain: ChainState,
    /// Serialized cells of the source, the bound the inserted cells add to.
    serialized: u64,
    /// Overlay changes of the open action, newest last.
    staged: Vec<Undo>,
    /// The open action wrote to the engine.
    pub touched: bool,
}

/// A checked edit, ready to be written to the engine and recorded.
pub(crate) enum Planned {
    /// The cell already holds this content.
    Noop,
    Write(Box<Write>),
}
pub(crate) struct Write {
    pub(super) sheet: usize,
    pub(super) row: u32,
    pub(super) col: u32,
    pub(super) value: EditValue,
    /// The value restores the cell's state before its first edit: the entry
    /// is dropped rather than replaced.
    restores: bool,
    /// The classification of a cell edited for the first time.
    fresh: Option<Fresh>,
}
impl Write {
    /// The value the engine is given for this edit.
    pub(crate) fn literal(&self) -> LiteralValue {
        self.value.literal()
    }
}
struct Fresh {
    prior_value: LiteralValue,
    prior_formula: Option<ASTNode>,
    source_formula: Option<usize>,
    existing: Option<ExistingCell>,
}

pub(super) fn place(sheet: &str, row: u32, col: u32) -> String {
    match formualizer_common::col_letters_from_1based(col) {
        Ok(letters) => format!("{sheet}!{letters}{row}"),
        Err(_) => format!("{sheet}!R{row}C{col}"),
    }
}

/// The cell's own content in the engine: its formula, or the value a user
/// (or the source) put there. A value a spill projects into the cell is not
/// the cell's own.
pub(super) fn own_cell(
    engine: &Engine<WBResolver>,
    sheet: &str,
    row: u32,
    col: u32,
) -> (LiteralValue, Option<ASTNode>) {
    let formula = engine.get_cell(sheet, row, col).and_then(|(ast, _)| ast);
    let value = if formula.is_some() || engine.cell_has_spill_projection(sheet, row, col) {
        LiteralValue::Empty
    } else {
        engine
            .get_cell_value(sheet, row, col)
            .unwrap_or(LiteralValue::Empty)
    };
    (value, formula)
}

impl Overlay {
    pub(super) fn new(plans: &[SheetPlan]) -> Self {
        Self {
            sheets: plans
                .iter()
                .map(|plan| SheetEdits {
                    extent: plan.bounds,
                    ..Default::default()
                })
                .collect(),
            serialized: plans.iter().map(|p| p.serialized as u64).sum(),
            ..Default::default()
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        self.sheets.iter().all(|s| s.cells.is_empty())
    }
    pub(super) fn len(&self) -> usize {
        self.sheets.iter().map(|s| s.cells.len()).sum()
    }
    /// Cells the edits add to the serialized source.
    pub(super) fn inserted(&self) -> u64 {
        self.sheets.iter().map(|s| s.inserted).sum()
    }
    /// The furthest row and column worksheet `sheet` reaches with its edits.
    pub(super) fn extent(&self, sheet: usize) -> (u32, u32) {
        self.sheets[sheet].extent
    }
    pub(super) fn edits(&self, sheets: &[package::Sheet]) -> Vec<XlsxCellEdit> {
        let mut out = Vec::with_capacity(self.len());
        for (sheet, edits) in sheets.iter().zip(&self.sheets) {
            for (&(row, col), entry) in &edits.cells {
                out.push(XlsxCellEdit {
                    sheet: sheet.name.clone(),
                    row,
                    col,
                    content: entry.value.content(),
                });
            }
        }
        out
    }
    /// What the edits do to the calculation chain: nothing while every
    /// source formula is still a formula. A chain that cannot be shown to
    /// stop naming an overwritten formula is removed rather than left stale
    /// (it is optional; a reader rebuilds it).
    pub(super) fn chain_plan(&self, limit: usize) -> Result<ChainPlan, IoError> {
        let gone = |sheet: usize, row: u32, col: u32| {
            self.sheets[sheet]
                .cells
                .get(&(row, col))
                .is_some_and(|entry| entry.source_formula.is_some())
        };
        let overwritten = self
            .sheets
            .iter()
            .flat_map(|sheet| sheet.cells.values())
            .filter(|entry| entry.source_formula.is_some())
            .count();
        if overwritten == 0 {
            return Ok(ChainPlan::Unchanged);
        }
        Ok(match &self.chain {
            ChainState::Unread | ChainState::Absent => ChainPlan::Unchanged,
            ChainState::Unclear(parts) => ChainPlan::Remove(parts.clone()),
            ChainState::Present(chain) => match chain.without(&gone, overwritten, limit)? {
                ChainEdit::Unchanged => ChainPlan::Unchanged,
                ChainEdit::Replace(data) => ChainPlan::Replace(chain.part.clone(), data),
                ChainEdit::Remove => ChainPlan::Remove(vec![chain.part.clone()]),
            },
        })
    }

    /// Index the rows of `rows` on worksheet `sheet`. The first call scans
    /// the worksheet once, for every row's place and the cells of the rows
    /// asked for; classification facts are gathered then. A later call
    /// scans only the blocks of rows it adds, so however the edits are
    /// spread, the bytes scanned stay within a small multiple of the
    /// worksheet.
    pub(super) fn index_rows(
        &mut self,
        sheet: usize,
        plan: &SheetPlan,
        rows: impl IntoIterator<Item = u32>,
        options: &XlsxRecalculateOptions,
    ) -> Result<(), IoError> {
        let edits = &mut self.sheets[sheet];
        let Some(facts) = edits.index.as_mut() else {
            let mut window = RowWindow::default();
            for row in rows {
                window.insert(row);
            }
            let scan = super::sheet::scan_window(&plan.data, options, &window)?;
            let index = scan
                .index
                .ok_or_else(|| unsupported("unindexed edited worksheet", "worksheet"))?;
            edits.index = Some(EditIndex {
                merges: RectSet::new(index.merges.clone()),
                footprints: RectSet::new(
                    plan.ownership
                        .anchors
                        .values()
                        .map(|anchor| anchor.footprint)
                        .collect(),
                ),
                data_tables: RectSet::new(
                    plan.cells
                        .iter()
                        .filter_map(|cell| cell.data_table_ref())
                        .collect(),
                ),
                table_rows: RectSet::new(
                    plan.tables
                        .iter()
                        .flat_map(|table| {
                            let header = table.header.then_some(SourceRect {
                                last_row: table.rect.first_row,
                                ..table.rect
                            });
                            let totals = table.totals.then_some(SourceRect {
                                first_row: table.rect.last_row,
                                ..table.rect
                            });
                            header.into_iter().chain(totals)
                        })
                        .collect(),
                ),
                frame: Frame::new(&plan.data, &index),
                index,
                tags: scan.cell_tags,
                unaddressed_rows: scan.unaddressed_rows,
                window,
            });
            return Ok(());
        };
        let missing: std::collections::BTreeSet<u32> = rows
            .into_iter()
            .filter(|row| !facts.window.contains(*row))
            .map(|row| row.saturating_sub(1) / RowWindow::BLOCK)
            .collect();
        for &block in &missing {
            let first_row = block * RowWindow::BLOCK + 1;
            match facts.scan_block(&plan.data, first_row, options) {
                Some(found) => facts.absorb(found),
                None => {
                    // The block does not read alone as it does in place:
                    // scan the worksheet for everything still missing.
                    let mut window = facts.window.clone();
                    for &block in &missing {
                        window.insert(block * RowWindow::BLOCK + 1);
                    }
                    let scan = super::sheet::scan_window(&plan.data, options, &window)?;
                    facts.index = scan
                        .index
                        .ok_or_else(|| unsupported("unindexed edited worksheet", "worksheet"))?;
                    facts.tags = scan.cell_tags;
                    facts.unaddressed_rows = scan.unaddressed_rows;
                    facts.window = window;
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Check one edit against the source and the edits made so far. Nothing
    /// is changed but the index cache; the engine is only read.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn plan(
        &mut self,
        engine: &Engine<WBResolver>,
        sheets: &[package::Sheet],
        plans: &[SheetPlan],
        archive: &mut package::Archive<'_>,
        options: &XlsxRecalculateOptions,
        (sheet_index, row, col): (usize, u32, u32),
        value: EditValue,
    ) -> Result<Planned, IoError> {
        let sheet = &sheets[sheet_index];
        let plan = &plans[sheet_index];
        let at = || place(&sheet.name, row, col);
        let system = engine.config.date_system;
        if let Some(entry) = self.sheets[sheet_index].cells.get(&(row, col)) {
            if entry.value == value {
                return Ok(Planned::Noop);
            }
            let restores = entry.prior_formula.is_none() && value.is(&entry.prior_value, system);
            return Ok(Planned::Write(Box::new(Write {
                sheet: sheet_index,
                row,
                col,
                value,
                restores,
                fresh: None,
            })));
        }
        if sheet.inert {
            return Err(unsupported(
                format!("edit on a {} (not a worksheet)", sheet.kind),
                at(),
            ));
        }
        if row == 0 || row > 1_048_576 || col == 0 || col > 16_384 {
            return Err(unsupported("edit outside the worksheet grid", at()));
        }
        if col > options.limits.max_columns {
            return Err(unsupported("edit beyond the worksheet width limit", at()));
        }
        // The source formula at this address, if any: marks are in row-major
        // order, as the scan admitted them.
        let source_formula = plan
            .cells
            .binary_search_by_key(&(row, col), |cell| (cell.row, cell.col))
            .ok();
        if let Some(mark) = source_formula.map(|i| &plan.cells[i]) {
            if mark.data_table().is_some() {
                return Err(unsupported("edit of a data table's formula cell", at()));
            }
            if mark.formula_kind == "array" || mark.cm().is_some() {
                return Err(unsupported("edit of an array formula's cell", at()));
            }
            if mark.formula_kind == "shared" && mark.shared_rect().is_some() {
                return Err(unsupported("edit of a shared formula's first cell", at()));
            }
        }
        self.index_rows(sheet_index, plan, [row], options)?;
        let edits = &self.sheets[sheet_index];
        let facts = edits.index.as_ref().expect("indexed above");
        if facts.footprints.find(row, col).is_some() {
            return Err(unsupported("edit inside an array formula's cells", at()));
        }
        if facts.data_tables.find(row, col).is_some() {
            return Err(unsupported("edit inside a data table", at()));
        }
        if let Some(edge) = facts.table_rows.find(row, col) {
            // The table part names each column and says what its totals
            // cell holds; Excel repairs a file whose cells disagree.
            let header = plan
                .tables
                .iter()
                .any(|table| table.header && table.rect.first_row == edge.first_row);
            return Err(unsupported(
                if header {
                    "edit of a table header cell"
                } else {
                    "edit of a table totals cell"
                },
                at(),
            ));
        }
        if let Some(merge) = facts.merges.find(row, col)
            && (merge.first_row, merge.first_col) != (row, col)
        {
            return Err(unsupported(
                "edit of a merged cell other than its top-left cell",
                at(),
            ));
        }
        let position = facts
            .index
            .cells
            .binary_search_by_key(&(row, col), |cell| (cell.row, cell.col))
            .ok();
        let existing = position.map(|i| {
            let cell = &facts.index.cells[i];
            ExistingCell {
                span: cell.span.clone(),
                open_end: cell.open_end,
                empty: cell.empty,
                tag: facts.tags[i].clone(),
            }
        });
        let (prior_value, prior_formula) = own_cell(engine, &sheet.name, row, col);
        if source_formula.is_none() && prior_formula.is_none() && value.is(&prior_value, system) {
            // Equal to the source literal (or clearing a cell that holds
            // nothing): not an edit.
            return Ok(Planned::Noop);
        }
        if existing.is_none() && value != EditValue::Clear {
            facts.check_insertion(row, col, &at)?;
            let inserted = self
                .inserted()
                .checked_add(1)
                .and_then(|n| n.checked_add(self.serialized))
                .ok_or_else(|| unsupported("serialized cell count overflow", at()))?;
            if inserted > options.limits.max_cells as u64 {
                return Err(unsupported("edit beyond the serialized cell limit", at()));
            }
            if options.profile == crate::XlsxRecalculateProfile::Strict {
                let logical: u64 = self
                    .sheets
                    .iter()
                    .enumerate()
                    .map(|(i, s)| {
                        let (rows, cols) = if i == sheet_index {
                            (s.extent.0.max(row), s.extent.1.max(col))
                        } else {
                            s.extent
                        };
                        u64::from(rows) * u64::from(cols)
                    })
                    .fold(0u64, u64::saturating_add);
                if logical > options.limits.max_cells as u64 {
                    return Err(unsupported(
                        "edit beyond the workbook logical cell limit",
                        at(),
                    ));
                }
            }
        }
        if source_formula.is_some() {
            // A formula that becomes a literal leaves the calculation chain.
            self.read_chain(sheets, archive, options)?;
        }
        Ok(Planned::Write(Box::new(Write {
            sheet: sheet_index,
            row,
            col,
            value,
            restores: false,
            fresh: Some(Fresh {
                prior_value,
                prior_formula,
                source_formula,
                existing,
            }),
        })))
    }

    /// Record an edit the engine has taken. Inside an action the change is
    /// kept undoable until [`Self::commit`].
    pub(super) fn record(&mut self, write: Write) {
        let Write {
            sheet,
            row,
            col,
            value,
            restores,
            fresh,
        } = write;
        let edits = &mut self.sheets[sheet];
        let extent = edits.extent;
        let was = if restores {
            edits.cells.remove(&(row, col))
        } else {
            match fresh {
                Some(fresh) => edits.cells.insert(
                    (row, col),
                    OverlayEntry {
                        value,
                        prior_value: fresh.prior_value,
                        prior_formula: fresh.prior_formula,
                        source_formula: fresh.source_formula,
                        existing: fresh.existing,
                    },
                ),
                None => {
                    let entry = edits.cells.get_mut(&(row, col)).expect("planned entry");
                    let old = std::mem::replace(&mut entry.value, value);
                    Some(OverlayEntry {
                        value: old,
                        prior_value: entry.prior_value.clone(),
                        prior_formula: entry.prior_formula.clone(),
                        source_formula: entry.source_formula,
                        existing: entry.existing.clone(),
                    })
                }
            }
        };
        edits.recount((row, col), was.as_ref());
        self.touched = true;
        self.staged.push(Undo {
            sheet,
            key: (row, col),
            was,
            extent,
        });
    }

    /// Drop one entry (a revert), returning what the engine must be given.
    pub(super) fn take(&mut self, sheet: usize, row: u32, col: u32) -> Option<OverlayEntry> {
        let edits = &mut self.sheets[sheet];
        let entry = edits.cells.remove(&(row, col))?;
        edits.recount((row, col), Some(&entry));
        Some(entry)
    }
    /// Put back an entry [`Self::take`] removed: the revert did not happen.
    pub(super) fn restore(&mut self, sheet: usize, row: u32, col: u32, entry: OverlayEntry) {
        let edits = &mut self.sheets[sheet];
        edits.cells.insert((row, col), entry);
        edits.recount((row, col), None);
    }

    /// Keep the open action's overlay changes.
    pub(super) fn commit(&mut self) {
        self.staged.clear();
        self.touched = false;
    }
    /// Undo the open action's overlay changes, newest first.
    pub(super) fn rollback(&mut self) {
        while let Some(Undo {
            sheet,
            key,
            was,
            extent,
        }) = self.staged.pop()
        {
            let edits = &mut self.sheets[sheet];
            let undone = match was {
                Some(entry) => edits.cells.insert(key, entry),
                None => edits.cells.remove(&key),
            };
            edits.recount(key, undone.as_ref());
            edits.extent = extent;
        }
        self.touched = false;
    }

    fn read_chain(
        &mut self,
        sheets: &[package::Sheet],
        archive: &mut package::Archive<'_>,
        options: &XlsxRecalculateOptions,
    ) -> Result<(), IoError> {
        if !matches!(self.chain, ChainState::Unread) {
            return Ok(());
        }
        let part = match package::calc_chain_parts(archive, options)? {
            package::CalcChainParts::Absent => {
                self.chain = ChainState::Absent;
                return Ok(());
            }
            package::CalcChainParts::Unclear(parts) => {
                self.chain = ChainState::Unclear(parts);
                return Ok(());
            }
            package::CalcChainParts::One(part) => part,
        };
        let data = package::read_part(archive, &part, options.limits.max_worksheet_bytes)?;
        let (entries, opaque) = chain_entries(&data, sheets)
            .ok_or_else(|| unsupported("unreadable calculation chain", part.clone()))?;
        self.chain = ChainState::Present(CalcChain {
            part,
            data,
            entries,
            opaque,
        });
        Ok(())
    }
}

impl SheetEdits {
    /// Bring the inserted-cell count and the extent up to date after the
    /// entry at `key` replaced `was`.
    fn recount(&mut self, key: (u32, u32), was: Option<&OverlayEntry>) {
        let now = self.cells.get(&key);
        self.inserted = self.inserted + now.map_or(0, inserts) - was.map_or(0, inserts);
        if now.is_some_and(|e| e.value != EditValue::Clear) {
            self.extent = (self.extent.0.max(key.0), self.extent.1.max(key.1));
        }
    }
}

impl EditIndex {
    /// The cells of the rows `first_row..first_row + BLOCK`, from a scan of
    /// their bytes alone inside the worksheet's own start tags. `None` when
    /// that scan cannot be shown to read the rows as the whole worksheet
    /// does; the caller then scans the worksheet.
    fn scan_block(
        &self,
        data: &[u8],
        first_row: u32,
        options: &XlsxRecalculateOptions,
    ) -> Option<Block> {
        let frame = self.frame.as_ref()?;
        let rows = &self.index.rows;
        let lo = rows.partition_point(|r| r.row < first_row);
        let hi = rows.partition_point(|r| r.row < first_row.saturating_add(RowWindow::BLOCK));
        let mut found = Block {
            first_row,
            cells: Vec::new(),
            tags: Vec::new(),
            unaddressed_rows: Vec::new(),
        };
        let (Some(first), Some(last)) = (rows.get(lo), hi.checked_sub(1).and_then(|i| rows.get(i)))
        else {
            return Some(found);
        };
        if lo >= hi {
            return Some(found);
        }
        // A row written without a number takes it from the row before: an
        // empty row with the number before the block's first stands in for
        // everything the block leaves out.
        let anchor = if first.row > 1 {
            format!("<{}row r=\"{}\"/>", frame.prefix, first.row - 1)
        } else {
            String::new()
        };
        let source = data.get(first.span.start..last.span.end)?;
        let at = frame.open.len() + anchor.len();
        let mut document = Vec::with_capacity(at + source.len() + frame.close.len());
        document.extend_from_slice(&frame.open);
        document.extend_from_slice(anchor.as_bytes());
        document.extend_from_slice(source);
        document.extend_from_slice(&frame.close);
        let mut window = RowWindow::default();
        window.insert(first_row);
        let scan = super::sheet::scan_window(&document, options, &window).ok()?;
        let index = scan.index?;
        // Where a place in the document is in the worksheet.
        let place = |offset: usize| -> Option<usize> {
            offset.checked_sub(at)?.checked_add(first.span.start)
        };
        let span = |span: &Range<usize>| Some(place(span.start)?..place(span.end)?);
        let within = |span: &Option<Range<usize>>| match span {
            Some(inner) => span_of(inner, &place).map(Some),
            None => Some(None),
        };
        // The same rows, at the same places, as the worksheet scan found.
        let scanned = index.rows.get(usize::from(!anchor.is_empty())..)?;
        if scanned.len() != hi - lo
            || scan.cell_tags.len() != index.cells.len()
            || !scanned.iter().zip(&rows[lo..hi]).all(|(block, sheet)| {
                block.row == sheet.row && span(&block.span).as_ref() == Some(&sheet.span)
            })
        {
            return None;
        }
        for (cell, tag) in index.cells.into_iter().zip(scan.cell_tags) {
            found.cells.push(IndexedCell {
                span: span(&cell.span)?,
                open_end: place(cell.open_end)?,
                kind_span: within(&cell.kind_span)?,
                value: within(&cell.value)?,
                inline: within(&cell.inline)?,
                array_follower_formula: within(&cell.array_follower_formula)?,
                ..cell
            });
            let mut content = tag.content;
            for attribute in &mut content {
                *attribute = within(attribute)?;
            }
            found.tags.push(CellStartTag {
                addressed: tag.addressed,
                content,
            });
        }
        found.unaddressed_rows = scan
            .unaddressed_rows
            .into_iter()
            .filter(|row| *row >= first_row)
            .collect();
        Some(found)
    }

    /// Add a scanned block to the index: its cells go in coordinate order
    /// and every row is given its cells again.
    fn absorb(&mut self, block: Block) {
        let at = self
            .index
            .cells
            .partition_point(|cell| cell.row < block.first_row);
        self.index.cells.splice(at..at, block.cells);
        self.tags.splice(at..at, block.tags);
        let cells = &self.index.cells;
        let mut next = 0;
        for row in &mut self.index.rows {
            let start = next;
            while cells.get(next).is_some_and(|cell| cell.row == row.row) {
                next += 1;
            }
            row.cells = start..next;
        }
        self.unaddressed_rows.extend(block.unaddressed_rows);
        self.unaddressed_rows.sort_unstable();
        self.unaddressed_rows.dedup();
        self.window.insert(block.first_row);
    }

    /// A cell or row written without an address takes its place from the one
    /// before it: an insertion in front of it that changed that place is
    /// refused.
    fn check_insertion(&self, row: u32, col: u32, at: &dyn Fn() -> String) -> Result<(), IoError> {
        match self.index.rows.binary_search_by_key(&row, |r| r.row) {
            Ok(r) => {
                let range = self.index.rows[r].cells.clone();
                let cells = &self.index.cells[range.clone()];
                let next = cells.partition_point(|c| c.col < col);
                if let Some(cell) = cells.get(next)
                    && !self.tags[range.start + next].addressed
                    && cell.col != col + 1
                {
                    return Err(unsupported(
                        "edit would move a following cell without an address",
                        at(),
                    ));
                }
            }
            Err(r) => {
                if let Some(next) = self.index.rows.get(r)
                    && self.unaddressed_rows.binary_search(&next.row).is_ok()
                    && next.row != row + 1
                {
                    return Err(unsupported(
                        "edit would move a following row without a number",
                        at(),
                    ));
                }
            }
        }
        Ok(())
    }
}

fn span_of(span: &Range<usize>, place: &dyn Fn(usize) -> Option<usize>) -> Option<Range<usize>> {
    Some(place(span.start)?..place(span.end)?)
}

/// Every `<c>` of a calculation chain with its place in the part, and
/// whether the root has any other child. `None` when the part is not a
/// readable chain.
fn chain_entries(data: &[u8], sheets: &[package::Sheet]) -> Option<(Vec<ChainEntry>, bool)> {
    use quick_xml::events::Event;
    use quick_xml::name::ResolveResult;
    let text = std::str::from_utf8(data).ok()?;
    let mut reader = quick_xml::NsReader::from_str(text);
    reader.config_mut().check_end_names = true;
    let by_id: BTreeMap<u32, usize> = sheets
        .iter()
        .enumerate()
        .map(|(i, s)| (s.sheet_id, i))
        .collect();
    let mut entries: Vec<ChainEntry> = Vec::new();
    let mut depth = 0usize;
    let mut roots = 0usize;
    let mut current: Option<u32> = None;
    let mut opaque = false;
    // An entry written as a start and end tag pair, until its end tag.
    let mut open: Option<usize> = None;
    loop {
        let start = reader.buffer_position() as usize;
        let (resolved, event) = reader.read_resolved_event().ok()?;
        let main = matches!(resolved, ResolveResult::Bound(ns) if ns.as_ref() == super::xml::MAIN.as_bytes());
        let end = reader.buffer_position() as usize;
        let (element, empty) = match &event {
            Event::Start(e) => (e, false),
            Event::Empty(e) => (e, true),
            Event::End(_) => {
                depth = depth.checked_sub(1)?;
                if depth == 1
                    && let Some(entry) = open.take()
                {
                    entries[entry].span.end = end;
                }
                continue;
            }
            Event::Eof => break,
            _ => continue,
        };
        let local = element.local_name();
        if depth == 0 {
            roots += 1;
            if roots != 1 || !main || local.as_ref() != b"calcChain" {
                return None;
            }
        } else if depth == 1 && main && local.as_ref() == b"c" {
            let (mut r, mut i) = (None, None);
            for a in element.attributes() {
                let a = a.ok()?;
                match a.key.as_ref() {
                    b"r" => r = Some(a.value),
                    b"i" => i = Some(a.value),
                    _ => {}
                }
            }
            let explicit = i.is_some();
            if let Some(id) = i {
                current = Some(std::str::from_utf8(&id).ok()?.parse::<u32>().ok()?);
            }
            let coordinate = r
                .as_deref()
                .and_then(|r| std::str::from_utf8(r).ok())
                .and_then(|r| {
                    crate::xlsx::xml::plain_coord(r).or_else(|| {
                        formualizer_common::coord::parse_a1_1based(r)
                            .ok()
                            .map(|(row, col, _, _)| (row, col))
                    })
                });
            let cell = match (current.and_then(|id| by_id.get(&id)), coordinate) {
                (Some(&sheet), Some((row, col))) => Some((sheet, row, col)),
                _ => None,
            };
            if !empty {
                open = Some(entries.len());
            }
            entries.push(ChainEntry {
                cell,
                id: current,
                explicit,
                span: start..end,
                name_end: start + 1 + element.name().as_ref().len(),
            });
        } else if depth == 1 {
            opaque = true;
        }
        if !empty {
            depth += 1;
        }
    }
    (roots == 1 && depth == 0).then_some((entries, opaque))
}

impl CalcChain {
    /// The chain without the entries of `gone` (worksheet, row, column).
    /// `overwritten` is how many cells `gone` holds for: the chain is
    /// removed unless an entry was found for each of them and every entry
    /// names a known cell, so no entry that may name one of them is kept.
    /// An entry that inherited its sheet id from a removed one is given
    /// that id.
    pub(super) fn without(
        &self,
        gone: &dyn Fn(usize, u32, u32) -> bool,
        overwritten: usize,
        limit: usize,
    ) -> Result<ChainEdit, IoError> {
        if overwritten == 0 {
            return Ok(ChainEdit::Unchanged);
        }
        if self.opaque || self.entries.iter().any(|entry| entry.cell.is_none()) {
            return Ok(ChainEdit::Remove);
        }
        let mut patches = Vec::new();
        let mut removed = std::collections::BTreeSet::new();
        let mut kept = 0usize;
        let mut inherited: Option<u32> = None;
        for entry in &self.entries {
            if let Some(cell) = entry
                .cell
                .filter(|&(sheet, row, col)| gone(sheet, row, col))
            {
                removed.insert(cell);
                patches.push(super::Patch {
                    span: entry.span.clone(),
                    replacement: Vec::new(),
                });
                continue;
            }
            kept += 1;
            if !entry.explicit
                && let Some(id) = entry.id
                && inherited != Some(id)
            {
                patches.push(super::Patch {
                    span: entry.name_end..entry.name_end,
                    replacement: format!(" i=\"{id}\"").into_bytes(),
                });
            }
            inherited = entry.id;
        }
        if kept == 0 || removed.len() != overwritten {
            return Ok(ChainEdit::Remove);
        }
        super::apply_patches(&self.data, patches, limit).map(ChainEdit::Replace)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rect_set_probes_stop_at_the_reach() {
        let rect = |first_row, first_col, last_row, last_col| SourceRect {
            first_row,
            first_col,
            last_row,
            last_col,
        };
        let set = RectSet::new(vec![
            rect(10, 1, 12, 2),
            rect(1, 1, 3, 3),
            rect(2, 5, 50, 5),
            rect(20, 1, 20, 1),
        ]);
        assert_eq!(set.find(2, 2), Some(rect(1, 1, 3, 3)));
        assert_eq!(set.find(30, 5), Some(rect(2, 5, 50, 5)));
        assert_eq!(set.find(11, 2), Some(rect(10, 1, 12, 2)));
        assert_eq!(set.find(20, 1), Some(rect(20, 1, 20, 1)));
        for (row, col) in [(4, 1), (30, 4), (51, 5), (13, 1), (21, 1)] {
            assert_eq!(set.find(row, col), None, "R{row}C{col}");
        }
        assert_eq!(RectSet::default().find(1, 1), None);
    }

    fn sheets() -> Vec<package::Sheet> {
        [(1, "One"), (4, "Two")]
            .into_iter()
            .map(|(sheet_id, name)| package::Sheet {
                name: name.into(),
                part: String::new(),
                inert: false,
                kind: "worksheet",
                sheet_id,
                tables: Default::default(),
            })
            .collect()
    }
    fn chain(body: &str) -> CalcChain {
        let data = format!(
            "<calcChain xmlns=\"{}\">{body}</calcChain>",
            super::super::xml::MAIN
        )
        .into_bytes();
        let (entries, opaque) = chain_entries(&data, &sheets()).expect("readable chain");
        CalcChain {
            part: "xl/calcChain.xml".into(),
            data,
            entries,
            opaque,
        }
    }
    fn without(chain: &CalcChain, gone: &[(usize, u32, u32)]) -> ChainEdit {
        chain
            .without(&|s, r, c| gone.contains(&(s, r, c)), gone.len(), 1 << 20)
            .unwrap()
    }
    fn text(edit: ChainEdit) -> String {
        match edit {
            ChainEdit::Replace(data) => String::from_utf8(data).unwrap(),
            other => panic!("expected a rewritten chain, got {other:?}"),
        }
    }

    #[test]
    fn a_removed_chain_entry_hands_its_sheet_id_on() {
        let c = chain(
            "<c r=\"B1\" i=\"1\"/><c r=\"B2\"/><c r=\"A1\" i=\"4\"/><c r=\"A2\"/><c r=\"A3\" l=\"1\"></c>",
        );
        // No formula was overwritten: no rewrite.
        assert_eq!(without(&c, &[]), ChainEdit::Unchanged);
        // An overwritten formula the chain has no entry for: the chain
        // cannot be trusted to list what is left.
        assert_eq!(without(&c, &[(0, 9, 9)]), ChainEdit::Remove);
        // A2 inherited sheet 4 from A1; without A1 it would read as sheet 1.
        let out = text(without(&c, &[(1, 1, 1)]));
        assert!(
            out.ends_with("<c r=\"B1\" i=\"1\"/><c r=\"B2\"/><c i=\"4\" r=\"A2\"/><c r=\"A3\" l=\"1\"></c></calcChain>"),
            "{out}"
        );
        // The first entry of the part: the next one takes its id.
        let out = text(without(&c, &[(0, 1, 2)]));
        assert!(
            out.contains("<c i=\"1\" r=\"B2\"/><c r=\"A1\" i=\"4\"/>"),
            "{out}"
        );
        // An entry written as a start and end tag pair goes whole.
        let out = text(without(&c, &[(1, 3, 1)]));
        assert!(out.ends_with("<c r=\"A2\"/></calcChain>"), "{out}");
        // Every entry gone: the part goes.
        assert_eq!(
            without(&c, &[(0, 1, 2), (0, 2, 2), (1, 1, 1), (1, 2, 1), (1, 3, 1)]),
            ChainEdit::Remove
        );
    }

    #[test]
    fn an_unreadable_chain_is_not_patched() {
        for data in [
            "<calcChain><c r=\"A1\" i=\"1\"/></calcChain>".to_owned(),
            format!(
                "<calcChain xmlns=\"{}\"><c r=\"A1\" i=\"1\">",
                super::super::xml::MAIN
            ),
            format!("<other xmlns=\"{}\"/>", super::super::xml::MAIN),
        ] {
            assert!(
                chain_entries(data.as_bytes(), &sheets()).is_none(),
                "{data}"
            );
        }
        // An entry that names no known cell may name the overwritten one:
        // an unlisted sheet id, no sheet id at all, a coordinate that is
        // not one, or anything else under the root.
        for body in [
            "<c r=\"A1\" i=\"9\"/><c r=\"B1\" i=\"1\"/>",
            "<c r=\"A1\"/><c r=\"B1\" i=\"1\"/>",
            "<c r=\" A1 \" i=\"1\"/><c r=\"B1\"/>",
            "<extLst><c r=\"A1\" i=\"1\"/></extLst><c r=\"B1\" i=\"1\"/>",
        ] {
            assert_eq!(
                without(&chain(body), &[(0, 1, 2)]),
                ChainEdit::Remove,
                "{body}"
            );
            assert_eq!(without(&chain(body), &[]), ChainEdit::Unchanged, "{body}");
        }
    }

    #[test]
    fn edit_values_are_checked_and_normalised() {
        let ok = |content| EditValue::from_content(&content, "S!A1").unwrap();
        assert_eq!(ok(XlsxCellContent::Number(-0.0)), EditValue::Number(0.0));
        assert_eq!(
            ok(XlsxCellContent::Text(" a\r\n\u{1F600} ".into())),
            EditValue::Text(" a\r\n\u{1F600} ".into())
        );
        for content in [
            XlsxCellContent::Number(f64::NAN),
            XlsxCellContent::Number(f64::INFINITY),
            XlsxCellContent::Text("a\u{1}b".into()),
            XlsxCellContent::Text("a_x0041_b".into()),
            XlsxCellContent::Text("x".repeat(32_768)),
            XlsxCellContent::Formula("=A1".into()),
        ] {
            assert!(
                matches!(
                    EditValue::from_content(&content, "S!A1"),
                    Err(IoError::Unsupported { .. })
                ),
                "{content:?}"
            );
        }
        assert_eq!(
            ok(XlsxCellContent::Text("x".repeat(32_767))),
            EditValue::Text("x".repeat(32_767))
        );
        let system = DateSystem::Excel1900;
        let date = LiteralValue::Date(chrono::NaiveDate::from_ymd_opt(2024, 1, 2).unwrap());
        assert_eq!(
            EditValue::from_literal(&date, system, "S!A1").unwrap(),
            EditValue::Number(45_293.0)
        );
        assert!(EditValue::Number(45_293.0).is(&date, system));
        assert!(!EditValue::Number(1.0).is(&LiteralValue::Boolean(true), system));
        assert!(!EditValue::Text("1".into()).is(&LiteralValue::Number(1.0), system));
        assert!(EditValue::Clear.is(&LiteralValue::Empty, system));
        for value in [
            LiteralValue::Error(formualizer_common::ExcelError::new(
                formualizer_common::ExcelErrorKind::Num,
            )),
            LiteralValue::Array(vec![]),
            LiteralValue::Pending,
        ] {
            assert!(EditValue::from_literal(&value, system, "S!A1").is_err());
        }
    }
}
