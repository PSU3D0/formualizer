use crate::SheetId;
use crate::engine::graph::DependencyGraph;
use crate::engine::vertex::{VertexId, VertexKind};
use crate::reference::RangeRef;
use formualizer_common::{ExcelError, ExcelErrorKind};

#[inline]
fn normalize_table_key(name: &str) -> String {
    name.to_lowercase()
}

/// Native workbook table (Excel ListObject) metadata.
#[derive(Debug, Clone)]
pub(crate) struct TableEntry {
    pub(crate) name: String,
    pub(crate) range: RangeRef,
    pub(crate) header_row: bool,
    pub(crate) headers: Vec<String>,
    pub(crate) totals_row: bool,
    pub(crate) empty_body: bool,
    pub(crate) vertex: VertexId,
}

/// Resolved 0-based inclusive rectangle for a structured table reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvedTableRange {
    Rect {
        /// The selected row tracks the evaluating cell within the data body.
        current_row: bool,
        sr0: u32,
        sc0: u32,
        er0: u32,
        ec0: u32,
    },
    Empty,
}

impl TableEntry {
    pub fn sheet_id(&self) -> SheetId {
        self.range.start.sheet_id
    }

    pub fn col_index(&self, header: &str) -> Option<usize> {
        let header_key = header.to_lowercase();
        self.headers
            .iter()
            .position(|h| h.to_lowercase() == header_key)
    }

    /// Resolve a structured-reference specifier against this table's bounds and
    /// optional evaluating cell context (needed for `#This Row` / `@`).
    pub(crate) fn resolve_specifier_range(
        &self,
        spec: Option<&formualizer_parse::parser::TableSpecifier>,
        current_cell: Option<crate::reference::CellRef>,
    ) -> Result<ResolvedTableRange, ExcelError> {
        use formualizer_parse::parser::{SpecialItem, TableRowSpecifier, TableSpecifier};

        const HEADERS: u8 = 1;
        const DATA: u8 = 2;
        const TOTALS: u8 = 4;
        const THIS_ROW: u8 = 8;
        const ALL: u8 = 16;

        fn fold_spec(
            table: &TableEntry,
            spec: &TableSpecifier,
            rows: &mut u8,
            cols: &mut Option<(usize, usize)>,
        ) -> Result<(), ExcelError> {
            let bit = match spec {
                TableSpecifier::All | TableSpecifier::SpecialItem(SpecialItem::All) => Some(ALL),
                TableSpecifier::Data | TableSpecifier::SpecialItem(SpecialItem::Data) => Some(DATA),
                TableSpecifier::Headers | TableSpecifier::SpecialItem(SpecialItem::Headers) => {
                    Some(HEADERS)
                }
                TableSpecifier::Totals | TableSpecifier::SpecialItem(SpecialItem::Totals) => {
                    Some(TOTALS)
                }
                TableSpecifier::SpecialItem(SpecialItem::ThisRow)
                | TableSpecifier::Row(TableRowSpecifier::Current) => Some(THIS_ROW),
                TableSpecifier::Column(col) => {
                    let Some(idx) = table.col_index(col) else {
                        return Err(ExcelError::new(ExcelErrorKind::Ref)
                            .with_message("Column refers to unknown table column".to_string()));
                    };
                    if cols.replace((idx, idx)).is_some() {
                        return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                            "Duplicate column specifier in structured reference".to_string(),
                        ));
                    }
                    None
                }
                TableSpecifier::ColumnRange(start, end) => {
                    let Some(si) = table.col_index(start) else {
                        return Err(ExcelError::new(ExcelErrorKind::Ref)
                            .with_message("Column range refers to unknown column(s)".to_string()));
                    };
                    let Some(ei) = table.col_index(end) else {
                        return Err(ExcelError::new(ExcelErrorKind::Ref)
                            .with_message("Column range refers to unknown column(s)".to_string()));
                    };
                    let span = (si.min(ei), si.max(ei));
                    if cols.replace(span).is_some() {
                        return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                            "Duplicate column specifier in structured reference".to_string(),
                        ));
                    }
                    None
                }
                TableSpecifier::Combination(parts) => {
                    for part in parts {
                        fold_spec(table, part, rows, cols)?;
                    }
                    None
                }
                TableSpecifier::Row(_) => {
                    return Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(
                        "Complex structured references not yet supported".to_string(),
                    ));
                }
            };
            if let Some(b) = bit {
                if *rows & b != 0 {
                    return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                        "Duplicate row specifier in structured reference".to_string(),
                    ));
                }
                *rows |= b;
            }
            Ok(())
        }

        let mut rows: u8 = 0;
        let mut cols: Option<(usize, usize)> = None;
        match spec {
            Some(s) => fold_spec(self, s, &mut rows, &mut cols)?,
            None => {
                // Bare table name means its data body (same as `Table[#Data]`).
                rows = DATA;
            }
        }
        if rows == 0 {
            rows = DATA;
        }

        let sr0 = self.range.start.coord.row();
        let sc0 = self.range.start.coord.col();
        let er0 = self.range.end.coord.row();
        let ec0 = self.range.end.coord.col();
        let data_sr0 = if self.empty_body {
            er0.saturating_add(1)
        } else if self.header_row {
            sr0.saturating_add(1)
        } else {
            sr0
        };
        let data_er0 = if self.totals_row {
            er0.saturating_sub(1)
        } else {
            er0
        };

        let (sel_sc0, sel_ec0) = match cols {
            Some((a, b)) => (sc0 + a as u32, sc0 + b as u32),
            None => (sc0, ec0),
        };

        if rows == ALL {
            return Ok(ResolvedTableRange::Rect {
                current_row: false,
                sr0,
                sc0: sel_sc0,
                er0,
                ec0: sel_ec0,
            });
        }

        if rows == THIS_ROW {
            let Some(cell) = current_cell else {
                return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                    "#This Row structured reference requires a cell context".to_string(),
                ));
            };
            if cell.sheet_id != self.sheet_id() {
                return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                    "#This Row structured reference is on a different sheet than the table"
                        .to_string(),
                ));
            }
            let row0 = cell.coord.row();
            if self.empty_body || row0 < data_sr0 || row0 > data_er0 {
                return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                    "#This Row structured reference is outside the table's data rows".to_string(),
                ));
            }
            return Ok(ResolvedTableRange::Rect {
                current_row: true,
                sr0: row0,
                sc0: sel_sc0,
                er0: row0,
                ec0: sel_ec0,
            });
        }

        // Invalid combination (e.g., #All with #Data, or #This Row with #Headers).
        if rows & !(HEADERS | DATA | TOTALS) != 0 {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                "Invalid combination of special items in structured reference".to_string(),
            ));
        }

        if (rows & HEADERS) != 0 && !self.header_row {
            if rows == HEADERS {
                return Ok(ResolvedTableRange::Empty);
            }
            return Err(ExcelError::new(ExcelErrorKind::Ref)
                .with_message("Table has no header row".to_string()));
        }
        if (rows & TOTALS) != 0 && !self.totals_row {
            if rows == TOTALS {
                return Ok(ResolvedTableRange::Empty);
            }
            return Err(ExcelError::new(ExcelErrorKind::Ref)
                .with_message("Table has no totals row".to_string()));
        }
        if rows == (HEADERS | TOTALS) && !self.empty_body && data_sr0 <= data_er0 {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                "Non-contiguous structured reference (#Headers and #Totals)".to_string(),
            ));
        }

        let sel_sr0 = if (rows & HEADERS) != 0 {
            sr0
        } else if (rows & DATA) != 0 {
            data_sr0
        } else {
            er0
        };
        let sel_er0 = if (rows & TOTALS) != 0 {
            er0
        } else if (rows & DATA) != 0 {
            data_er0
        } else {
            sr0
        };

        if sel_sr0 > sel_er0 || sel_sc0 > sel_ec0 {
            return Ok(ResolvedTableRange::Empty);
        }

        Ok(ResolvedTableRange::Rect {
            current_row: false,
            sr0: sel_sr0,
            sc0: sel_sc0,
            er0: sel_er0,
            ec0: sel_ec0,
        })
    }
}

impl DependencyGraph {
    /// Empty table cells obstruct arrays just as populated table cells do.
    pub(crate) fn table_intersects_spill(
        &self,
        anchor: crate::reference::CellRef,
        end_row: u32,
        end_col: u32,
    ) -> bool {
        self.tables.values().any(|t| {
            t.sheet_id() == anchor.sheet_id
                && t.range.start.coord.row() <= end_row
                && anchor.coord.row() <= t.range.end.coord.row()
                && t.range.start.coord.col() <= end_col
                && anchor.coord.col() <= t.range.end.coord.col()
        })
    }

    #[inline]
    fn table_lookup_key(&self, name: &str) -> String {
        if self.config.case_sensitive_tables {
            name.to_string()
        } else {
            normalize_table_key(name)
        }
    }

    fn canonical_table_name(&self, name: &str) -> Option<String> {
        let key = self.table_lookup_key(name);
        self.tables_lookup.get(&key).cloned()
    }

    pub(crate) fn resolve_table_entry(&self, name: &str) -> Option<&TableEntry> {
        if self.config.case_sensitive_tables {
            self.tables.get(name)
        } else {
            let key = self.table_lookup_key(name);
            self.tables_lookup
                .get(&key)
                .and_then(|canon| self.tables.get(canon))
        }
    }

    pub(crate) fn table_by_vertex(&self, vertex: VertexId) -> Option<&TableEntry> {
        self.table_vertex_lookup
            .get(&vertex)
            .and_then(|name| self.tables.get(name))
    }

    /// Canonical names of every defined table, sorted for deterministic output.
    pub fn table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.tables.values().map(|t| t.name.clone()).collect();
        names.sort();
        names
    }

    pub fn define_table(
        &mut self,
        name: &str,
        range: RangeRef,
        header_row: bool,
        headers: Vec<String>,
        totals_row: bool,
    ) -> Result<(), ExcelError> {
        if name.is_empty() {
            return Err(ExcelError::new(ExcelErrorKind::Name)
                .with_message("Table name cannot be empty".to_string()));
        }

        let key = self.table_lookup_key(name);
        if let Some(existing) = self.tables_lookup.get(&key) {
            return Err(ExcelError::new(ExcelErrorKind::Name).with_message(format!(
                "Table collision under normalization: '{name}' conflicts with '{existing}'"
            )));
        }

        // A table has a range, but the *vertex* that represents the table symbol has no
        // position: it is identified by name. Parking it on the range's anchor cell put it
        // in the sheet index, where grid queries and structural edits could reach it (#304).
        // Dependencies on the table's cells are carried by the stripe registration below.
        let sheet_id = range.start.sheet_id;
        let vertex = self.allocate_symbol_vertex(VertexKind::Table, sheet_id);

        // Register stripes for the full table region so cell edits inside the table
        // propagate to formulas that depend on the table.
        self.register_table_range_deps(vertex, &range);

        let entry = TableEntry {
            name: name.to_string(),
            range,
            header_row,
            headers,
            totals_row,
            empty_body: range.start.coord.row() + 1 + u32::from(header_row)
                > (range.end.coord.row() + 1).saturating_sub(u32::from(totals_row)),
            vertex,
        };

        let original = name.to_string();
        self.tables.insert(original.clone(), entry);
        self.tables_lookup
            .insert(self.table_lookup_key(&original), original.clone());
        self.table_vertex_lookup.insert(vertex, original);
        self.authority_note_symbol(Some(vertex));
        self.bump_symbol_revision();
        self.resolve_pending_symbol("table", name);
        Ok(())
    }

    pub fn update_table(
        &mut self,
        name: &str,
        new_range: RangeRef,
        header_row: bool,
        headers: Vec<String>,
        totals_row: bool,
    ) -> Result<(), ExcelError> {
        let Some(canon) = self.canonical_table_name(name) else {
            return Err(ExcelError::new(ExcelErrorKind::Name)
                .with_message(format!("Unknown table: {name}")));
        };

        let vertex = self.tables.get(&canon).map(|t| t.vertex).ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Name).with_message(format!("Unknown table: {name}"))
        })?;

        // Replace range deps (cleans old stripes).
        self.remove_dependent_edges(vertex);
        self.register_table_range_deps(vertex, &new_range);

        if let Some(existing) = self.tables.get_mut(&canon) {
            existing.range = new_range;
            existing.header_row = header_row;
            existing.headers = headers;
            existing.totals_row = totals_row;
            existing.empty_body = new_range.start.coord.row() + 1 + u32::from(header_row)
                > (new_range.end.coord.row() + 1).saturating_sub(u32::from(totals_row));
        }

        // Propagate to dependents.
        self.mark_dirty(vertex);
        self.authority_note_symbol(Some(vertex));
        self.bump_symbol_revision();
        Ok(())
    }

    /// Resize only the row extent, preserving the table identity and columns.
    pub fn resize_table(
        &mut self,
        name: &str,
        new_range: RangeRef,
    ) -> Result<RangeRef, ExcelError> {
        self.resize_table_body(name, new_range, false)
    }

    pub fn resize_table_body(
        &mut self,
        name: &str,
        new_range: RangeRef,
        empty_body: bool,
    ) -> Result<RangeRef, ExcelError> {
        let entry = self.resolve_table_entry(name).cloned().ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Name).with_message(format!("Unknown table: {name}"))
        })?;
        if new_range.start != entry.range.start
            || new_range.end.sheet_id != entry.sheet_id()
            || new_range.end.coord.col() != entry.range.end.coord.col()
            || new_range.end.coord.row() < entry.range.start.coord.row()
        {
            return Err(ExcelError::new(ExcelErrorKind::Value)
                .with_message("Table resize must preserve its sheet, start, and columns"));
        }
        let old_range = entry.range;
        if old_range == new_range && entry.empty_body == empty_body {
            return Ok(old_range);
        }
        let sheet_id = entry.sheet_id();
        self.update_table(
            name,
            new_range,
            entry.header_row,
            entry.headers,
            entry.totals_row,
        )?;
        let canon = self.canonical_table_name(name).expect("validated table");
        self.tables
            .get_mut(&canon)
            .expect("validated table")
            .empty_body = empty_body;
        // Also invalidate ordinary cell/range readers in the old/new union.
        self.mark_dirty_rects(&[(
            sheet_id,
            old_range.start.coord.row(),
            old_range.end.coord.row().max(new_range.end.coord.row()),
            old_range.start.coord.col(),
            old_range.end.coord.col(),
        )]);
        Ok(old_range)
    }

    /// Logically empty tables whose reserved body contains this cell.
    pub(crate) fn empty_tables_at(&self, cell: crate::reference::CellRef) -> Vec<TableEntry> {
        self.tables
            .values()
            .filter(|t| {
                t.empty_body
                    && t.sheet_id() == cell.sheet_id
                    && cell.coord.row() >= t.range.start.coord.row() + u32::from(t.header_row)
                    && cell.coord.row()
                        <= t.range
                            .end
                            .coord
                            .row()
                            .saturating_sub(u32::from(t.totals_row))
                    && cell.coord.col() >= t.range.start.coord.col()
                    && cell.coord.col() <= t.range.end.coord.col()
            })
            .cloned()
            .collect()
    }

    /// Logically empty tables on `sheet_id` whose reserved body intersects at
    /// least one cell accepted by `has_non_empty_in_body(body_r0, body_r1, body_c0, body_c1)`.
    pub(crate) fn empty_tables_with_non_empty_in_body(
        &self,
        sheet_id: crate::SheetId,
        mut has_non_empty_in_body: impl FnMut(u32, u32, u32, u32) -> bool,
    ) -> Vec<TableEntry> {
        if self.tables.is_empty() {
            return Vec::new();
        }
        self.tables
            .values()
            .filter(|t| {
                if !t.empty_body || t.sheet_id() != sheet_id {
                    return false;
                }
                let body_r0 = t.range.start.coord.row() + u32::from(t.header_row);
                let body_r1 = t
                    .range
                    .end
                    .coord
                    .row()
                    .saturating_sub(u32::from(t.totals_row));
                let body_c0 = t.range.start.coord.col();
                let body_c1 = t.range.end.coord.col();
                body_r0 <= body_r1 && has_non_empty_in_body(body_r0, body_r1, body_c0, body_c1)
            })
            .cloned()
            .collect()
    }

    pub fn delete_table(&mut self, name: &str) -> Result<(), ExcelError> {
        let Some(canon) = self.canonical_table_name(name) else {
            return Err(ExcelError::new(ExcelErrorKind::Name)
                .with_message(format!("Unknown table: {name}")));
        };

        let Some(vertex) = self.tables.get(&canon).map(|entry| entry.vertex) else {
            return Err(ExcelError::new(ExcelErrorKind::Name)
                .with_message(format!("Unknown table: {name}")));
        };

        let readers = self.authority_symbol_readers(vertex);
        self.tables.remove(&canon);
        self.tables_lookup.remove(&self.table_lookup_key(&canon));
        self.table_vertex_lookup.remove(&vertex);

        // Clean range deps / stripes.
        self.remove_dependent_edges(vertex);

        // Mark deleted for debuggability; edges already removed.
        self.store.mark_deleted(vertex, true);
        self.vertex_values.remove(&vertex);
        self.vertex_formulas.remove(&vertex);
        self.clear_formula_vertex_dirty(vertex);
        self.volatile_vertices.remove(&vertex);
        self.authority_note_symbol(Some(vertex));
        self.bump_symbol_revision();

        // Re-extract grid readers after removal so they register a pending
        // binding for the name (or bind an available source table). A later
        // definition can then restore their projections and invalidate them.
        // Names are re-extracted by the authority when it retires this slot.
        self.begin_deferred_dirty();
        for &v in &readers {
            if let Some(ast) = self.get_formula(v) {
                self.rebuild_formula_dependencies(v, &ast);
            }
        }
        self.mark_dirty_many(&readers);
        self.end_deferred_dirty();

        Ok(())
    }

    fn register_table_range_deps(&mut self, table_vertex: VertexId, range: &RangeRef) {
        use crate::reference::SharedRangeRef;
        use crate::reference::SharedSheetLocator;
        use formualizer_common::AxisBound;

        // Reuse the same range-deps machinery as formulas/names.
        let sheet_loc = SharedSheetLocator::Id(range.start.sheet_id);
        let sr = AxisBound::new(range.start.coord.row(), range.start.coord.row_abs());
        let sc = AxisBound::new(range.start.coord.col(), range.start.coord.col_abs());
        let er = AxisBound::new(range.end.coord.row(), range.end.coord.row_abs());
        let ec = AxisBound::new(range.end.coord.col(), range.end.coord.col_abs());

        if let Ok(r) = SharedRangeRef::from_parts(sheet_loc, Some(sr), Some(sc), Some(er), Some(ec))
        {
            self.add_range_dependent_edges(table_vertex, &[r.into_owned()], range.start.sheet_id);
        }
    }
}
