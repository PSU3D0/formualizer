use crate::load_limits::{enforce_sheet_load_limits, use_sparse_initial_ingest};
use crate::traits::{
    AccessGranularity, AdapterLoadStats, BackendCaps, CellData, NamedRange, NamedRangeScope,
    SheetData, SpreadsheetReader, SpreadsheetWriter,
};
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue, RangeAddress};
use formualizer_eval::engine::{FormulaIngestBatch, FormulaIngestRecord};
use formualizer_eval::instant::FzInstant as Instant;
use formualizer_parse::parser::ReferenceType;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::{Cursor, Read, Seek};
use std::path::Path;
use umya_spreadsheet::{
    CellRawValue, CellValue,
    structs::{DefinedName as UmyaDefinedName, Worksheet},
};

use crate::traits::{DefinedName as WorkbookDefinedName, DefinedNameDefinition, DefinedNameScope};

type FormulaBatch = FormulaIngestBatch;

pub use super::formula_cache::{FormulaCacheUpdate, FormulaCacheUpdateRef};

// Only API-shape differences live in the version wrappers. Ingestion, cache
// publication, names, tables, limits and writer algorithms remain shared here.
trait WorkbookCompat {
    fn lookup_sheet_index(&self, index: usize) -> Option<&Worksheet>;
    fn lookup_sheet(&self, name: &str) -> Option<&Worksheet>;
    fn lookup_sheet_mut(&mut self, name: &str) -> Option<&mut Worksheet>;
}
trait WorksheetCompat {
    fn adapter_cells(&self) -> Vec<&umya_spreadsheet::Cell>;
}

pub struct UmyaAdapter {
    workbook: RwLock<Spreadsheet>,
    date_system: formualizer_eval::engine::DateSystem,
    lazy: bool,
    original_path: Option<std::path::PathBuf>,
    load_stats: AdapterLoadStats,
    imported_xlsx: bool,

    // Best-effort: parse `headerRowCount` from xl/tables/*.xml.
    // Key: table name (as stored in XLSX); Value: header_row bool.
    table_header_rows: HashMap<String, bool>,
    table_header_rows_available: bool,

    // Workbook `<calcPr>` settings (spec §9). umya neither reads nor exposes
    // these, so we parse `xl/workbook.xml` straight from the zip.
    calc_settings: Option<crate::traits::CalcSettings>,
}

impl UmyaAdapter {
    const EXCEL_MAX_ROWS: u32 = 1_048_576;
    const EXCEL_MAX_COLS: u32 = 16_384;

    pub fn new_empty() -> Self {
        Self {
            workbook: RwLock::new(umya_spreadsheet::new_file()),
            date_system: formualizer_eval::engine::DateSystem::Excel1900,
            lazy: false,
            original_path: None,
            load_stats: AdapterLoadStats::default(),
            imported_xlsx: false,
            table_header_rows: HashMap::new(),
            table_header_rows_available: false,
            calc_settings: None,
        }
    }

    /// Consume the adapter and return its document without cloning or serializing it.
    ///
    /// This lets a caller ingest an evaluator and then retain the same document
    /// for rich edits. The document keeps its current lazy/deserialized state;
    /// `EngineLoadStream::stream_into_engine` materializes the
    /// sheets it ingests before this handoff.
    pub fn into_document(self) -> Spreadsheet {
        self.workbook.into_inner()
    }

    /// Parse `<calcPr>` settings from the `.xlsx` zip (spec §9). Returns `None`
    /// when `xl/workbook.xml` is missing or has no `<calcPr>` element.
    fn read_calc_settings_from_reader<R: Read + Seek>(
        reader: R,
    ) -> Option<crate::traits::CalcSettings> {
        let mut archive = zip::ZipArchive::new(reader).ok()?;
        let mut entry = archive.by_name("xl/workbook.xml").ok()?;
        let mut xml = Vec::new();
        entry.read_to_end(&mut xml).ok()?;
        crate::calc_pr::parse_calc_pr(&xml)
    }

    fn extract_attr(tag: &str, key: &str) -> Option<String> {
        let needle_dq = format!("{key}=\"");
        if let Some(pos) = tag.find(&needle_dq) {
            let start = pos + needle_dq.len();
            let rest = &tag[start..];
            if let Some(end) = rest.find('"') {
                return Some(rest[..end].to_string());
            }
        }
        let needle_sq = format!("{key}='");
        if let Some(pos) = tag.find(&needle_sq) {
            let start = pos + needle_sq.len();
            let rest = &tag[start..];
            if let Some(end) = rest.find('\'') {
                return Some(rest[..end].to_string());
            }
        }
        None
    }

    fn parse_table_tag(xml: &str) -> Option<(String, bool)> {
        let start = xml.find("<table")?;
        let after = &xml[start..];
        let end = after.find('>')?;
        let tag = &after[..end];

        let name =
            Self::extract_attr(tag, "name").or_else(|| Self::extract_attr(tag, "displayName"))?;

        let header_row = match Self::extract_attr(tag, "headerRowCount") {
            None => true,
            Some(v) => v.parse::<u32>().ok().map(|n| n != 0).unwrap_or(true),
        };
        Some((name, header_row))
    }

    #[inline]
    fn clamp_excel_row(row_1based: u32) -> u32 {
        row_1based.clamp(1, Self::EXCEL_MAX_ROWS)
    }

    #[inline]
    fn clamp_excel_col(col_1based: u32) -> u32 {
        col_1based.clamp(1, Self::EXCEL_MAX_COLS)
    }

    #[inline]
    fn clamp_excel_cell(row_1based: u32, col_1based: u32) -> (u32, u32) {
        (
            Self::clamp_excel_row(row_1based),
            Self::clamp_excel_col(col_1based),
        )
    }

    fn normalize_open_ended_bounds(
        start_row: Option<u32>,
        start_col: Option<u32>,
        end_row: Option<u32>,
        end_col: Option<u32>,
    ) -> Option<(u32, u32, u32, u32)> {
        let mut sr = start_row;
        let mut sc = start_col;
        let mut er = end_row;
        let mut ec = end_col;

        if sr.is_none() && er.is_none() {
            sr = Some(1);
            er = Some(Self::EXCEL_MAX_ROWS);
        }
        if sc.is_none() && ec.is_none() {
            sc = Some(1);
            ec = Some(Self::EXCEL_MAX_COLS);
        }

        if sr.is_some() && er.is_none() {
            er = Some(Self::EXCEL_MAX_ROWS);
        }
        if er.is_some() && sr.is_none() {
            sr = Some(1);
        }

        if sc.is_some() && ec.is_none() {
            ec = Some(Self::EXCEL_MAX_COLS);
        }
        if ec.is_some() && sc.is_none() {
            sc = Some(1);
        }

        let mut sr = sr?;
        let mut sc = sc?;
        let mut er = er?;
        let mut ec = ec?;

        sr = Self::clamp_excel_row(sr);
        sc = Self::clamp_excel_col(sc);
        er = Self::clamp_excel_row(er);
        ec = Self::clamp_excel_col(ec);

        if er < sr || ec < sc {
            return None;
        }

        Some((sr, sc, er, ec))
    }

    fn read_table_header_rows_from_reader<R: Read + Seek>(
        reader: R,
    ) -> Result<HashMap<String, bool>, std::io::Error> {
        let mut archive = zip::ZipArchive::new(reader)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let mut out: HashMap<String, bool> = HashMap::new();
        for i in 0..archive.len() {
            let mut entry = archive
                .by_index(i)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            let name = entry.name().map_err(std::io::Error::other)?.into_owned();
            if !name.starts_with("xl/tables/") || !name.ends_with(".xml") {
                continue;
            }

            let mut xml = String::new();
            entry.read_to_string(&mut xml)?;
            if let Some((tname, header_row)) = Self::parse_table_tag(&xml) {
                out.insert(tname, header_row);
            }
        }

        Ok(out)
    }

    fn convert_cell_value(cv: &CellValue) -> Option<LiteralValue> {
        // Value portion
        let raw = cv.get_raw_value();
        // Skip empty
        if raw.is_empty() {
            return None;
        }
        // Errors
        if raw.is_error() {
            // Map string representation -> error kind
            let txt = cv.get_value();
            let kind = match txt.as_ref() {
                "#DIV/0!" => ExcelErrorKind::Div,
                "#N/A" => ExcelErrorKind::Na,
                "#NAME?" => ExcelErrorKind::Name,
                "#NULL!" => ExcelErrorKind::Null,
                "#NUM!" => ExcelErrorKind::Num,
                "#REF!" => ExcelErrorKind::Ref,
                "#VALUE!" => ExcelErrorKind::Value,
                _ => ExcelErrorKind::Value,
            };
            return Some(LiteralValue::Error(ExcelError::new(kind)));
        }
        match raw {
            // A non-finite number (`<v>NaN</v>`) is #NUM!, as in the other
            // loaders.
            CellRawValue::Numeric(n) => Some(LiteralValue::Number(*n).finite_or_num_error()),
            CellRawValue::Bool(b) => Some(LiteralValue::Boolean(*b)),
            CellRawValue::String(s) => Some(LiteralValue::Text(s.to_string())),
            CellRawValue::RichText(rt) => Some(LiteralValue::Text(rt.get_text().to_string())),
            CellRawValue::Lazy(s) => {
                // attempt parse
                let txt = s.as_ref();
                if let Ok(n) = txt.parse::<f64>() {
                    Some(LiteralValue::Number(n).finite_or_num_error())
                } else if txt.eq_ignore_ascii_case("TRUE") {
                    Some(LiteralValue::Boolean(true))
                } else if txt.eq_ignore_ascii_case("FALSE") {
                    Some(LiteralValue::Boolean(false))
                } else {
                    Some(LiteralValue::Text(txt.to_string()))
                }
            }
            CellRawValue::Error(_) => unreachable!(),
            CellRawValue::Empty => None,
        }
    }

    fn debug_load_enabled() -> bool {
        std::env::var("FZ_DEBUG_LOAD")
            .ok()
            .is_some_and(|v| v != "0")
    }

    fn table_header_row_for(&self, table_name: &str) -> bool {
        if let Some(v) = self.table_header_rows.get(table_name) {
            return *v;
        }

        // Keep the availability flag live even when `tracing` is disabled.
        let available = self.table_header_rows_available;
        if !available {
            // no-op
        }

        #[cfg(feature = "tracing")]
        {
            if available {
                tracing::warn!(
                    table = table_name,
                    "umya: table headerRowCount not found; assuming header_row=true"
                );
            } else {
                tracing::warn!(
                    table = table_name,
                    "umya: table headerRowCount unavailable; assuming header_row=true"
                );
            }
        }

        true
    }

    /// Enumerate all formula cells currently present in the workbook DOM.
    pub fn formula_cells(&self) -> Vec<(String, u32, u32)> {
        let mut wb = self.workbook.write();
        let count = wb.get_sheet_count();
        let mut out: Vec<(String, u32, u32)> = Vec::new();
        for i in 0..count {
            wb.read_sheet(i);
            let Some(ws) = wb.lookup_sheet_index(i) else {
                continue;
            };
            let sheet_name = ws.get_name().to_string();
            for cell in ws.adapter_cells() {
                if !cell.is_formula() {
                    continue;
                }
                let coord = cell.get_coordinate();
                out.push((
                    sheet_name.clone(),
                    coord.get_row_num().to_owned(),
                    coord.get_col_num().to_owned(),
                ));
            }
        }
        out
    }

    fn write_formula_cache_to_sheet(
        ws: &mut Worksheet,
        row: u32,
        col: u32,
        value: &LiteralValue,
        date_system: formualizer_eval::engine::DateSystem,
    ) {
        let cell = ws.get_cell_mut((col, row));
        if !cell.is_formula() {
            return;
        }

        let formula_obj = cell.get_formula_obj().cloned();
        let mut cv = cell.get_cell_value().clone();

        match value {
            LiteralValue::Empty => {
                cv.set_blank();
            }
            LiteralValue::Int(i) => {
                cv.set_value_number(*i as f64);
            }
            LiteralValue::Number(n) => {
                cv.set_value_number(*n);
            }
            LiteralValue::Boolean(b) => {
                cv.set_value_bool(*b);
            }
            LiteralValue::Text(s) => {
                cv.set_value_string(s.clone());
            }
            LiteralValue::Error(e) => {
                cv.set_error(e.kind.to_string());
            }
            LiteralValue::Date(d) => {
                let dt = d.and_hms_opt(0, 0, 0).unwrap();
                let serial = formualizer_common::datetime_to_serial_for(date_system, &dt);
                cv.set_value_number(serial);
            }
            LiteralValue::DateTime(dt) => {
                let serial = formualizer_common::datetime_to_serial_for(date_system, dt);
                cv.set_value_number(serial);
            }
            LiteralValue::Time(t) => {
                let serial = formualizer_common::time_to_fraction(t);
                cv.set_value_number(serial);
            }
            LiteralValue::Duration(d) => {
                let serial = formualizer_common::duration_to_days_fraction(d);
                cv.set_value_number(serial);
            }
            LiteralValue::Pending | LiteralValue::Array(_) => {
                cv.set_error(ExcelErrorKind::Value.to_string());
            }
        }

        if let Some(formula) = formula_obj {
            cv.set_formula_obj(formula);
        }

        cell.set_cell_value(cv);
    }

    /// Write cached values for formula cells in a single workbook lock, amortizing
    /// sheet lookup/deserialization across updates.
    pub fn set_formula_cached_values_batch<'a, I>(
        &mut self,
        updates: I,
        date_system: formualizer_eval::engine::DateSystem,
    ) -> Result<(), umya_spreadsheet::XlsxError>
    where
        I: IntoIterator<Item = FormulaCacheUpdateRef<'a>>,
    {
        let mut grouped: BTreeMap<&str, Vec<(u32, u32, &LiteralValue)>> = BTreeMap::new();
        for update in updates {
            grouped
                .entry(update.sheet)
                .or_default()
                .push((update.row, update.col, update.value));
        }

        if grouped.is_empty() {
            return Ok(());
        }

        let mut wb = self.workbook.write();
        for (sheet, cells) in grouped {
            wb.read_sheet_by_name(sheet);
            let ws = wb
                .lookup_sheet_mut(sheet)
                .ok_or_else(|| umya_spreadsheet::XlsxError::CellError("sheet not found".into()))?;

            for (row, col, value) in cells {
                Self::write_formula_cache_to_sheet(ws, row, col, value, date_system);
            }
        }

        Ok(())
    }

    /// Owned variant of [`Self::set_formula_cached_values_batch`].
    pub fn write_formula_caches_batch(
        &mut self,
        updates: &[FormulaCacheUpdate],
        date_system: formualizer_eval::engine::DateSystem,
    ) -> Result<(), umya_spreadsheet::XlsxError> {
        self.set_formula_cached_values_batch(
            updates.iter().map(|u| FormulaCacheUpdateRef {
                sheet: &u.sheet,
                row: u.row,
                col: u.col,
                value: &u.value,
            }),
            date_system,
        )
    }

    /// Backward-compatible single-cell cache write API.
    pub fn set_formula_cached_value(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        value: &LiteralValue,
        date_system: formualizer_eval::engine::DateSystem,
    ) -> Result<(), umya_spreadsheet::XlsxError> {
        self.set_formula_cached_values_batch(
            std::iter::once(FormulaCacheUpdateRef {
                sheet,
                row,
                col,
                value,
            }),
            date_system,
        )
    }
}

impl SpreadsheetReader for UmyaAdapter {
    type Error = umya_spreadsheet::XlsxError;

    fn access_granularity(&self) -> AccessGranularity {
        AccessGranularity::Sheet
    }

    fn capabilities(&self) -> BackendCaps {
        BackendCaps {
            read: true,
            write: true,
            formulas: true,
            lazy_loading: self.lazy,
            random_access: false,
            styles: true,
            bytes_input: true,
            ..Default::default()
        }
    }

    fn sheet_names(&self) -> Result<Vec<String>, Self::Error> {
        // Need write lock to deserialize sheets lazily
        let mut wb = self.workbook.write();
        let count = wb.get_sheet_count();
        let mut names = Vec::with_capacity(count);
        for i in 0..count {
            wb.read_sheet(i); // ensure sheet deserialized
            if let Some(s) = wb.lookup_sheet_index(i) {
                names.push(s.get_name().to_string());
            }
        }
        Ok(names)
    }

    fn load_stats(&self) -> Option<AdapterLoadStats> {
        Some(self.load_stats.clone())
    }

    fn calc_settings(&self) -> Option<crate::traits::CalcSettings> {
        self.calc_settings.clone()
    }

    fn defined_names(&mut self) -> Result<Vec<WorkbookDefinedName>, Self::Error> {
        let mut wb = self.workbook.write();
        let count = wb.get_sheet_count();
        for i in 0..count {
            wb.read_sheet(i);
        }

        let mut sheet_names: Vec<String> = Vec::with_capacity(count);
        for i in 0..count {
            if let Some(s) = wb.lookup_sheet_index(i) {
                sheet_names.push(s.get_name().to_string());
            }
        }

        let mut out: Vec<WorkbookDefinedName> = Vec::new();
        let mut seen: HashSet<(DefinedNameScope, Option<String>, String)> = HashSet::new();

        // Sheet-level names (if present)
        for i in 0..count {
            let Some(ws) = wb.lookup_sheet_index(i) else {
                continue;
            };
            let declared_on = ws.get_name();
            for dn in ws.get_defined_names() {
                if let Some(converted) =
                    Self::convert_defined_name_stable(dn, Some(declared_on), &sheet_names)
                {
                    let key = (
                        converted.scope.clone(),
                        converted.scope_sheet.clone(),
                        converted.name.clone(),
                    );
                    if seen.insert(key) {
                        out.push(converted);
                    }
                }
            }
        }

        // Workbook-level names
        for dn in wb.get_defined_names() {
            if let Some(converted) = Self::convert_defined_name_stable(dn, None, &sheet_names) {
                let key = (
                    converted.scope.clone(),
                    converted.scope_sheet.clone(),
                    converted.name.clone(),
                );
                if seen.insert(key) {
                    out.push(converted);
                }
            }
        }

        Ok(out)
    }

    fn open_path<P: AsRef<Path>>(path: P) -> Result<Self, Self::Error>
    where
        Self: Sized,
    {
        let path = path.as_ref();
        let mut adapter = Self::open_bytes(read_input(std::fs::File::open(path)?)?)?;
        adapter.original_path = Some(path.to_path_buf());
        Ok(adapter)
    }

    fn open_reader(reader: Box<dyn Read + Send + Sync>) -> Result<Self, Self::Error>
    where
        Self: Sized,
    {
        Self::open_bytes(read_input(reader)?)
    }

    fn open_bytes(data: Vec<u8>) -> Result<Self, Self::Error>
    where
        Self: Sized,
    {
        let debug = Self::debug_load_enabled();
        // Validate/import first so auxiliary metadata scans cannot bypass the
        // Umya 3 archive bounds, and all scans see the same input snapshot.
        let t_read = Instant::now();
        let sheet = read_document(&data)?;
        let read_ms = t_read.elapsed().as_secs_f64() * 1000.0;

        let t_tables = Instant::now();
        let (table_header_rows, table_header_rows_available) =
            match Self::read_table_header_rows_from_reader(Cursor::new(data.as_slice())) {
                Ok(m) => (m, true),
                Err(_) => (HashMap::new(), false),
            };
        let calc_settings = Self::read_calc_settings_from_reader(Cursor::new(data.as_slice()));
        let table_ms = t_tables.elapsed().as_secs_f64() * 1000.0;

        if debug {
            eprintln!(
                "[fz][load] umya: open_bytes sheets={} eager_read_ms={:.1} table_header_scan_ms={:.1} table_headers={} available={}",
                sheet.get_sheet_count(),
                read_ms,
                table_ms,
                table_header_rows.len(),
                table_header_rows_available,
            );
        }

        Ok(Self {
            workbook: RwLock::new(sheet),
            date_system: formualizer_eval::engine::DateSystem::Excel1900,
            lazy: false,
            original_path: None,
            load_stats: AdapterLoadStats::default(),
            imported_xlsx: true,
            table_header_rows,
            table_header_rows_available,
            calc_settings,
        })
    }

    fn read_range(
        &mut self,
        sheet: &str,
        start: (u32, u32),
        end: (u32, u32),
    ) -> Result<BTreeMap<(u32, u32), CellData>, Self::Error> {
        // Fallback: read whole sheet then filter
        let data = self.read_sheet(sheet)?;
        Ok(data
            .cells
            .into_iter()
            .filter(|((r, c), _)| *r >= start.0 && *r <= end.0 && *c >= start.1 && *c <= end.1)
            .collect())
    }

    fn read_sheet(&mut self, sheet: &str) -> Result<SheetData, Self::Error> {
        let mut wb = self.workbook.write();
        // Ensure sheet deserialized
        wb.read_sheet_by_name(sheet);
        let ws = wb
            .lookup_sheet(sheet)
            .ok_or_else(|| umya_spreadsheet::XlsxError::CellError("sheet not found".into()))?;
        let mut cells_map: BTreeMap<(u32, u32), CellData> = BTreeMap::new();
        for cell in ws.adapter_cells() {
            // returns Vec<&Cell>
            let coord = cell.get_coordinate();
            let col = coord.get_col_num().to_owned();
            let row = coord.get_row_num().to_owned();
            let cv = cell.get_cell_value();
            let formula = if cv.is_formula() {
                let f = cv.get_formula();
                if f.is_empty() {
                    None
                } else {
                    Some(if f.starts_with('=') {
                        f.to_string()
                    } else {
                        format!("={}", f)
                    })
                }
            } else {
                None
            };
            let value = Self::convert_cell_value(cv);
            if value.is_none() && formula.is_none() {
                continue;
            }
            cells_map.insert(
                (row, col),
                CellData {
                    value,
                    formula,
                    style: None,
                },
            );
        }
        let mut row_hidden_manual: Vec<u32> = ws
            .get_row_dimensions_to_hashmap()
            .iter()
            .filter_map(|(row, row_dim)| {
                if row_dim.get_hidden().to_owned() {
                    Some(*row)
                } else {
                    None
                }
            })
            .collect();
        row_hidden_manual.sort_unstable();

        let dims = cells_map.keys().fold((0u32, 0u32), |mut acc, (r, c)| {
            if *r > acc.0 {
                acc.0 = *r;
            }
            if *c > acc.1 {
                acc.1 = *c;
            }
            acc
        });
        Ok(SheetData {
            cells: cells_map,
            dimensions: Some(dims),
            tables: self.collect_tables(ws),
            named_ranges: Self::collect_named_ranges(sheet, &wb, ws),
            date_system_1904: false,
            merged_cells: vec![],
            hidden: false,
            row_hidden_manual,
            row_hidden_filter: vec![],
        })
    }

    fn sheet_bounds(&self, sheet: &str) -> Option<(u32, u32)> {
        let wb = self.workbook.read();
        let ws = wb.lookup_sheet(sheet)?;
        let mut max_r = 0;
        let mut max_c = 0;
        for cell in ws.adapter_cells() {
            let coord = cell.get_coordinate();
            let r = coord.get_row_num().to_owned();
            let c = coord.get_col_num().to_owned();
            if r > max_r {
                max_r = r;
            }
            if c > max_c {
                max_c = c;
            }
        }
        Some((max_r, max_c))
    }

    fn is_loaded(&self, sheet: &str, _row: Option<u32>, _col: Option<u32>) -> bool {
        // In lazy mode, after first read_sheet call it's loaded; simplistic: if deserialized
        let wb = self.workbook.read();
        wb.lookup_sheet(sheet).is_some()
    }
}

impl SpreadsheetWriter for UmyaAdapter {
    type Error = umya_spreadsheet::XlsxError;

    fn write_cell(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        data: CellData,
    ) -> Result<(), Self::Error> {
        let date_system = self.date_system;
        let mut wb = self.workbook.write();
        // If sheet missing create before any deserialize attempts
        if wb.lookup_sheet(sheet).is_none() {
            let _ = wb.new_sheet(sheet);
            // Ensure it's marked deserialized for writer
            wb.read_sheet_collection();
        }
        // Now safely attempt to access mut sheet
        let ws = wb.lookup_sheet_mut(sheet).ok_or_else(|| {
            umya_spreadsheet::XlsxError::CellError("sheet create/load failure".into())
        })?;
        // umya uses (col,row)
        let cell = ws.get_cell_mut((col, row));
        if let Some(v) = data.value {
            match v {
                LiteralValue::Number(n) => {
                    cell.set_value_number(n);
                }
                LiteralValue::Int(i) => {
                    cell.set_value_number(i as f64);
                }
                LiteralValue::Boolean(b) => {
                    cell.set_value_bool(b);
                }
                LiteralValue::Text(s) => {
                    cell.set_value(s);
                }
                LiteralValue::Error(e) => {
                    cell.set_value(e.kind.to_string());
                }
                LiteralValue::Empty => {
                    cell.set_blank();
                }
                LiteralValue::Array(_arr) => {
                    // Flatten first element as placeholder (TODO: proper array spill to grid)
                    cell.set_value("#ARRAY");
                }
                LiteralValue::Date(d) => {
                    let dt = d.and_hms_opt(0, 0, 0).unwrap();
                    let serial = formualizer_common::datetime_to_serial_for(date_system, &dt);
                    cell.set_value_number(serial);
                }
                LiteralValue::DateTime(dt) => {
                    let serial = formualizer_common::datetime_to_serial_for(date_system, &dt);
                    cell.set_value_number(serial);
                }
                LiteralValue::Time(t) => {
                    let serial = formualizer_common::time_to_fraction(&t);
                    cell.set_value_number(serial);
                }
                LiteralValue::Duration(dur) => {
                    let serial = formualizer_common::duration_to_days_fraction(&dur);
                    cell.set_value_number(serial);
                }
                LiteralValue::Pending => {
                    cell.set_value("#PENDING");
                }
            }
        } else {
            // Clear value if none provided
            cell.set_blank();
        }
        if let Some(f) = data.formula {
            if let Some(stripped) = f.strip_prefix('=') {
                cell.set_formula(stripped); // umya stores formula without leading '='
            } else {
                cell.set_formula(f);
            }
        }
        Ok(())
    }

    fn write_range(
        &mut self,
        sheet: &str,
        cells: BTreeMap<(u32, u32), CellData>,
    ) -> Result<(), Self::Error> {
        for ((r, c), cd) in cells.into_iter() {
            self.write_cell(sheet, r, c, cd)?;
        }
        Ok(())
    }

    fn clear_range(
        &mut self,
        sheet: &str,
        start: (u32, u32),
        end: (u32, u32),
    ) -> Result<(), Self::Error> {
        let mut wb = self.workbook.write();
        wb.read_sheet_by_name(sheet);
        let ws = match wb.lookup_sheet_mut(sheet) {
            Some(s) => s,
            None => return Ok(()), // nothing to clear
        };
        for r in start.0..=end.0 {
            for c in start.1..=end.1 {
                ws.get_cell_mut((c, r)).set_blank();
            }
        }
        Ok(())
    }

    fn create_sheet(&mut self, name: &str) -> Result<(), Self::Error> {
        let mut wb = self.workbook.write();
        if wb.lookup_sheet(name).is_none() {
            let _ = wb.new_sheet(name);
        }
        Ok(())
    }

    fn delete_sheet(&mut self, name: &str) -> Result<(), Self::Error> {
        let mut wb = self.workbook.write();
        let _ = wb.remove_sheet_by_name(name); // ignore error if sheet not present
        Ok(())
    }

    fn rename_sheet(&mut self, old: &str, new: &str) -> Result<(), Self::Error> {
        let mut wb = self.workbook.write();
        if let Some(s) = wb.lookup_sheet_mut(old) {
            s.set_name(new);
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Self::Error> {
        // No-op: writes are already in-memory. Keep for interface parity.
        Ok(())
    }

    fn save_to<'a>(
        &mut self,
        dest: crate::traits::SaveDestination<'a>,
    ) -> Result<Option<Vec<u8>>, Self::Error> {
        use crate::traits::SaveDestination;
        match dest {
            SaveDestination::InPlace => {
                let path = self.original_path.as_ref().ok_or_else(|| {
                    umya_spreadsheet::XlsxError::Io(std::io::Error::new(
                        std::io::ErrorKind::Unsupported,
                        "InPlace save unavailable: no original path",
                    ))
                })?;
                let mut wb = self.workbook.write();
                // Force deserialize each sheet explicitly (more robust than collection helper alone)
                let count = wb.get_sheet_count();
                for i in 0..count {
                    wb.read_sheet(i);
                }
                write_document_path(&wb, path)?;
                Ok(None)
            }
            SaveDestination::Path(p) => {
                let mut wb = self.workbook.write();
                let count = wb.get_sheet_count();
                for i in 0..count {
                    wb.read_sheet(i);
                }
                write_document_path(&wb, p)?;
                Ok(None)
            }
            SaveDestination::Writer(w) => {
                let mut wb = self.workbook.write();
                let count = wb.get_sheet_count();
                for i in 0..count {
                    wb.read_sheet(i);
                }
                write_document_writer(&wb, w)?;
                Ok(None)
            }
            SaveDestination::Bytes => {
                let mut wb = self.workbook.write();
                let count = wb.get_sheet_count();
                for i in 0..count {
                    wb.read_sheet(i);
                }
                let mut buf: Vec<u8> = Vec::new();
                write_document_writer(&wb, &mut buf)?;
                Ok(Some(buf))
            }
        }
    }
}

impl UmyaAdapter {
    fn convert_defined_name_stable(
        defined: &UmyaDefinedName,
        declared_on_sheet: Option<&str>,
        sheet_names: &[String],
    ) -> Option<WorkbookDefinedName> {
        let raw = defined.get_address();
        let mut trimmed = raw.trim();
        if let Some(rest) = trimmed.strip_prefix('=') {
            trimmed = rest.trim();
        }
        if trimmed.is_empty() || super::has_union_comma(trimmed) {
            return None;
        }

        // Only support cell/range references for Stage 1.
        let reference = ReferenceType::from_string(trimmed).ok()?;

        // Scope is determined solely by the presence of local_sheet_id in the OOXML.
        // declared_on_sheet is only used as a fallback for resolving an address that
        // omits its sheet prefix — it must not influence the scope classification.
        let scope_sheet = if defined.has_local_sheet_id() {
            let idx = defined.get_local_sheet_id().to_owned() as usize;
            sheet_names.get(idx).cloned()
        } else {
            None
        };

        let scope = if scope_sheet.is_some() {
            DefinedNameScope::Sheet
        } else {
            DefinedNameScope::Workbook
        };

        let base_sheet = scope_sheet.as_deref().or(declared_on_sheet);
        let (sheet_name, start_row, start_col, end_row, end_col) = match reference {
            ReferenceType::Cell {
                sheet, row, col, ..
            } => {
                let sheet = sheet.or_else(|| base_sheet.map(|s| s.to_string()))?;
                let (row, col) = Self::clamp_excel_cell(row, col);
                (sheet, row, col, row, col)
            }
            ReferenceType::Range {
                sheet,
                start_row,
                start_col,
                end_row,
                end_col,
                ..
            } => {
                let (sr, sc, er, ec) =
                    Self::normalize_open_ended_bounds(start_row, start_col, end_row, end_col)?;
                let sheet = sheet.or_else(|| base_sheet.map(|s| s.to_string()))?;
                (sheet, sr, sc, er, ec)
            }
            _ => return None,
        };

        let address = RangeAddress::new(sheet_name, start_row, start_col, end_row, end_col).ok()?;

        Some(WorkbookDefinedName {
            name: defined.get_name().to_string(),
            scope,
            scope_sheet,
            definition: DefinedNameDefinition::Range { address },
        })
    }

    fn collect_named_ranges(
        sheet_name: &str,
        workbook: &Spreadsheet,
        worksheet: &Worksheet,
    ) -> Vec<NamedRange> {
        let mut ranges = Vec::new();
        let mut seen: HashSet<(NamedRangeScope, String)> = HashSet::new();

        for defined in worksheet.get_defined_names() {
            if let Some(named) = Self::convert_defined_name(defined, sheet_name) {
                let key = (named.scope.clone(), named.name.clone());
                if seen.insert(key) {
                    ranges.push(named);
                }
            }
        }

        for defined in workbook.get_defined_names() {
            if let Some(named) = Self::convert_defined_name(defined, sheet_name) {
                let key = (named.scope.clone(), named.name.clone());
                if seen.insert(key) {
                    ranges.push(named);
                }
            }
        }

        ranges
    }

    fn collect_tables(&self, worksheet: &Worksheet) -> Vec<crate::traits::TableDefinition> {
        worksheet
            .get_tables()
            .iter()
            .map(|t| {
                let (beg, end) = t.get_area();
                let headers = t
                    .get_columns()
                    .iter()
                    .map(|c| c.get_name().to_string())
                    .collect();

                let name = t.get_name().to_string();
                let header_row = self.table_header_row_for(&name);

                crate::traits::TableDefinition {
                    name,
                    range: (
                        beg.get_row_num().to_owned(),
                        beg.get_col_num().to_owned(),
                        end.get_row_num().to_owned(),
                        end.get_col_num().to_owned(),
                    ),
                    header_row,
                    headers,
                    totals_row: t.get_totals_row_shown().to_owned(),
                }
            })
            .collect()
    }

    fn convert_defined_name(defined: &UmyaDefinedName, current_sheet: &str) -> Option<NamedRange> {
        let raw = defined.get_address();
        let trimmed = raw.trim();
        if trimmed.is_empty() || super::has_union_comma(trimmed) {
            return None;
        }

        let reference = ReferenceType::from_string(trimmed).ok()?;

        let (sheet_name, start_row, start_col, end_row, end_col) = match reference {
            ReferenceType::Cell {
                sheet, row, col, ..
            } => {
                let sheet = sheet.unwrap_or_else(|| current_sheet.to_string());
                let (row, col) = Self::clamp_excel_cell(row, col);
                (sheet, row, col, row, col)
            }
            ReferenceType::Range {
                sheet,
                start_row,
                start_col,
                end_row,
                end_col,
                ..
            } => {
                let (sr, sc, er, ec) =
                    Self::normalize_open_ended_bounds(start_row, start_col, end_row, end_col)?;
                let sheet = sheet.unwrap_or_else(|| current_sheet.to_string());
                (sheet, sr, sc, er, ec)
            }
            _ => return None,
        };

        if sheet_name != current_sheet {
            return None;
        }

        let scope = if defined.has_local_sheet_id() {
            NamedRangeScope::Sheet
        } else {
            NamedRangeScope::Workbook
        };

        let address = RangeAddress::new(sheet_name, start_row, start_col, end_row, end_col).ok()?;

        Some(NamedRange {
            name: defined.get_name().to_string(),
            scope,
            address,
        })
    }
}

impl<R> formualizer_eval::engine::ingest::EngineLoadStream<R> for UmyaAdapter
where
    R: formualizer_eval::traits::EvaluationContext,
{
    type Error = crate::error::IoError;

    fn stream_into_engine(
        &mut self,
        engine: &mut formualizer_eval::engine::Engine<R>,
    ) -> Result<(), Self::Error> {
        use crate::error::IoError;
        use formualizer_eval::arrow_store::{ArrowSheet, IngestBuilder, OverlayValue};
        use formualizer_eval::engine::named_range::{NameScope, NamedDefinition};
        use formualizer_eval::reference::{CellRef, Coord};

        let debug = Self::debug_load_enabled();
        let t0 = Instant::now();
        let t_names = Instant::now();
        let names = self
            .sheet_names()
            .map_err(|e| IoError::from_backend("umya", e))?;
        if debug {
            eprintln!(
                "[fz][load] umya: discovered {} sheets in {:.1} ms",
                names.len(),
                t_names.elapsed().as_secs_f64() * 1000.0,
            );
        }
        // Single seam for sheet registration across every backend: folds the
        // engine's seeded default sheet into the file's first sheet on a fresh
        // engine and rejects duplicate names (#332).
        engine
            .adopt_file_sheets(names.iter().map(|n| n.as_str()))
            .map_err(IoError::Engine)?;

        let prev_index_mode = engine.config.sheet_index_mode;
        engine.set_sheet_index_mode(formualizer_eval::engine::SheetIndexMode::Lazy);
        let prev_range_limit = engine.config.range_expansion_limit;
        engine.config.range_expansion_limit = 0;

        engine.set_first_load_assume_new(true);
        engine.reset_ensure_touched();

        let chunk_rows: usize = 32 * 1024;
        let mut total_formula_cells = 0usize;
        let mut total_formula_handed_to_engine = 0usize;
        let mut total_value_cells_observed = 0usize;
        let mut total_value_slots = 0usize;
        let mut eager_formula_batches: Vec<FormulaBatch> = Vec::new();
        let mut array_declarations = Vec::new();
        let mut lowerer = crate::legacy_formula::Lowerer::default();

        for n in &names {
            let t_sheet = Instant::now();
            if debug {
                eprintln!("[fz][load] >> umya sheet '{n}'");
            }

            let t_read_sheet = Instant::now();
            let mut sheet_data = self
                .read_sheet(n)
                .map_err(|e| IoError::from_backend("umya", e))?;
            let read_sheet_ms = t_read_sheet.elapsed().as_secs_f64() * 1000.0;
            // Keep source-facing reads unchanged; only engine evaluation text
            // is lowered, and only for documents opened from XLSX.
            if self.imported_xlsx {
                let wb = self.workbook.read();
                let ws = wb.lookup_sheet(n).expect("loaded worksheet");
                let mut arrays = Vec::new();
                let mut nonlegacy_cells = HashSet::new();
                for cell in ws.adapter_cells() {
                    let coord = cell.get_coordinate();
                    let row = coord.get_row_num().to_owned();
                    let col = coord.get_col_num().to_owned();
                    // Umya 2 returns a reference; Umya 3 returns a value.
                    let metadata_index = cell.get_cell_meta_index().to_owned();
                    let has_metadata = metadata_index != 0;
                    if has_metadata {
                        nonlegacy_cells.insert((row, col));
                    }
                    if let Some(formula) = cell.get_cell_value().get_formula_obj()
                        && formula.get_formula_type() == &umya_spreadsheet::CellFormulaValues::Array
                    {
                        nonlegacy_cells.insert((row, col));
                        let reference = formula.get_reference().trim();
                        let array = if !reference.is_empty() {
                            crate::legacy_formula::arrays::ArrayFormula::from_range(
                                row,
                                col,
                                reference,
                                has_metadata,
                            )
                        } else if !has_metadata
                            && !cell.get_cell_value().get_formula().trim().is_empty()
                        {
                            Some(crate::legacy_formula::arrays::ArrayFormula::single(
                                row, col, false,
                            ))
                        } else {
                            None
                        };
                        if let Some(array) = array {
                            arrays.push(array);
                        }
                    }
                }
                for (&coord, cell) in &mut sheet_data.cells {
                    if (nonlegacy_cells.is_empty() || !nonlegacy_cells.contains(&coord))
                        && let Some(formula) = &mut cell.formula
                        && let std::borrow::Cow::Owned(rewritten) =
                            lowerer.evaluation_text(formula)
                    {
                        *formula = rewritten;
                    }
                }
                array_declarations.extend(arrays.into_iter().map(|array| (n.clone(), array)));
            }

            let dims = sheet_data.dimensions.unwrap_or_else(|| {
                sheet_data
                    .cells
                    .keys()
                    .fold((0u32, 0u32), |mut acc, (r, c)| {
                        if *r > acc.0 {
                            acc.0 = *r;
                        }
                        if *c > acc.1 {
                            acc.1 = *c;
                        }
                        acc
                    })
            });
            let rows = dims.0 as usize;
            let cols = dims.1 as usize;
            enforce_sheet_load_limits(
                "umya",
                n,
                dims.0,
                dims.1,
                sheet_data.cells.len(),
                engine.workbook_load_limits(),
            )?;
            if debug {
                eprintln!(
                    "[fz][load]    read_sheet: dims={}x{} cells={} tables={} named_ranges={} row_hidden_manual={} in {:.1} ms",
                    dims.0,
                    dims.1,
                    sheet_data.cells.len(),
                    sheet_data.tables.len(),
                    sheet_data.named_ranges.len(),
                    sheet_data.row_hidden_manual.len(),
                    read_sheet_ms,
                );
            }

            total_value_cells_observed += sheet_data
                .cells
                .values()
                .filter(|cd| cd.value.is_some())
                .count();

            let t_arrow = Instant::now();
            let sparse_initial = use_sparse_initial_ingest(
                dims.0,
                dims.1,
                sheet_data.cells.len(),
                engine.workbook_load_limits(),
            );
            let asheet = if sparse_initial {
                let mut asheet = ArrowSheet::new_sparse_with_date_system(
                    n,
                    cols,
                    rows,
                    chunk_rows,
                    engine.config.date_system,
                );
                for ((row, col), cd) in &sheet_data.cells {
                    if cd.formula.is_some()
                        && !array_declarations.iter().any(|(sheet, array)| {
                            sheet == n && array.row == *row && array.col == *col
                        })
                    {
                        continue;
                    }
                    let Some(value) = &cd.value else {
                        continue;
                    };
                    asheet.set_sparse_overlay_value(
                        row.saturating_sub(1) as usize,
                        col.saturating_sub(1) as usize,
                        OverlayValue::from_literal_value(value, engine.config.date_system),
                    );
                }
                total_value_slots += sheet_data
                    .cells
                    .values()
                    .filter(|cd| cd.value.is_some())
                    .count();
                asheet
            } else {
                let mut aib = IngestBuilder::new(n, cols, chunk_rows, engine.config.date_system);
                for r in 1..=rows {
                    let mut row_vals = vec![LiteralValue::Empty; cols];
                    for c in 1..=cols {
                        if let Some(cd) = sheet_data.cells.get(&(r as u32, c as u32))
                            && let Some(v) = &cd.value
                        {
                            row_vals[c - 1] = v.clone();
                        }
                    }
                    aib.append_row(&row_vals).map_err(IoError::Engine)?;
                }
                total_value_slots += rows.saturating_mul(cols);
                aib.finish()
            };
            let store = engine.sheet_store_mut();
            if let Some(pos) = store.sheets.iter().position(|s| s.name.as_ref() == n) {
                store.sheets[pos] = asheet;
            } else {
                store.sheets.push(asheet);
            }
            let arrow_ms = t_arrow.elapsed().as_secs_f64() * 1000.0;
            if debug {
                eprintln!(
                    "[fz][load]    arrow: rows={} cols={} sparse_initial={} value_slots={} in {:.1} ms",
                    rows,
                    cols,
                    sparse_initial,
                    if sparse_initial {
                        sheet_data.cells.len()
                    } else {
                        rows.saturating_mul(cols)
                    },
                    arrow_ms,
                );
            }

            let t_tables = Instant::now();
            if let Some(sheet_id) = engine.sheet_id(n) {
                for table in &sheet_data.tables {
                    let (sr, sc, er, ec) = table.range;
                    let sr0 = sr.saturating_sub(1);
                    let sc0 = sc.saturating_sub(1);
                    let er0 = er.saturating_sub(1);
                    let ec0 = ec.saturating_sub(1);
                    let start_ref = CellRef::new(sheet_id, Coord::new(sr0, sc0, true, true));
                    let end_ref = CellRef::new(sheet_id, Coord::new(er0, ec0, true, true));
                    let range_ref = formualizer_eval::reference::RangeRef::new(start_ref, end_ref);
                    engine.define_table(
                        &table.name,
                        range_ref,
                        table.header_row,
                        table.headers.clone(),
                        table.totals_row,
                    )?;
                }
            }
            let table_ms = t_tables.elapsed().as_secs_f64() * 1000.0;
            if debug {
                eprintln!(
                    "[fz][load]    tables: {} in {:.1} ms",
                    sheet_data.tables.len(),
                    table_ms,
                );
            }

            let t_formulas = Instant::now();
            let mut formula_cells = 0usize;
            let mut formula_handed_to_engine = 0usize;
            if engine.config.defer_graph_building {
                for ((row, col), cd) in &sheet_data.cells {
                    if let Some(f) = &cd.formula {
                        if f.is_empty() {
                            continue;
                        }
                        engine.stage_formula_text(n, *row, *col, f.clone());
                        formula_cells += 1;
                        formula_handed_to_engine += 1;
                    }
                }
            } else {
                let mut formulas: Vec<FormulaIngestRecord> = Vec::new();
                let mut staging = super::formula_grouping::GroupedFormulaStaging::new();
                for ((row, col), cd) in &sheet_data.cells {
                    if let Some(f) = &cd.formula {
                        if f.is_empty() {
                            continue;
                        }
                        if let Some(record) = staging
                            .stage(engine, n, *row, *col, f)
                            .map_err(IoError::Engine)?
                        {
                            formulas.push(record);
                        }
                        formula_cells += 1;
                    }
                }
                staging.finish(engine);
                formula_handed_to_engine += formulas.len();
                if !formulas.is_empty() {
                    eager_formula_batches.push(FormulaIngestBatch::new(n.clone(), formulas));
                }
            }
            let formula_ms = t_formulas.elapsed().as_secs_f64() * 1000.0;
            total_formula_cells += formula_cells;
            total_formula_handed_to_engine += formula_handed_to_engine;
            if debug {
                eprintln!(
                    "[fz][load]    formulas: {} in {:.1} ms",
                    formula_cells, formula_ms,
                );
            }

            let t_visibility = Instant::now();
            for row in &sheet_data.row_hidden_manual {
                engine
                    .set_row_hidden(
                        n,
                        *row,
                        true,
                        formualizer_eval::engine::RowVisibilitySource::Manual,
                    )
                    .map_err(|e| IoError::from_backend("umya", e))?;
            }
            for row in &sheet_data.row_hidden_filter {
                engine
                    .set_row_hidden(
                        n,
                        *row,
                        true,
                        formualizer_eval::engine::RowVisibilitySource::Filter,
                    )
                    .map_err(|e| IoError::from_backend("umya", e))?;
            }
            let visibility_ms = t_visibility.elapsed().as_secs_f64() * 1000.0;
            if debug {
                eprintln!(
                    "[fz][load]    row_visibility: manual={} filter={} in {:.1} ms",
                    sheet_data.row_hidden_manual.len(),
                    sheet_data.row_hidden_filter.len(),
                    visibility_ms,
                );
                eprintln!(
                    "[fz][load] << umya sheet '{}' total {:.1} ms",
                    n,
                    t_sheet.elapsed().as_secs_f64() * 1000.0,
                );
            }
        }

        let t_defined = Instant::now();
        {
            use rustc_hash::FxHashSet;

            let defined = self
                .defined_names()
                .map_err(|e| IoError::from_backend("umya", e))?;
            let mut seen: FxHashSet<(DefinedNameScope, Option<String>, String)> =
                FxHashSet::default();

            for dn in defined {
                let key = (dn.scope.clone(), dn.scope_sheet.clone(), dn.name.clone());
                if !seen.insert(key) {
                    continue;
                }

                let scope = match dn.scope {
                    DefinedNameScope::Workbook => NameScope::Workbook,
                    DefinedNameScope::Sheet => {
                        let sheet_name =
                            dn.scope_sheet.as_deref().ok_or_else(|| IoError::Backend {
                                backend: "umya".to_string(),
                                message: format!(
                                    "sheet-scoped defined name `{}` missing scope_sheet",
                                    dn.name
                                ),
                            })?;
                        let sid = engine
                            .sheet_id(sheet_name)
                            .ok_or_else(|| IoError::Backend {
                                backend: "umya".to_string(),
                                message: format!("scope sheet not found: {sheet_name}"),
                            })?;
                        NameScope::Sheet(sid)
                    }
                };

                let definition = match dn.definition {
                    DefinedNameDefinition::Range { address } => {
                        let sheet_id = engine
                            .sheet_id(&address.sheet)
                            .or_else(|| engine.add_sheet(&address.sheet).ok())
                            .ok_or_else(|| IoError::Backend {
                                backend: "umya".to_string(),
                                message: format!("sheet not found: {}", address.sheet),
                            })?;

                        let sr0 = address.start_row.saturating_sub(1);
                        let sc0 = address.start_col.saturating_sub(1);
                        let er0 = address.end_row.saturating_sub(1);
                        let ec0 = address.end_col.saturating_sub(1);
                        let start_ref = CellRef::new(sheet_id, Coord::new(sr0, sc0, true, true));
                        if sr0 == er0 && sc0 == ec0 {
                            NamedDefinition::Cell(start_ref)
                        } else {
                            let end_ref = CellRef::new(sheet_id, Coord::new(er0, ec0, true, true));
                            let range_ref =
                                formualizer_eval::reference::RangeRef::new(start_ref, end_ref);
                            NamedDefinition::Range(range_ref)
                        }
                    }
                    DefinedNameDefinition::Literal { value } => NamedDefinition::Literal(value),
                };

                engine.define_name(&dn.name, definition, scope)?;
            }
        }
        if debug {
            eprintln!(
                "[fz][load] umya: defined names registered in {:.1} ms",
                t_defined.elapsed().as_secs_f64() * 1000.0,
            );
        }

        // Defined names are registered BEFORE the eager formula ingest so
        // ingest-time name resolution (legacy resolved-name dep plans and
        // FormulaPlane named read projections) sees the loaded registry.
        if !engine.config.defer_graph_building && !eager_formula_batches.is_empty() {
            let t_bulk = Instant::now();
            engine
                .ingest_formula_batches(eager_formula_batches)
                .map_err(IoError::Engine)?;
            if debug {
                eprintln!(
                    "[fz][load] umya: bulk formula ingest finished in {:.1} ms",
                    t_bulk.elapsed().as_secs_f64() * 1000.0,
                );
            }
        }

        if !array_declarations.is_empty() {
            engine.set_first_load_assume_new(false);
            if array_declarations.iter().any(|(_, array)| !array.dynamic) {
                engine.config.family_execution = false;
            }
            if engine.has_staged_formulas() {
                engine.build_graph_all().map_err(IoError::Engine)?;
            }
            engine
                .with_declaration_window(|engine| {
                    for (sheet, array) in array_declarations {
                        array.declare(engine, &sheet)?;
                    }
                    Ok(())
                })
                .map_err(IoError::Engine)?;
        }

        let t_finalize = Instant::now();
        for n in &names {
            engine.finalize_sheet_index(n);
        }
        if debug {
            eprintln!(
                "[fz][load] umya: finalized sheet indexes in {:.1} ms",
                t_finalize.elapsed().as_secs_f64() * 1000.0,
            );
        }

        engine.set_first_load_assume_new(false);
        engine.reset_ensure_touched();
        engine.set_sheet_index_mode(prev_index_mode);
        engine.config.range_expansion_limit = prev_range_limit;
        self.load_stats = AdapterLoadStats {
            formula_cells_observed: Some(total_formula_cells as u64),
            value_cells_observed: Some(total_value_cells_observed as u64),
            value_slots_handed_to_engine: Some(total_value_slots as u64),
            formula_cells_handed_to_engine: Some(total_formula_handed_to_engine as u64),
            shared_formula_tags_observed: None,
        };
        if debug {
            eprintln!(
                "[fz][load] umya: done value_slots={} value_cells={} formula_cells={} formula_handed={} total={:.1} ms",
                total_value_slots,
                total_value_cells_observed,
                total_formula_cells,
                total_formula_handed_to_engine,
                t0.elapsed().as_secs_f64() * 1000.0,
            );
        }
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn consuming_adapter_moves_the_existing_cell_graph() {
    use formualizer_eval::engine::ingest::EngineLoadStream;
    let mut adapter = UmyaAdapter::new_empty();
    {
        let sheet = adapter
            .workbook
            .get_mut()
            .lookup_sheet_mut("Sheet1")
            .unwrap();
        sheet.get_cell_mut("A1").set_formula("Input+1");
        sheet.get_cell_mut("B1").set_value_number(1.0);
        sheet.add_defined_name("Input", "Sheet1!$B$1").unwrap();
        sheet
            .get_cell_mut("A1")
            .get_style_mut()
            .get_number_format_mut()
            .set_format_code("0.00");
    }
    adapter
        .set_formula_cached_value(
            "Sheet1",
            1,
            1,
            &LiteralValue::Number(2.0),
            formualizer_eval::engine::DateSystem::Excel1900,
        )
        .unwrap();
    let before = adapter
        .workbook
        .get_mut()
        .lookup_sheet("Sheet1")
        .unwrap()
        .get_cell("A1")
        .unwrap() as *const umya_spreadsheet::Cell;
    let mut engine = formualizer_eval::engine::Engine::new(
        formualizer_eval::test_workbook::TestWorkbook::new(),
        formualizer_eval::engine::EvalConfig::default(),
    );
    adapter.stream_into_engine(&mut engine).unwrap();
    let document = adapter.into_document();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(2.0))
    );
    let cell = document
        .lookup_sheet("Sheet1")
        .unwrap()
        .get_cell("A1")
        .unwrap();
    assert!(std::ptr::eq(before, cell));
    assert_eq!(cell.get_formula(), "Input+1");
    assert_eq!(cell.get_value(), "2");
    assert_eq!(
        cell.get_style()
            .get_number_format()
            .unwrap()
            .get_format_code(),
        "0.00"
    );
    assert_eq!(
        document
            .lookup_sheet("Sheet1")
            .unwrap()
            .get_defined_names()
            .len(),
        1
    );
}
