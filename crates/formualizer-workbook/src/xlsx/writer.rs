//! Native OOXML `.xlsx` serializer for in-memory [`Workbook`] instances.
//!
//! Emits a self-contained SpreadsheetML package using only `zip` and UTF-8 XML
//! formatting — zero `umya-spreadsheet` dependency.
//!
//! Package layout:
//! - `[Content_Types].xml`
//! - `_rels/.rels`
//! - `xl/workbook.xml` (sheet order, `workbookPr date1904="1"` when 1904, `<calcPr>`)
//! - `xl/_rels/workbook.xml.rels`
//! - `xl/styles.xml` (minimal valid stylesheet; temporal values serialize as
//!   date-system-aware numeric serials per #355, leaving number-format fidelity
//!   to the format channel)
//! - `xl/worksheets/sheet{N}.xml` (numbers, inline strings, booleans, Excel-standard
//!   error cells, and formulas with cached values)

use crate::calc_pr::{calc_settings_from_cycle, render_calc_pr};
use crate::error::{IoError, col_to_a1};
use crate::workbook::Workbook;
use formualizer_common::{
    DateSystem, ExcelErrorKind, LiteralValue, datetime_to_serial_for, duration_to_days_fraction,
    time_to_fraction,
};
use std::fmt::Write as _;
use std::io::{Cursor, Write};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

const MAIN_NS: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const REL_NS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
const DOC_REL_NS: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const CONTENT_TYPES_NS: &str = "http://schemas.openxmlformats.org/package/2006/content-types";

const RELS_XML: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#;

// Minimal valid OOXML stylesheet accepted by Excel, LibreOffice, openpyxl,
// umya-spreadsheet, and Formualizer's native reader.
const STYLES_XML: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts><fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills><borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders><cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/></cellXfs></styleSheet>"#;

pub(crate) fn write_workbook_to_xlsx_bytes(workbook: &Workbook) -> Result<Vec<u8>, IoError> {
    let raw_sheet_names = workbook.sheet_names();
    let has_sheets = !raw_sheet_names.is_empty();
    let sheet_names: Vec<String> = if has_sheets {
        raw_sheet_names
    } else {
        vec!["Sheet1".to_string()]
    };

    for name in &sheet_names {
        if name.chars().any(is_illegal_xml10_char) {
            return Err(IoError::Unsupported {
                feature: "control character in worksheet name".into(),
                context: format!(
                    "worksheet name contains XML 1.0 illegal control characters: {name:?}"
                ),
            });
        }
    }

    let date_system = workbook.engine().config.date_system;
    let mut calc_settings = calc_settings_from_cycle(&workbook.engine().config.cycle);
    if let Some(parsed) = workbook.loaded_calc_settings() {
        calc_settings.calc_mode = parsed.calc_mode.clone();
        calc_settings.full_calc_on_load = parsed.full_calc_on_load;
    }

    let all_tables = workbook.tables();
    let mut tables_by_sheet: std::collections::BTreeMap<
        &str,
        Vec<(usize, &formualizer_eval::engine::TableMetadata)>,
    > = std::collections::BTreeMap::new();
    for (idx, table) in all_tables.iter().enumerate() {
        tables_by_sheet
            .entry(table.sheet.as_str())
            .or_default()
            .push((idx + 1, table));
    }

    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    let mut out = Vec::with_capacity(4096);
    {
        let mut zip = ZipWriter::new(Cursor::new(&mut out));

        write_zip_entry(
            &mut zip,
            "[Content_Types].xml",
            options,
            build_content_types_xml(sheet_names.len(), all_tables.len()).as_bytes(),
        )?;
        write_zip_entry(&mut zip, "_rels/.rels", options, RELS_XML.as_bytes())?;
        write_zip_entry(
            &mut zip,
            "xl/workbook.xml",
            options,
            build_workbook_xml(workbook, &sheet_names, date_system, &calc_settings).as_bytes(),
        )?;
        write_zip_entry(
            &mut zip,
            "xl/_rels/workbook.xml.rels",
            options,
            build_workbook_rels_xml(sheet_names.len()).as_bytes(),
        )?;
        write_zip_entry(&mut zip, "xl/styles.xml", options, STYLES_XML.as_bytes())?;

        let mut sheet_xml = String::with_capacity(4096);
        for (idx, name) in sheet_names.iter().enumerate() {
            sheet_xml.clear();
            let sheet_tables = tables_by_sheet
                .get(name.as_str())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            if has_sheets {
                write_worksheet_xml(&mut sheet_xml, workbook, name, date_system, sheet_tables);
            } else {
                write_empty_worksheet_xml(&mut sheet_xml);
            }
            let sheet_num = idx + 1;
            let part = format!("xl/worksheets/sheet{sheet_num}.xml");
            write_zip_entry(&mut zip, &part, options, sheet_xml.as_bytes())?;

            if !sheet_tables.is_empty() {
                let rels_part = format!("xl/worksheets/_rels/sheet{sheet_num}.xml.rels");
                write_zip_entry(
                    &mut zip,
                    &rels_part,
                    options,
                    build_worksheet_rels_xml(sheet_tables).as_bytes(),
                )?;
                for &(table_id, table) in sheet_tables {
                    let table_part = format!("xl/tables/table{table_id}.xml");
                    write_zip_entry(
                        &mut zip,
                        &table_part,
                        options,
                        build_table_xml(table_id, table).as_bytes(),
                    )?;
                }
            }
        }

        zip.finish()
            .map_err(|e| IoError::from_backend("xlsx-writer", e))?;
    }

    Ok(out)
}

fn write_zip_entry<W: Write + std::io::Seek>(
    zip: &mut ZipWriter<W>,
    name: &str,
    options: SimpleFileOptions,
    bytes: &[u8],
) -> Result<(), IoError> {
    zip.start_file(name, options)
        .map_err(|e| IoError::from_backend("xlsx-writer", e))?;
    zip.write_all(bytes)?;
    Ok(())
}

fn build_content_types_xml(sheet_count: usize, table_count: usize) -> String {
    let mut xml = String::with_capacity(512 + (sheet_count + table_count) * 128);
    xml.push_str(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#);
    let _ = write!(
        xml,
        r#"<Types xmlns="{CONTENT_TYPES_NS}"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>"#
    );
    for idx in 1..=sheet_count {
        let _ = write!(
            xml,
            r#"<Override PartName="/xl/worksheets/sheet{idx}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>"#
        );
    }
    for idx in 1..=table_count {
        let _ = write!(
            xml,
            r#"<Override PartName="/xl/tables/table{idx}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.table+xml"/>"#
        );
    }
    xml.push_str("</Types>");
    xml
}

fn build_worksheet_rels_xml(
    sheet_tables: &[(usize, &formualizer_eval::engine::TableMetadata)],
) -> String {
    let mut xml = String::with_capacity(256 + sheet_tables.len() * 128);
    xml.push_str(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#);
    let _ = write!(xml, r#"<Relationships xmlns="{REL_NS}">"#);
    for (idx, &(table_id, _)) in sheet_tables.iter().enumerate() {
        let rid = idx + 1;
        let _ = write!(
            xml,
            r#"<Relationship Id="rId{rid}" Type="{DOC_REL_NS}/table" Target="../tables/table{table_id}.xml"/>"#
        );
    }
    xml.push_str("</Relationships>");
    xml
}

fn build_table_xml(table_id: usize, table: &formualizer_eval::engine::TableMetadata) -> String {
    let mut xml = String::with_capacity(512 + table.headers.len() * 64);
    let start_col = col_to_a1(table.start_col);
    let end_col = col_to_a1(table.end_col);
    let table_ref = if table.start_row == table.end_row && table.start_col == table.end_col {
        format!("{start_col}{}", table.start_row)
    } else {
        format!("{start_col}{}:{end_col}{}", table.start_row, table.end_row)
    };
    xml.push_str(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#);
    let _ = write!(xml, r#"<table xmlns="{MAIN_NS}" id="{table_id}" name=""#);
    push_xml_escaped_ooxml_attr(&mut xml, &table.name);
    xml.push_str(r#"" displayName=""#);
    push_xml_escaped_ooxml_attr(&mut xml, &table.name);
    let _ = write!(xml, r#"" ref="{table_ref}""#);
    if !table.header_row {
        xml.push_str(r#" headerRowCount="0""#);
    }
    if table.totals_row {
        xml.push_str(r#" totalsRowCount="1" totalsRowShown="1""#);
    } else {
        xml.push_str(r#" totalsRowShown="0""#);
    }
    let _ = write!(xml, r#"><tableColumns count="{}">"#, table.headers.len());
    for (idx, header) in table.headers.iter().enumerate() {
        let col_id = idx + 1;
        let _ = write!(xml, r#"<tableColumn id="{col_id}" name=""#);
        push_xml_escaped_ooxml_attr(&mut xml, header);
        xml.push_str(r#""/>"#);
    }
    xml.push_str(r#"</tableColumns><tableStyleInfo name="TableStyleMedium2" showFirstColumn="0" showLastColumn="0" showRowStripes="1" showColumnStripes="0"/></table>"#);
    xml
}

fn build_workbook_xml(
    workbook: &Workbook,
    sheet_names: &[String],
    date_system: DateSystem,
    calc_settings: &crate::traits::CalcSettings,
) -> String {
    let mut xml = String::with_capacity(512 + sheet_names.len() * 64);
    xml.push_str(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#);
    let _ = write!(
        xml,
        r#"<workbook xmlns="{MAIN_NS}" xmlns:r="{DOC_REL_NS}">"#
    );
    if date_system == DateSystem::Excel1904 {
        xml.push_str(r#"<workbookPr date1904="1"/>"#);
    }
    xml.push_str("<sheets>");
    for (idx, name) in sheet_names.iter().enumerate() {
        let sheet_id = idx + 1;
        xml.push_str(r#"<sheet name=""#);
        push_xml_escaped_attr(&mut xml, name);
        let _ = write!(xml, r#"" sheetId="{sheet_id}" r:id="rId{sheet_id}"/>"#);
    }
    xml.push_str("</sheets>");
    write_defined_names(&mut xml, workbook);
    xml.push_str(&render_calc_pr(calc_settings, None));
    xml.push_str("</workbook>");
    xml
}

fn write_defined_names(xml: &mut String, workbook: &Workbook) {
    use formualizer_eval::engine::named_range::{NameScope, NamedDefinition};
    use formualizer_eval::reference::CellRef;
    use formualizer_parse::parser::{ASTNode, ASTNodeType, ReferenceType};

    let engine = workbook.engine();
    let sheets = workbook.sheet_names();
    let diagnostics = workbook.name_import_diagnostics();
    let names: Vec<_> = engine
        .named_ranges_snapshot()
        .into_iter()
        .filter(|entry| {
            if let NamedDefinition::Literal(LiteralValue::Error(error)) = &entry.definition {
                let scope_sheet = match entry.scope {
                    NameScope::Workbook => None,
                    NameScope::Sheet(id) => Some(engine.sheet_name(id)),
                };
                if error.message()
                    == Some(&format!(
                        "Defined name `{}` could not be evaluated",
                        entry.name
                    ))
                    && diagnostics
                        .iter()
                        .any(|d| d.name == entry.name && d.scope_sheet.as_deref() == scope_sheet)
                {
                    return false;
                }
            }
            true
        })
        .collect();
    if names.is_empty() {
        return;
    }
    let cell = |cell: CellRef| {
        ReferenceType::cell_with_abs(
            Some(engine.sheet_name(cell.sheet_id).to_owned()),
            cell.coord.row() + 1,
            cell.coord.col() + 1,
            true,
            true,
        )
    };
    xml.push_str("<definedNames>");
    for name in names {
        let local = match name.scope {
            NameScope::Workbook => None,
            NameScope::Sheet(id) => {
                let Some(index) = sheets
                    .iter()
                    .position(|sheet| sheet == engine.sheet_name(id))
                else {
                    continue;
                };
                Some(index)
            }
        };
        let definition = match name.definition {
            NamedDefinition::Literal(value) => formualizer_parse::pretty::pretty_print(
                &ASTNode::new(ASTNodeType::Literal(value), None),
            ),
            NamedDefinition::Formula { ast, .. } => formualizer_parse::pretty::pretty_print(&ast),
            NamedDefinition::Cell(reference) => cell(reference).to_string(),
            NamedDefinition::Range(range) => format!(
                "{}:${}${}",
                cell(range.start),
                col_to_a1(range.end.coord.col() + 1),
                range.end.coord.row() + 1,
            ),
        };
        xml.push_str("<definedName name=\"");
        push_xml_escaped_attr(xml, &name.name);
        xml.push('"');
        if let Some(index) = local {
            let _ = write!(xml, " localSheetId=\"{index}\"");
        }
        xml.push('>');
        push_xml_escaped_text(xml, &definition);
        xml.push_str("</definedName>");
    }
    xml.push_str("</definedNames>");
}

fn build_workbook_rels_xml(sheet_count: usize) -> String {
    let mut xml = String::with_capacity(256 + sheet_count * 128);
    xml.push_str(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#);
    let _ = write!(xml, r#"<Relationships xmlns="{REL_NS}">"#);
    for idx in 1..=sheet_count {
        let _ = write!(
            xml,
            r#"<Relationship Id="rId{idx}" Type="{DOC_REL_NS}/worksheet" Target="worksheets/sheet{idx}.xml"/>"#
        );
    }
    let styles_rid = sheet_count + 1;
    let _ = write!(
        xml,
        r#"<Relationship Id="rId{styles_rid}" Type="{DOC_REL_NS}/styles" Target="styles.xml"/>"#
    );
    xml.push_str("</Relationships>");
    xml
}

fn write_empty_worksheet_xml(out: &mut String) {
    out.push_str(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#);
    let _ = write!(
        out,
        r#"<worksheet xmlns="{MAIN_NS}"><sheetData/></worksheet>"#
    );
}

fn write_worksheet_xml(
    out: &mut String,
    workbook: &Workbook,
    sheet_name: &str,
    date_system: DateSystem,
    sheet_tables: &[(usize, &formualizer_eval::engine::TableMetadata)],
) {
    let dims = workbook
        .sheet_dimensions(sheet_name)
        .filter(|&(r, c)| r > 0 && c > 0);
    let hidden_rows = workbook.engine().hidden_rows(sheet_name, None);
    if dims.is_none() && hidden_rows.is_empty() && sheet_tables.is_empty() {
        write_empty_worksheet_xml(out);
        return;
    }

    out.push_str(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#);
    if sheet_tables.is_empty() {
        let _ = write!(out, r#"<worksheet xmlns="{MAIN_NS}">"#);
    } else {
        let _ = write!(
            out,
            r#"<worksheet xmlns="{MAIN_NS}" xmlns:r="{DOC_REL_NS}">"#
        );
    }
    if let Some((max_row, max_col)) = dims {
        let dim_max_row = hidden_rows
            .last()
            .copied()
            .map_or(max_row, |r| max_row.max(r));
        let dim_max_row = sheet_tables
            .iter()
            .map(|(_, t)| t.end_row)
            .max()
            .map_or(dim_max_row, |r| dim_max_row.max(r));
        let dim_max_col = sheet_tables
            .iter()
            .map(|(_, t)| t.end_col)
            .max()
            .map_or(max_col, |c| max_col.max(c));
        if dim_max_row == 1 && dim_max_col == 1 {
            out.push_str(r#"<dimension ref="A1"/>"#);
        } else {
            let end_col = col_to_a1(dim_max_col);
            let _ = write!(out, r#"<dimension ref="A1:{end_col}{dim_max_row}"/>"#);
        }
    }
    out.push_str("<sheetData>");

    let mut hidden_iter = hidden_rows.iter().copied().peekable();
    if let Some((max_row, max_col)) = dims {
        // Precompute column letters once per sheet (`1..=max_col`) to avoid
        // repeated heap allocations on large sheets.
        let col_letters: Vec<String> = (1..=max_col).map(col_to_a1).collect();
        let mut row_buf = String::with_capacity(256);

        for row in 1..=max_row {
            let is_hidden = if hidden_iter.peek() == Some(&row) {
                hidden_iter.next();
                true
            } else {
                false
            };
            row_buf.clear();
            for (col_idx, col_a1) in col_letters.iter().enumerate() {
                let col = (col_idx as u32) + 1;
                let mut formula = workbook.get_formula(sheet_name, row, col);
                let mut value = workbook.get_value(sheet_name, row, col);
                if let Some(text) = formula.as_deref()
                    && let Some(unparsed) =
                        unparsed_formula_value(workbook, sheet_name, row, col, text)
                {
                    formula = None;
                    value = value.or(unparsed);
                }

                #[cfg(feature = "xlsx-recalc")]
                if let Some(formula_text) = formula.as_deref()
                    && let Some(attributes) =
                        table_formula_attributes(workbook, sheet_name, row, col, formula_text)
                {
                    write_formula_cell(
                        &mut row_buf,
                        col_a1,
                        row,
                        OutgoingFormula::DataTable(attributes),
                        value.as_ref(),
                        date_system,
                    );
                    continue;
                }
                match (formula, value) {
                    (Some(formula_text), cached) => {
                        write_formula_cell(
                            &mut row_buf,
                            col_a1,
                            row,
                            OutgoingFormula::Ordinary(&formula_text),
                            cached.as_ref(),
                            date_system,
                        );
                    }
                    (None, Some(val)) => {
                        write_value_cell(&mut row_buf, col_a1, row, &val, date_system);
                    }
                    (None, None) => {}
                }
            }
            if !row_buf.is_empty() {
                if is_hidden {
                    let _ = write!(out, r#"<row r="{row}" hidden="1">"#);
                } else {
                    let _ = write!(out, r#"<row r="{row}">"#);
                }
                out.push_str(&row_buf);
                out.push_str("</row>");
            } else if is_hidden {
                let _ = write!(out, r#"<row r="{row}" hidden="1"/>"#);
            }
        }
    }
    for row in hidden_iter {
        let _ = write!(out, r#"<row r="{row}" hidden="1"/>"#);
    }

    out.push_str("</sheetData>");
    if !sheet_tables.is_empty() {
        let _ = write!(out, r#"<tableParts count="{}">"#, sheet_tables.len());
        for idx in 1..=sheet_tables.len() {
            let _ = write!(out, r#"<tablePart r:id="rId{idx}"/>"#);
        }
        out.push_str("</tableParts>");
    }
    out.push_str("</worksheet>");
}

/// Classic OOXML `t="e"` error tokens accepted by both Excel and Calamine/source-recalc
/// on literal and formula cells.
fn is_classic_ooxml_error(kind: ExcelErrorKind) -> bool {
    matches!(
        kind,
        ExcelErrorKind::Null
            | ExcelErrorKind::Div
            | ExcelErrorKind::Value
            | ExcelErrorKind::Ref
            | ExcelErrorKind::Name
            | ExcelErrorKind::Num
            | ExcelErrorKind::Na
    )
}

/// Excel-standard error tokens valid as cached formula `<v>` payloads with `t="e"`
/// (classic OOXML errors plus Excel 365 `#SPILL!` and `#CALC!`).
/// Engine-only errors (`#CIRC!`, `#N/IMPL!`, `#ERROR!`, `#CANCELLED!`) are not
/// Excel `t="e"` tokens and serialize as string payloads instead.
fn is_excel_formula_cache_error(kind: ExcelErrorKind) -> bool {
    is_classic_ooxml_error(kind) || matches!(kind, ExcelErrorKind::Spill | ExcelErrorKind::Calc)
}

/// `Some` when `text` is not a formula Excel can read, so the cell must be
/// written as a value. The inner value stands in for a cell that has not
/// been evaluated yet: the one the engine will give it.
///
/// Only two kinds of text can fail to parse, and only they are parsed here:
/// text staged with deferred graph building (by `set_formula` or a loader),
/// which the engine parses only when it builds the graph, and the `#ERROR!`
/// literal that `FormulaParsePolicy::CoerceToError` stores for such text,
/// which prints as `=#ERROR!: Malformed formula: ...`. Every other formula
/// prints from a parsed AST, so an evaluated workbook parses nothing extra.
fn unparsed_formula_value(
    workbook: &Workbook,
    sheet: &str,
    row: u32,
    col: u32,
    text: &str,
) -> Option<Option<LiteralValue>> {
    use formualizer_eval::engine::FormulaParsePolicy;

    let engine = workbook.engine();
    let suspect = text.starts_with("=#ERROR!")
        || (engine.has_staged_formulas()
            && engine.get_staged_formula_text(sheet, row, col).is_some());
    if !suspect {
        return None;
    }
    let with_eq = if text.starts_with('=') {
        std::borrow::Cow::Borrowed(text)
    } else {
        std::borrow::Cow::Owned(format!("={text}"))
    };
    if formualizer_parse::parser::parse(with_eq.as_ref()).is_ok() {
        return None;
    }
    Some(match engine.config.formula_parse_policy {
        FormulaParsePolicy::CoerceToError => Some(LiteralValue::Error(
            formualizer_common::ExcelError::new(ExcelErrorKind::Error),
        )),
        FormulaParsePolicy::AsText => Some(LiteralValue::Text(text.to_owned())),
        FormulaParsePolicy::KeepCachedValue | FormulaParsePolicy::Strict => None,
    })
}

enum OutgoingFormula<'a> {
    Ordinary(&'a str),
    // An empty list denotes a generated result cell within the anchor's ref.
    #[cfg(feature = "xlsx-recalc")]
    DataTable(Vec<String>),
}

/// The `<f t="dataTable">` attributes for a data-table cell, or `None` for any
/// other formula. A result cell other than the anchor gets an empty list and is
/// written as its cached value.
///
/// The anchor keeps the attributes it was loaded with, adjusted for
/// structural edits since: `ref` moves with the anchor, and `r1`/`r2` follow
/// the input references the engine has kept up to date. When an edit has
/// split or cut the table, so that the extent at the new position no longer
/// holds exactly this table's result cells, the anchor is written as a value
/// too: every result cell then keeps its current value and none claims a
/// table that is not there.
#[cfg(feature = "xlsx-recalc")]
fn table_formula_attributes(
    workbook: &Workbook,
    sheet: &str,
    row: u32,
    col: u32,
    formula: &str,
) -> Option<Vec<String>> {
    use crate::xlsx::data_table::{ATTRIBUTES, FUNCTION};

    // Decided from the stored call, never from formula text: typed, staged or
    // refused text that shows the same call is an ordinary formula. The text
    // is a cheap filter, since every data-table call shows as `FUNCTION`.
    formula
        .trim_start_matches('=')
        .strip_prefix(FUNCTION)?
        .strip_prefix('(')?;
    let args = table_call_args(workbook, sheet, row, col)?;
    if matches!(args.len(), 3 | 5) {
        return Some(Vec::new());
    }
    if !matches!(args.len(), 11 | 13) {
        return None;
    }
    let (references, metadata) = args.split_at(args.len() - ATTRIBUTES.len());
    let mut attributes = metadata
        .iter()
        .map(|arg| match &arg.node_type {
            formualizer_parse::parser::ASTNodeType::Literal(LiteralValue::Text(text)) => {
                Some(text.clone())
            }
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    Some(
        moved_table_attributes(workbook, sheet, row, col, references, &mut attributes)
            .map_or_else(Vec::new, |()| attributes),
    )
}

/// The arguments of the data-table call a loader stored at the cell.
#[cfg(feature = "xlsx-recalc")]
fn table_call_args(
    workbook: &Workbook,
    sheet: &str,
    row: u32,
    col: u32,
) -> Option<Vec<formualizer_parse::ASTNode>> {
    match workbook.stored_data_table_call(sheet, row, col)?.node_type {
        formualizer_parse::parser::ASTNodeType::Function { args, .. } => Some(args),
        _ => None,
    }
}

/// The cell above and left of a table: the minimum row and column of a
/// result cell's header and trial references (see `DataTable::text`).
#[cfg(feature = "xlsx-recalc")]
fn table_corner(references: &[formualizer_parse::ASTNode]) -> Option<(u32, u32)> {
    use formualizer_parse::parser::{ASTNodeType, ReferenceType};

    let cell = |node: &formualizer_parse::ASTNode| match &node.node_type {
        ASTNodeType::Reference {
            reference:
                ReferenceType::Cell {
                    sheet: None,
                    row,
                    col,
                    ..
                },
            ..
        } => Some((*row, *col)),
        _ => None,
    };
    // Header, first trial cell and, for a two-input table, second trial cell.
    let mut corner = cell(references.first()?)?;
    for node in references.iter().skip(1).step_by(2) {
        let (row, col) = cell(node)?;
        corner = (corner.0.min(row), corner.1.min(col));
    }
    Some(corner)
}

/// Adjust a loaded anchor's attributes to its current position. `None` when
/// the table is no longer whole at that position.
#[cfg(feature = "xlsx-recalc")]
fn moved_table_attributes(
    workbook: &Workbook,
    sheet: &str,
    row: u32,
    col: u32,
    references: &[formualizer_parse::ASTNode],
    attributes: &mut [String],
) -> Option<()> {
    use crate::xlsx::worksheet::SourceRect;
    use formualizer_parse::parser::{ASTNodeType, ReferenceType};

    let loaded = SourceRect::parse(&attributes[0]).ok()?;
    let Some(corner) = table_corner(references) else {
        // A table loaded against row 1 or column A has `#REF!` header and
        // trial arguments, so it has no corner to check. Keep it as loaded
        // unless it has moved.
        return ((loaded.first_row, loaded.first_col) == (row, col)).then_some(());
    };
    if (corner.0.checked_add(1)?, corner.1.checked_add(1)?) != (row, col) {
        return None;
    }
    let last_row = row.checked_add(loaded.last_row.checked_sub(loaded.first_row)?)?;
    let last_col = col.checked_add(loaded.last_col.checked_sub(loaded.first_col)?)?;
    if last_row > 1_048_576 || last_col > 16_384 {
        return None;
    }
    for r in row..=last_row {
        for c in col..=last_col {
            if (r, c) == (row, col) {
                continue;
            }
            let member = table_call_args(workbook, sheet, r, c)
                .filter(|args| matches!(args.len(), 3 | 5))?;
            if table_corner(&member)? != corner {
                return None;
            }
        }
    }
    if (last_row, last_col) != (loaded.last_row, loaded.last_col) {
        attributes[0] = if (row, col) == (last_row, last_col) {
            format!("{}{row}", col_to_a1(col))
        } else {
            format!("{}{row}:{}{last_row}", col_to_a1(col), col_to_a1(last_col))
        };
    }
    // `r1`/`del1` and `r2`/`del2`. A loaded input that was a valid cell and
    // is now `#REF!` was deleted; one that moved is written where it is now.
    for (input, (name, deleted)) in references.iter().skip(2).step_by(2).zip([(3, 5), (4, 6)]) {
        if matches!(attributes[deleted].as_str(), "1" | "true") {
            continue;
        }
        let Ok(loaded @ ReferenceType::Cell { .. }) = ReferenceType::from_string(&attributes[name])
        else {
            continue;
        };
        match &input.node_type {
            ASTNodeType::Reference {
                reference: current @ ReferenceType::Cell { .. },
                ..
            } if !same_cell(current, &loaded) => attributes[name] = current.to_excel_string(),
            ASTNodeType::Literal(LiteralValue::Error(error))
                if error.kind == ExcelErrorKind::Ref =>
            {
                attributes[deleted] = "1".to_owned();
            }
            _ => {}
        }
    }
    Some(())
}

#[cfg(feature = "xlsx-recalc")]
fn same_cell(
    a: &formualizer_parse::parser::ReferenceType,
    b: &formualizer_parse::parser::ReferenceType,
) -> bool {
    use formualizer_parse::parser::ReferenceType;
    match (a, b) {
        (
            ReferenceType::Cell {
                sheet: sa,
                row: ra,
                col: ca,
                ..
            },
            ReferenceType::Cell {
                sheet: sb,
                row: rb,
                col: cb,
                ..
            },
        ) => (ra, ca) == (rb, cb) && sa == sb,
        _ => false,
    }
}

fn write_formula_cell(
    out: &mut String,
    col_a1: &str,
    row: u32,
    formula: OutgoingFormula<'_>,
    cached: Option<&LiteralValue>,
    date_system: DateSystem,
) {
    // Determine optional `t="..."` cell type from cached value.
    enum CachedEncoding<'a> {
        None,
        Number(f64),
        Int(i64),
        Bool(bool),
        Str(std::borrow::Cow<'a, str>),
        Error(ExcelErrorKind),
    }

    let enc = match cached {
        None | Some(LiteralValue::Empty | LiteralValue::Pending) => CachedEncoding::None,
        Some(LiteralValue::Int(i)) => CachedEncoding::Int(*i),
        Some(LiteralValue::Number(n)) => {
            if n.is_finite() {
                CachedEncoding::Number(if *n == 0.0 { 0.0 } else { *n })
            } else {
                CachedEncoding::Error(ExcelErrorKind::Num)
            }
        }
        Some(LiteralValue::Boolean(b)) => CachedEncoding::Bool(*b),
        Some(LiteralValue::Text(s)) => CachedEncoding::Str(std::borrow::Cow::Borrowed(s.as_str())),
        Some(LiteralValue::Error(e)) => {
            if is_excel_formula_cache_error(e.kind) {
                CachedEncoding::Error(e.kind)
            } else {
                CachedEncoding::Str(std::borrow::Cow::Owned(e.kind.to_string()))
            }
        }
        Some(LiteralValue::Date(d)) => match d.and_hms_opt(0, 0, 0) {
            Some(dt) => CachedEncoding::Number(datetime_to_serial_for(date_system, &dt)),
            None => CachedEncoding::Error(ExcelErrorKind::Num),
        },
        Some(LiteralValue::DateTime(dt)) => {
            CachedEncoding::Number(datetime_to_serial_for(date_system, dt))
        }
        Some(LiteralValue::Time(t)) => CachedEncoding::Number(time_to_fraction(t)),
        Some(LiteralValue::Duration(d)) => CachedEncoding::Number(duration_to_days_fraction(d)),
        Some(LiteralValue::Array(_)) => CachedEncoding::Error(ExcelErrorKind::Value),
    };

    let cell_type = match &enc {
        CachedEncoding::None | CachedEncoding::Int(_) | CachedEncoding::Number(_) => None,
        CachedEncoding::Bool(_) => Some("b"),
        CachedEncoding::Str(_) => Some("str"),
        CachedEncoding::Error(_) => Some("e"),
    };

    let _ = write!(out, r#"<c r="{col_a1}{row}""#);
    if let Some(t) = cell_type {
        let _ = write!(out, r#" t="{t}""#);
    }
    out.push('>');
    match formula {
        OutgoingFormula::Ordinary(text) => {
            out.push_str("<f>");
            push_xml_escaped_text(out, text.strip_prefix('=').unwrap_or(text));
            out.push_str("</f>");
        }
        #[cfg(feature = "xlsx-recalc")]
        OutgoingFormula::DataTable(attributes) if !attributes.is_empty() => {
            out.push_str(r#"<f t="dataTable""#);
            for (name, value) in crate::xlsx::data_table::ATTRIBUTES.iter().zip(attributes) {
                if !value.is_empty() {
                    let _ = write!(out, " {name}=\"");
                    push_xml_escaped_attr(out, &value);
                    out.push('"');
                }
            }
            out.push_str("/>");
        }
        #[cfg(feature = "xlsx-recalc")]
        OutgoingFormula::DataTable(_) => {}
    }

    match enc {
        CachedEncoding::None => {}
        CachedEncoding::Int(i) => {
            let _ = write!(out, "<v>{i}</v>");
        }
        CachedEncoding::Number(n) => {
            let _ = write!(out, "<v>{n}</v>");
        }
        CachedEncoding::Bool(b) => {
            out.push_str(if b { "<v>1</v>" } else { "<v>0</v>" });
        }
        CachedEncoding::Str(ref s) => {
            if needs_xml_space_preserve(s) {
                out.push_str(r#"<v xml:space="preserve">"#);
            } else {
                out.push_str("<v>");
            }
            push_xml_escaped_ooxml_string(out, s);
            out.push_str("</v>");
        }
        CachedEncoding::Error(kind) => {
            let _ = write!(out, "<v>{kind}</v>");
        }
    }

    out.push_str("</c>");
}

fn write_value_cell(
    out: &mut String,
    col_a1: &str,
    row: u32,
    value: &LiteralValue,
    date_system: DateSystem,
) {
    match value {
        LiteralValue::Empty | LiteralValue::Pending => {}
        LiteralValue::Int(i) => {
            let _ = write!(out, r#"<c r="{col_a1}{row}"><v>{i}</v></c>"#);
        }
        LiteralValue::Number(n) => {
            if n.is_finite() {
                let n = if *n == 0.0 { 0.0 } else { *n };
                let _ = write!(out, r#"<c r="{col_a1}{row}"><v>{n}</v></c>"#);
            } else {
                let _ = write!(
                    out,
                    r#"<c r="{col_a1}{row}" t="e"><v>{}</v></c>"#,
                    ExcelErrorKind::Num
                );
            }
        }
        LiteralValue::Boolean(b) => {
            let bit = if *b { '1' } else { '0' };
            let _ = write!(out, r#"<c r="{col_a1}{row}" t="b"><v>{bit}</v></c>"#);
        }
        LiteralValue::Text(s) => {
            write_inline_string_cell(out, col_a1, row, s);
        }
        LiteralValue::Error(e) => {
            if is_classic_ooxml_error(e.kind) {
                let _ = write!(out, r#"<c r="{col_a1}{row}" t="e"><v>{}</v></c>"#, e.kind);
            } else {
                // Non-classic literal error tokens (`#SPILL!`, `#CALC!`, and engine-only
                // `#CIRC!`, `#N/IMPL!`, `#ERROR!`, `#CANCELLED!`) are emitted as inline
                // strings so both Excel and Formualizer's source-preserving recalculation
                // accept the exported archive (matching legacy Umya behavior).
                let token = e.kind.to_string();
                write_inline_string_cell(out, col_a1, row, &token);
            }
        }
        LiteralValue::Date(d) => match d.and_hms_opt(0, 0, 0) {
            Some(dt) => {
                let serial = datetime_to_serial_for(date_system, &dt);
                let _ = write!(out, r#"<c r="{col_a1}{row}"><v>{serial}</v></c>"#);
            }
            None => {
                let _ = write!(
                    out,
                    r#"<c r="{col_a1}{row}" t="e"><v>{}</v></c>"#,
                    ExcelErrorKind::Num
                );
            }
        },
        LiteralValue::DateTime(dt) => {
            let serial = datetime_to_serial_for(date_system, dt);
            let _ = write!(out, r#"<c r="{col_a1}{row}"><v>{serial}</v></c>"#);
        }
        LiteralValue::Time(t) => {
            let serial = time_to_fraction(t);
            let _ = write!(out, r#"<c r="{col_a1}{row}"><v>{serial}</v></c>"#);
        }
        LiteralValue::Duration(d) => {
            let serial = duration_to_days_fraction(d);
            let _ = write!(out, r#"<c r="{col_a1}{row}"><v>{serial}</v></c>"#);
        }
        LiteralValue::Array(_) => {
            let _ = write!(
                out,
                r#"<c r="{col_a1}{row}" t="e"><v>{}</v></c>"#,
                ExcelErrorKind::Value
            );
        }
    }
}

fn write_inline_string_cell(out: &mut String, col_a1: &str, row: u32, s: &str) {
    let _ = write!(out, r#"<c r="{col_a1}{row}" t="inlineStr"><is><t"#);
    if needs_xml_space_preserve(s) {
        out.push_str(r#" xml:space="preserve""#);
    }
    out.push('>');
    push_xml_escaped_ooxml_string(out, s);
    out.push_str("</t></is></c>");
}

fn needs_xml_space_preserve(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    bytes.first().is_some_and(u8::is_ascii_whitespace)
        || bytes.last().is_some_and(u8::is_ascii_whitespace)
        || s.contains('\n')
        || s.contains('\r')
        || s.contains('\t')
        || s.contains("  ")
}

fn push_xml_escaped_attr(out: &mut String, s: &str) {
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\r' => out.push_str("&#xD;"),
            '\n' => out.push_str("&#xA;"),
            '\t' => out.push_str("&#x9;"),
            c if is_illegal_xml10_char(c) => {
                let _ = write!(out, "_x{:04X}_", c as u32);
            }
            c => out.push(c),
        }
    }
}

/// Escape an OOXML `ST_Xstring` attribute value (e.g. `<tableColumn name="...">`),
/// preserving literal `_xHHHH_` sequences as `_x005F_xHHHH_` so ST_Xstring readers
/// recover the exact original string.
fn push_xml_escaped_ooxml_attr(out: &mut String, s: &str) {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'_'
            && i + 7 <= bytes.len()
            && bytes[i + 1] == b'x'
            && bytes[i + 6] == b'_'
            && bytes[i + 2..i + 6].iter().all(u8::is_ascii_hexdigit)
        {
            out.push_str("_x005F_");
            i += 1;
            continue;
        }
        let ch = s[i..].chars().next().expect("valid utf-8 boundary");
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\r' => out.push_str("&#xD;"),
            '\n' => out.push_str("&#xA;"),
            '\t' => out.push_str("&#x9;"),
            c if is_illegal_xml10_char(c) => {
                let _ = write!(out, "_x{:04X}_", c as u32);
            }
            c => out.push(c),
        }
        i += ch.len_utf8();
    }
}

fn push_xml_escaped_text(out: &mut String, s: &str) {
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\r' => out.push_str("&#xD;"),
            c if is_illegal_xml10_char(c) => {
                let _ = write!(out, "_x{:04X}_", c as u32);
            }
            c => out.push(c),
        }
    }
}

/// Escape text for OOXML `ST_Xstring` elements (`<t>`, `<v t="str">`).
///
/// Escapes XML metacharacters, preserves `\r` via `&#xD;`, encodes XML 1.0
/// illegal control characters as `_xHHHH_`, and escapes any literal `_xHHHH_`
/// (`_x[0-9A-Fa-f]{4}_`) sequence as `_x005F_xHHHH_` per OOXML spec so readers
/// that decode OOXML hex escapes recover the exact original string.
fn push_xml_escaped_ooxml_string(out: &mut String, s: &str) {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'_'
            && i + 7 <= bytes.len()
            && bytes[i + 1] == b'x'
            && bytes[i + 6] == b'_'
            && bytes[i + 2..i + 6].iter().all(u8::is_ascii_hexdigit)
        {
            out.push_str("_x005F_");
            i += 1;
            continue;
        }
        let ch = s[i..].chars().next().expect("valid utf-8 boundary");
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\r' => out.push_str("&#xD;"),
            c if is_illegal_xml10_char(c) => {
                let _ = write!(out, "_x{:04X}_", c as u32);
            }
            c => out.push(c),
        }
        i += ch.len_utf8();
    }
}

fn is_illegal_xml10_char(c: char) -> bool {
    let cp = c as u32;
    (cp < 0x20 && !matches!(c, '\t' | '\n' | '\r')) || matches!(cp, 0xFFFE | 0xFFFF)
}
