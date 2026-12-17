//! Single-area defined names shared by the native and Umya readers.
use formualizer_common::RangeAddress;
use formualizer_parse::parser::ReferenceType;

pub(crate) const EXCEL_MAX_ROWS: u32 = 1_048_576;
pub(crate) const EXCEL_MAX_COLS: u32 = 16_384;

pub(crate) enum Bounds {
    #[cfg(feature = "xlsx-recalc")]
    Preserve,
    #[cfg(any(feature = "umya", feature = "umya3"))]
    ClampToGrid,
}

/// The caller determines scope and which sheet, if any, an unqualified reference uses.
pub(crate) fn range_address(
    text: &str,
    base_sheet: Option<&str>,
    bounds: Bounds,
) -> Option<RangeAddress> {
    if text.is_empty() || has_union_comma(text) {
        return None;
    }
    let (sheet, sr, sc, er, ec) = match ReferenceType::from_string(text).ok()? {
        ReferenceType::Cell {
            sheet, row, col, ..
        } => (sheet, row, col, row, col),
        ReferenceType::Range {
            sheet,
            start_row,
            start_col,
            end_row,
            end_col,
            ..
        } => (
            sheet,
            start_row.unwrap_or(1),
            start_col.unwrap_or(1),
            end_row.unwrap_or(EXCEL_MAX_ROWS),
            end_col.unwrap_or(EXCEL_MAX_COLS),
        ),
        _ => return None,
    };
    let sheet = sheet.or_else(|| base_sheet.map(str::to_owned))?;
    // Umya clamps before checking ordering. Native metadata retains explicit bounds.
    match bounds {
        #[cfg(feature = "xlsx-recalc")]
        Bounds::Preserve => RangeAddress::new(sheet, sr, sc, er, ec),
        #[cfg(any(feature = "umya", feature = "umya3"))]
        Bounds::ClampToGrid => RangeAddress::new(
            sheet,
            sr.clamp(1, EXCEL_MAX_ROWS),
            sc.clamp(1, EXCEL_MAX_COLS),
            er.clamp(1, EXCEL_MAX_ROWS),
            ec.clamp(1, EXCEL_MAX_COLS),
        ),
    }
    .ok()
}

/// Whether a defined-name reference is a union (`A1:A5,C1:C5`): a comma
/// outside quoted sheet names. `'Sheet (A, B)'!$1:$3` is a single range.
fn has_union_comma(reference: &str) -> bool {
    let mut quoted = false;
    for c in reference.chars() {
        match c {
            // A doubled quote inside a quoted name toggles twice: no change.
            '\'' => quoted = !quoted,
            ',' if !quoted => return true,
            _ => {}
        }
    }
    false
}
