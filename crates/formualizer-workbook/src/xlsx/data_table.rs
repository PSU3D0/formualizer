//! Shared OOXML descriptor handling for native load and cache recalculation.
use super::ingest::replay::OwnedSpoolFormulaRecord;
use super::options::{checkpoint, unsupported};
use super::worksheet::SourceRect;
use crate::error::{IoError, col_to_a1};
use formualizer_eval::engine::{CancelToken, Engine, SourceCoord};
use formualizer_eval::traits::EvaluationContext;
use formualizer_parse::parser::{ReferenceType, parse};

pub(crate) const FUNCTION: &str = "_FZ_XLSX_DATA_TABLE";
pub(crate) const ATTRIBUTES: [&str; 8] = ["ref", "dt2D", "dtr", "r1", "r2", "del1", "del2", "ca"];

#[derive(Clone, Debug)]
pub(crate) struct DataTable {
    pub(crate) rect: SourceRect,
    attributes: [String; ATTRIBUTES.len()],
    two_inputs: bool,
    row_table: bool,
    first_input: String,
    second_input: String,
}

impl DataTable {
    pub(crate) fn parse<'a>(
        row: u32,
        col: u32,
        attr: impl Fn(&str) -> Option<&'a str>,
    ) -> Result<Self, IoError> {
        let rect = SourceRect::parse(
            attr("ref").ok_or_else(|| unsupported("data-table formula", "worksheet"))?,
        )?;
        if (row, col) != (rect.first_row, rect.first_col) {
            return Err(unsupported(
                "data-table anchor is not top-left of its extent",
                "worksheet",
            ));
        }
        let input = |name, deleted| {
            if is_true(attr(deleted)) {
                return "#REF!".to_owned();
            }
            attr(name)
                .filter(|text| {
                    matches!(
                        ReferenceType::from_string(text),
                        Ok(ReferenceType::Cell {
                            row: 1..=1_048_576,
                            col: 1..=16_384,
                            ..
                        })
                    )
                })
                .unwrap_or("#REF!")
                .to_owned()
        };
        Ok(Self {
            rect,
            attributes: ATTRIBUTES.map(|name| attr(name).unwrap_or_default().to_owned()),
            two_inputs: is_true(attr("dt2D")),
            row_table: is_true(attr("dtr")),
            first_input: input("r1", "del1"),
            second_input: input("r2", "del2"),
        })
    }

    fn text(&self, row: u32, col: u32) -> String {
        let at = |r, c| format!("${}${r}", col_to_a1(c));
        let above = self.rect.first_row - 1;
        let left = self.rect.first_col - 1;
        let first = &self.first_input;
        let mut args = if above == 0 || left == 0 {
            "#REF!,#REF!,#REF!".to_owned()
        } else if self.two_inputs {
            format!(
                "{},{},{first},{},{}",
                at(above, left),
                at(above, col),
                at(row, left),
                self.second_input
            )
        } else if self.row_table {
            format!("{},{},{first}", at(row, left), at(above, col))
        } else {
            format!("{},{},{first}", at(above, col), at(row, left))
        };
        if (row, col) == (self.rect.first_row, self.rect.first_col) {
            for value in &self.attributes {
                args.push_str(",\"");
                args.push_str(&value.replace('"', "\"\""));
                args.push('"');
            }
        }
        format!("={FUNCTION}({args})")
    }

    pub(crate) fn anchor_record(&self, sequence: u64) -> OwnedSpoolFormulaRecord {
        let SourceRect {
            first_row: row,
            first_col: col,
            ..
        } = self.rect;
        OwnedSpoolFormulaRecord::Ordinary {
            sequence,
            coord0: SourceCoord {
                row: row - 1,
                col: col - 1,
            },
            text: self.text(row, col),
        }
    }
}

fn is_true(value: Option<&str>) -> bool {
    matches!(value, Some("1" | "true"))
}

/// Source anchors travel through the regular formula stream in source order.
/// Create the other result cells after the stream so empty cache slots are
/// covered too, without inserting out-of-order records into shared replay.
pub(crate) fn install_members<R: EvaluationContext>(
    engine: &mut Engine<R>,
    sheet: &str,
    tables: impl IntoIterator<Item = DataTable>,
    cancel: &Option<CancelToken>,
) -> Result<(), IoError> {
    let mut tables = tables.into_iter().peekable();
    if tables.peek().is_none() {
        return Ok(());
    }
    // The anchors arrived as ordinary formula text. Their function is
    // internal, and evaluates only in a workbook a loader enabled it for.
    engine.enable_what_if_tables();
    let tables: Vec<_> = tables
        .filter(|table| table.rect.cell_count() != Some(1))
        .collect();
    if tables.is_empty() {
        return Ok(());
    }
    if engine.has_staged_formulas() {
        engine.build_graph_all()?;
    }
    let mut batch = Vec::new();
    for table in tables {
        let rect = table.rect;
        for row in rect.first_row..=rect.last_row {
            for col in rect.first_col..=rect.last_col {
                if (row, col) == (rect.first_row, rect.first_col) {
                    continue;
                }
                checkpoint(cancel)?;
                let ast = parse(table.text(row, col))
                    .map_err(|error| IoError::from_backend("xlsx-data-table", error))?;
                batch.push((row, col, ast));
                if batch.len() == 1024 {
                    engine.bulk_set_formulas(sheet, batch.drain(..))?;
                }
            }
        }
    }
    if !batch.is_empty() {
        engine.bulk_set_formulas(sheet, batch)?;
    }
    Ok(())
}
