//! Indexing rows for cell edits on a source-preserving workbook: the first
//! edit scans the worksheet once, and an edit in a block of rows not indexed
//! yet scans that block alone. However the edits are spread, the bytes
//! scanned stay within a small multiple of the worksheet, and the index is
//! the one a single scan of the whole worksheet builds.
use super::super::{XlsxRecalculateOptions, sheet};
use super::dynamic_admission::{MAIN, SHEET, pack, package};
use crate::{Workbook, XlsxCellContent, XlsxCellEdit};
use formualizer_common::LiteralValue;

const BLOCKS: u32 = 10;
const BLOCK: u32 = sheet::RowWindow::BLOCK;

fn scanned<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = sheet::WINDOW_SCAN_BYTES.with(|n| n.get());
    let out = f();
    (out, sheet::WINDOW_SCAN_BYTES.with(|n| n.get()) - before)
}
fn open(bytes: &[u8]) -> Workbook {
    Workbook::open_preserving(bytes.to_vec(), XlsxRecalculateOptions::default()).unwrap()
}
fn saved(wb: &mut Workbook) -> Vec<u8> {
    wb.evaluate_all().unwrap();
    wb.to_preserved_xlsx_bytes().unwrap().bytes
}
/// One package and the length of its worksheet part.
fn book(worksheet: String) -> (Vec<u8>, usize) {
    let mut parts = package("A1", "", "");
    let len = worksheet.len();
    parts.insert(SHEET.into(), worksheet);
    (pack(&parts), len)
}
/// Ten blocks of addressed rows, three cells each, and one formula.
fn addressed() -> (Vec<u8>, usize) {
    let rows: String = (1..=BLOCKS * BLOCK)
        .map(|r| {
            let formula = if r == 1 {
                "<c r=\"D1\"><f>SUM(A1:A9)</f><v>0</v></c>"
            } else {
                ""
            };
            format!(
                "<row r=\"{r}\"><c r=\"A{r}\"><v>{r}</v></c><c r=\"B{r}\" t=\"str\"><v>b</v></c><c r=\"C{r}\"><v>3</v></c>{formula}</row>"
            )
        })
        .collect();
    book(format!(
        "<worksheet xmlns=\"{MAIN}\"><dimension ref=\"A1:D{}\"/><sheetData>{rows}</sheetData></worksheet>",
        BLOCKS * BLOCK
    ))
}
/// The same grid in a prefixed namespace, with no row or cell written with
/// its address, a gap of rows before each block and a row that rebinds the
/// default namespace.
fn unaddressed() -> (Vec<u8>, usize) {
    let rows: String = (0..BLOCKS)
        .map(|block| {
            let first = block * BLOCK + 3;
            let body: String = (0..BLOCK - 10)
                .map(|i| {
                    if i == 0 {
                        format!("<x:row r=\"{first}\" xmlns=\"urn:other\"><x:c><x:v>1</x:v></x:c><x:c r=\"C{first}\"><x:v>3</x:v></x:c></x:row>")
                    } else {
                        "<x:row><x:c><x:v>1</x:v></x:c><x:c t=\"str\"><x:v>b</x:v></x:c><x:c><x:v>3</x:v></x:c></x:row>".to_owned()
                    }
                })
                .collect();
            body
        })
        .collect();
    book(format!(
        "<x:worksheet xmlns:x=\"{MAIN}\"><x:sheetPr/><x:sheetData>{rows}</x:sheetData></x:worksheet>"
    ))
}
/// One edit of an existing cell, one of a missing cell and one in a missing
/// row (where the block has one), in every block.
fn targets() -> Vec<(u32, u32, LiteralValue)> {
    (0..BLOCKS)
        .flat_map(|block| {
            let base = block * BLOCK;
            [
                (base + 5, 2, LiteralValue::Text(format!("edited {block}"))),
                (base + 700, 6, LiteralValue::Number(f64::from(block))),
                (base + BLOCK, 1, LiteralValue::Number(0.5)),
                (base + 1, 3, LiteralValue::Boolean(true)),
            ]
        })
        .collect()
}
/// The output of a workbook edited through one batch: one scan of the
/// worksheet indexes every row the edits are on.
fn batch_output(source: &[u8]) -> Vec<u8> {
    let mut wb = open(source);
    let edits: Vec<XlsxCellEdit> = targets()
        .into_iter()
        .map(|(row, col, value)| XlsxCellEdit {
            sheet: "Sheet1".into(),
            row,
            col,
            content: match value {
                LiteralValue::Text(text) => XlsxCellContent::Text(text),
                LiteralValue::Number(n) => XlsxCellContent::Number(n),
                LiteralValue::Boolean(b) => XlsxCellContent::Boolean(b),
                other => panic!("{other:?}"),
            },
        })
        .collect();
    wb.apply_preserving_edits(&edits).unwrap();
    saved(&mut wb)
}

#[test]
fn scattered_single_edits_scan_each_block_once() {
    for (case, (source, sheet_len)) in [("addressed", addressed()), ("unaddressed", unaddressed())]
    {
        let expected = batch_output(&source);
        // One `set_value` per cell, in ten blocks of rows.
        let mut wb = open(&source);
        let ((), bytes) = scanned(|| {
            for (row, col, value) in targets() {
                wb.set_value("Sheet1", row, col, value).unwrap();
            }
        });
        // The worksheet once, then each block once inside its start tags.
        assert!(
            bytes >= sheet_len && bytes <= 3 * sheet_len,
            "{case}: scanned {bytes} bytes for a {sheet_len}-byte worksheet"
        );
        assert!(saved(&mut wb) == expected, "{case}: single edits");
        // Edits in blocks already indexed scan nothing.
        let ((), again) = scanned(|| {
            for block in 0..BLOCKS {
                wb.set_value("Sheet1", block * BLOCK + 9, 2, LiteralValue::Number(1.0))
                    .unwrap();
            }
        });
        assert_eq!(again, 0, "{case}");

        // The same cells inside one action, one write at a time: how a
        // SheetPort session writes its inputs.
        let mut wb = open(&source);
        let ((), bytes) = scanned(|| {
            wb.action("write_inputs", |action| {
                for (row, col, value) in targets() {
                    action.set_value("Sheet1", row, col, value)?;
                }
                Ok(())
            })
            .unwrap();
        });
        assert!(
            bytes >= sheet_len && bytes <= 3 * sheet_len,
            "{case}: an action scanned {bytes} bytes for a {sheet_len}-byte worksheet"
        );
        assert!(saved(&mut wb) == expected, "{case}: action");
    }
}
