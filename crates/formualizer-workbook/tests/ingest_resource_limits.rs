//! What a small file, or one host argument, may make a workbook allocate or
//! compute.
//!
//! Each case is a few kilobytes of input that used to cost gigabytes or
//! minutes. A case passes when the call returns a refusal and the bytes it
//! allocated on the way stay under a stated bound: this binary counts its
//! own allocations, and its tests run one at a time so the count is theirs.
#![cfg(all(feature = "xlsx-recalc", feature = "csv"))]

use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_eval::engine::{CyclePolicy, WorkbookLoadLimits};
use formualizer_workbook::backends::csv::{CsvReadLimits, CsvReadOptions};
use formualizer_workbook::{
    CsvAdapter, IoError, LoadStrategy, NativeXlsxAdapter, RangeAddress, SpreadsheetReader,
    Workbook, WorkbookConfig, WorksheetHandle, XlsxRecalculateOptions, recalculate_xlsx_bytes,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Cursor, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

const MIB: usize = 1024 * 1024;

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(bytes: usize) {
    let live = LIVE.fetch_add(bytes, Ordering::Relaxed) + bytes;
    PEAK.fetch_max(live, Ordering::Relaxed);
}

// SAFETY: every call is forwarded to `System` unchanged; the counters are
// only bookkeeping.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // A growing realloc may hold both blocks while it copies.
        grew(new_size);
        let out = unsafe { System.realloc(ptr, layout, new_size) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        out
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// Held for the whole of every test here: the allocation count is the
/// process's, so only one test may be allocating.
fn alone() -> MutexGuard<'static, ()> {
    ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Run `f` and return its result with the most bytes it had allocated at
/// once, beyond what was live when it started.
fn measured<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let out = f();
    (out, PEAK.load(Ordering::Relaxed).saturating_sub(before))
}

const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const OFFICE: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const RELS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
const TYPES: &str = "http://schemas.openxmlformats.org/package/2006/content-types";

/// A package of `sheets` (each its `<sheetData>` content), one optional
/// shared string and extra `<workbook>` children.
fn package(sheets: &[String], shared: Option<&str>, workbook_extra: &str) -> Vec<u8> {
    let mut overrides = String::new();
    let mut entries = String::new();
    let mut relationships = String::new();
    for index in 1..=sheets.len() {
        overrides.push_str(&format!(
            "<Override PartName=\"/xl/worksheets/sheet{index}.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/>"
        ));
        entries.push_str(&format!(
            "<sheet name=\"Sheet{index}\" sheetId=\"{index}\" r:id=\"rId{index}\"/>"
        ));
        relationships.push_str(&format!(
            "<Relationship Id=\"rId{index}\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet{index}.xml\"/>"
        ));
    }
    if shared.is_some() {
        overrides.push_str("<Override PartName=\"/xl/sharedStrings.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml\"/>");
        relationships.push_str(&format!(
            "<Relationship Id=\"rIdS\" Type=\"{OFFICE}/sharedStrings\" Target=\"sharedStrings.xml\"/>"
        ));
    }
    let mut parts = vec![
        (
            "[Content_Types].xml".to_owned(),
            format!(
                "<Types xmlns=\"{TYPES}\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Default Extension=\"xml\" ContentType=\"application/xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/>{overrides}</Types>"
            ),
        ),
        (
            "_rels/.rels".to_owned(),
            format!(
                "<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>"
            ),
        ),
        (
            "xl/workbook.xml".to_owned(),
            format!(
                "<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets>{entries}</sheets>{workbook_extra}</workbook>"
            ),
        ),
        (
            "xl/_rels/workbook.xml.rels".to_owned(),
            format!("<Relationships xmlns=\"{RELS}\">{relationships}</Relationships>"),
        ),
    ];
    for (index, data) in sheets.iter().enumerate() {
        parts.push((
            format!("xl/worksheets/sheet{}.xml", index + 1),
            format!("<worksheet xmlns=\"{MAIN}\"><sheetData>{data}</sheetData></worksheet>"),
        ));
    }
    if let Some(text) = shared {
        parts.push((
            "xl/sharedStrings.xml".to_owned(),
            format!(
                "<sst xmlns=\"{MAIN}\" count=\"1\" uniqueCount=\"1\"><si><t>{text}</t></si></sst>"
            ),
        ));
    }
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    for (name, body) in parts {
        zip.start_file(name, options).unwrap();
        zip.write_all(body.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

fn column_name(mut col: u32) -> String {
    let mut name = Vec::new();
    while col > 0 {
        name.push(b'A' + ((col - 1) % 26) as u8);
        col = (col - 1) / 26;
    }
    name.reverse();
    String::from_utf8(name).unwrap()
}

/// `rows x cols` cells that all refer to shared string 0, then one formula.
fn shared_string_grid(rows: u32, cols: u32) -> String {
    let mut data = String::new();
    for row in 1..=rows {
        data.push_str(&format!("<row r=\"{row}\">"));
        for col in 1..=cols {
            data.push_str(&format!(
                "<c r=\"{}{row}\" t=\"s\"><v>0</v></c>",
                column_name(col)
            ));
        }
        data.push_str("</row>");
    }
    let last = rows + 1;
    data.push_str(&format!(
        "<row r=\"{last}\"><c r=\"A{last}\"><f>LEN(A1)</f><v>0</v></c></row>"
    ));
    data
}

/// One shared string of `text_bytes`, referenced by `rows x cols` cells.
fn fan_out(text_bytes: usize, rows: u32, cols: u32) -> Vec<u8> {
    package(
        &[shared_string_grid(rows, cols)],
        Some(&"A".repeat(text_bytes)),
        "",
    )
}

fn load(bytes: Vec<u8>, config: WorkbookConfig) -> Result<Workbook, IoError> {
    Workbook::from_reader(
        NativeXlsxAdapter::open_bytes(bytes)?,
        LoadStrategy::EagerAll,
        config,
    )
}

fn text_budget(bytes: u64) -> WorkbookConfig {
    WorkbookConfig::ephemeral().with_ingest_limits(WorkbookLoadLimits {
        max_text_bytes: bytes,
        ..Default::default()
    })
}

#[track_caller]
fn assert_text_budget_refusal(result: Result<Workbook, IoError>) {
    match result {
        Err(IoError::LoadBudgetExceeded { sheet, message, .. }) => {
            assert_eq!(sheet, "Sheet1");
            assert!(message.contains("text budget"), "{message}");
        }
        Err(other) => panic!("expected a load-budget refusal, got: {other}"),
        Ok(_) => panic!("expected a load-budget refusal, but the workbook loaded"),
    }
}

#[track_caller]
fn assert_strict_text_refusal<T>(result: Result<T, IoError>) {
    match result {
        Err(IoError::Unsupported { feature, context }) => {
            assert_eq!(feature, "workbook cell text limit");
            assert_eq!(context, "Sheet1");
        }
        Err(other) => panic!("expected a cell-text refusal, got: {other}"),
        Ok(_) => panic!("expected a cell-text refusal, but the workbook was admitted"),
    }
}

// ── H4: shared strings are stored per cell ────────────────────────────────

/// The audit's 51 KB file: one 1 MB string and 20,000 references to it, 20 GB
/// of cell text. It used to abort at an 8 GB cap.
#[test]
fn loader_refuses_a_shared_string_fanned_out_across_a_sheet() {
    let _alone = alone();
    let bytes = fan_out(1_000_000, 200, 100);
    assert!(bytes.len() < 128 * 1024, "{} bytes", bytes.len());
    let (result, peak) = measured(|| load(bytes, WorkbookConfig::ephemeral()));
    assert_text_budget_refusal(result);
    assert!(peak < 1024 * MIB, "peak {} MiB", peak / MIB);
}

/// The same string down one column: more than 2 GiB in one Arrow string
/// chunk, which used to panic inside `arrow-array` (`byte array offset
/// overflow`). The loader turned the panic into an error; `recalculate` and
/// `open_preserving` did not catch it.
#[test]
fn loader_refuses_two_gib_of_text_in_one_column_without_a_panic() {
    let _alone = alone();
    let bytes = fan_out(1_000_000, 2_200, 1);
    let (result, peak) = measured(|| load(bytes, WorkbookConfig::ephemeral()));
    assert_text_budget_refusal(result);
    assert!(peak < 1024 * MIB, "peak {} MiB", peak / MIB);
}

#[test]
fn recalculate_refuses_two_gib_of_text_in_one_column_without_a_panic() {
    let _alone = alone();
    let bytes = fan_out(1_000_000, 2_200, 1);
    let (result, peak) =
        measured(|| recalculate_xlsx_bytes(&bytes, XlsxRecalculateOptions::default()));
    assert_strict_text_refusal(result);
    assert!(peak < 1024 * MIB, "peak {} MiB", peak / MIB);
}

#[test]
fn open_preserving_refuses_two_gib_of_text_in_one_column_without_a_panic() {
    let _alone = alone();
    let bytes = fan_out(1_000_000, 2_200, 1);
    let (result, peak) =
        measured(|| Workbook::open_preserving(bytes, XlsxRecalculateOptions::default()));
    assert_strict_text_refusal(result);
    assert!(peak < 1024 * MIB, "peak {} MiB", peak / MIB);
}

/// The budget is the load's, not a sheet's or a column's, and it is charged
/// for what is stored: once per referring cell.
#[test]
fn the_text_budget_is_configurable_and_covers_the_whole_workbook() {
    let _alone = alone();
    // Two sheets, each with three cells of a 100-byte shared string: 600
    // bytes of cell text from 100 bytes of string table.
    let sheet = "<row r=\"1\"><c r=\"A1\" t=\"s\"><v>0</v></c><c r=\"B1\" t=\"s\"><v>0</v></c></row><row r=\"2\"><c r=\"A2\" t=\"s\"><v>0</v></c></row>".to_owned();
    let bytes = package(&[sheet.clone(), sheet], Some(&"A".repeat(100)), "");
    let under_one_sheet = load(bytes.clone(), text_budget(300));
    let one_short = load(bytes.clone(), text_budget(599));
    let wb = load(bytes.clone(), text_budget(600)).expect("exactly at the budget loads");
    assert_eq!(
        wb.get_value("Sheet2", 2, 1),
        Some(LiteralValue::Text("A".repeat(100)))
    );
    // The first sheet alone fits 300 bytes; the second is what passes it.
    match under_one_sheet {
        Err(IoError::LoadBudgetExceeded { sheet, .. }) => assert_eq!(sheet, "Sheet2"),
        other => panic!("expected a refusal on Sheet2, got {:?}", other.err()),
    }
    assert!(matches!(one_short, Err(IoError::LoadBudgetExceeded { .. })));
    // The default leaves ordinary workbooks alone.
    assert!(load(bytes, WorkbookConfig::ephemeral()).is_ok());
}

#[test]
fn recalculate_text_budget_is_configurable_in_both_directions() {
    let _alone = alone();
    let bytes = fan_out(100, 3, 2);
    let mut options = XlsxRecalculateOptions::default();
    options.limits.max_text_bytes = 599;
    assert_strict_text_refusal(recalculate_xlsx_bytes(&bytes, options.clone()));
    options.limits.max_text_bytes = 600;
    let result = recalculate_xlsx_bytes(&bytes, options).expect("at the budget");
    assert_eq!(result.formula_cells, 1);
    // Above the ordinary default: a caller may raise the budget too.
    let mut raised = XlsxRecalculateOptions::default();
    raised.limits.max_text_bytes = 1 << 30;
    assert!(recalculate_xlsx_bytes(&bytes, raised).is_ok());
}

// ── H6: the CSV reader had no limits ──────────────────────────────────────

fn open_csv(text: String) -> Result<CsvAdapter, IoError> {
    CsvAdapter::open_bytes(text.into_bytes())
}

fn open_csv_with(text: &str, limits: CsvReadLimits) -> Result<CsvAdapter, IoError> {
    CsvAdapter::open_bytes_with_options(
        text.as_bytes().to_vec(),
        CsvReadOptions {
            limits,
            ..Default::default()
        },
    )
}

#[track_caller]
fn assert_csv_refusal<T>(result: Result<T, IoError>, needle: &str) {
    match result {
        Err(IoError::LoadBudgetExceeded {
            backend, message, ..
        }) => {
            assert_eq!(backend, "csv");
            assert!(message.contains(needle), "{message}");
        }
        Err(other) => panic!("expected a csv load-budget refusal, got: {other}"),
        Ok(_) => panic!("expected a csv load-budget refusal ({needle}), but it loaded"),
    }
}

/// The audit's 2 MB file: one row of a million fields. Each column costs the
/// engine a fixed amount, so it used to abort at an 8 GB cap.
#[test]
fn csv_rows_wider_than_the_grid_are_refused_before_anything_is_stored() {
    let _alone = alone();
    let million = vec!["1"; 1_000_000].join(",");
    assert_eq!(million.len(), 1_999_999);
    let (result, peak) = measured(|| open_csv(million));
    assert_csv_refusal(result, "column limit");
    // The input, the reader's record and its field offsets: tens of bytes
    // per field, not kilobytes per column.
    assert!(peak < 64 * MIB, "peak {} MiB", peak / MIB);

    let one_too_many = vec!["1"; 16_385].join(",");
    let (result, peak) = measured(|| open_csv(one_too_many));
    assert_csv_refusal(result, "column limit");
    assert!(peak < 4 * MIB, "peak {} KiB", peak / 1024);

    // The grid's own width is still a CSV.
    let adapter = open_csv(vec!["1"; 16_384].join(",")).unwrap();
    assert_eq!(adapter.sheet_bounds("Sheet1"), Some((1, 16_384)));
}

#[test]
fn csv_fields_longer_than_a_cell_are_refused() {
    let _alone = alone();
    let longest = "x".repeat(32_767 * 4);
    let adapter = open_csv(format!("a,{longest}\n")).unwrap();
    assert_eq!(adapter.sheet_bounds("Sheet1"), Some((1, 2)));

    let too_long = format!("a,{longest}x\n");
    let (result, peak) = measured(|| open_csv(too_long));
    assert_csv_refusal(result, "field limit");
    assert!(peak < 4 * MIB, "peak {} KiB", peak / 1024);

    // A quoted 50 MB field used to become one 50 MB cell.
    let huge = format!("\"{}\"\n", "x".repeat(50 * MIB));
    assert_csv_refusal(open_csv(huge), "field limit");
}

#[test]
fn csv_rows_past_the_grid_are_refused() {
    let _alone = alone();
    assert_csv_refusal(open_csv("1\n".repeat(1_048_577)), "rows");

    let limits = CsvReadLimits {
        max_rows: 3,
        ..Default::default()
    };
    let at = open_csv_with("1\n2\n3\n", limits.clone()).unwrap();
    assert_eq!(at.sheet_bounds("Sheet1"), Some((3, 1)));
    assert_csv_refusal(open_csv_with("1\n2\n3\n4\n", limits.clone()), "rows");
    // A header row is a row.
    let with_header = CsvAdapter::open_bytes_with_options(
        b"h\n1\n2\n3\n".to_vec(),
        CsvReadOptions {
            has_headers: true,
            limits,
            ..Default::default()
        },
    );
    assert_csv_refusal(with_header, "rows");
}

#[test]
fn csv_cell_text_and_input_limits_are_each_enforced() {
    let _alone = alone();
    let cells = CsvReadLimits {
        max_cells: 4,
        ..Default::default()
    };
    // Empty fields are not cells.
    assert!(open_csv_with("1,,2\n3,,4\n", cells.clone()).is_ok());
    assert_csv_refusal(open_csv_with("1,,2\n3,5,4\n", cells), "cells");

    let text = CsvReadLimits {
        max_text_bytes: 6,
        ..Default::default()
    };
    // Numbers are not text.
    assert!(open_csv_with("abc,123456789\ndef,1\n", text.clone()).is_ok());
    assert_csv_refusal(open_csv_with("abc,x\ndef,1\ng,2\n", text), "cell text");

    let input = "1,2\n3,4\n";
    let exact = CsvReadLimits {
        max_input_bytes: input.len() as u64,
        ..Default::default()
    };
    assert!(open_csv_with(input, exact.clone()).is_ok());
    assert_csv_refusal(open_csv_with("1,2\n3,4\n5", exact.clone()), "input");
    // Past the limit nothing more is read, whatever follows.
    let long = format!("{input}{}", "9,9\n".repeat(10_000));
    assert_csv_refusal(open_csv_with(&long, exact), "input");
}

#[test]
fn csv_defaults_match_the_grid_and_the_xlsx_loader() {
    let _alone = alone();
    let limits = CsvReadOptions::default().limits;
    assert_eq!(limits, CsvReadLimits::default());
    assert_eq!(limits.max_rows, 1_048_576);
    assert_eq!(limits.max_columns, 16_384);
    assert_eq!(limits.max_cells, 8_000_000);
    assert_eq!(limits.max_field_bytes, 131_068);
    assert_eq!(limits.max_input_bytes, 256 * 1024 * 1024);
    assert_eq!(
        limits.max_text_bytes,
        WorkbookLoadLimits::default().max_text_bytes
    );
    assert_eq!(
        limits.max_text_bytes as usize,
        formualizer_workbook::XlsxRecalculateLimits::default().max_text_bytes
    );
}

// ── M2: iterateCount is the file's ────────────────────────────────────────

fn diverging_cycle(iterate_count: &str) -> Vec<u8> {
    package(
        &["<row r=\"1\"><c r=\"A1\"><f>A1+1</f><v>0</v></c><c r=\"B1\"><f>A1*2</f><v>0</v></c></row>".to_owned()],
        None,
        &format!("<calcPr iterate=\"1\" iterateCount=\"{iterate_count}\" iterateDelta=\"0\"/>"),
    )
}

/// `iterateCount="4294967295"` with `iterateDelta="0"` and `A1: =A1+1` is 32
/// minutes of passes for a one-cell cycle. Excel's own maximum is 32,767.
#[test]
fn a_files_iterate_count_is_clamped_to_excels_maximum() {
    let _alone = alone();
    let mut wb = load(diverging_cycle("4294967295"), WorkbookConfig::ephemeral()).unwrap();
    wb.evaluate_all().expect("the clamped cycle terminates");
    assert_eq!(
        wb.engine().config.cycle.policy,
        CyclePolicy::Iterate {
            max_iterations: CyclePolicy::EXCEL_MAX_ITERATIONS,
            max_change: 0.0,
        }
    );
    assert_eq!(CyclePolicy::EXCEL_MAX_ITERATIONS, 32_767);
    // One pass per iteration, from the cached 0.
    assert_eq!(
        wb.get_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(32_767.0))
    );
    assert_eq!(
        wb.get_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(65_534.0))
    );
}

#[test]
fn recalculate_clamps_the_files_iterate_count_and_says_so() {
    let _alone = alone();
    let calculation = recalculate_xlsx_bytes(
        &diverging_cycle("4294967295"),
        XlsxRecalculateOptions::workbook(),
    )
    .expect("the clamped cycle terminates")
    .calculation
    .expect("resolved calculation");
    assert_eq!(
        calculation.cycle.policy,
        CyclePolicy::Iterate {
            max_iterations: 32_767,
            max_change: 0.0,
        }
    );
    let warning = calculation
        .warnings
        .iter()
        .find(|warning| warning.field == "iterateCount")
        .expect("the clamp is reported");
    assert!(warning.message.contains("32767"), "{}", warning.message);

    // Excel's maximum itself is in range and is not reported.
    let calculation = recalculate_xlsx_bytes(
        &diverging_cycle("32767"),
        XlsxRecalculateOptions::workbook(),
    )
    .unwrap()
    .calculation
    .unwrap();
    assert!(
        calculation.warnings.is_empty(),
        "{:?}",
        calculation.warnings
    );
}

// ── M4: read_range allocated whatever rectangle it was given ──────────────

fn whole_grid(sheet: &str) -> RangeAddress {
    RangeAddress::new(sheet, 1, 1, 1_048_576, 16_384).unwrap()
}

fn workbook_with_values() -> Workbook {
    let mut wb = Workbook::new();
    wb.add_sheet("Sheet1").unwrap();
    wb.set_value("Sheet1", 1, 1, LiteralValue::Number(1.0))
        .unwrap();
    wb.set_value("Sheet1", 2, 2, LiteralValue::Text("b2".into()))
        .unwrap();
    wb
}

/// `A1:XFD1048576` is 17,179,869,184 cells. Reading it from an empty workbook
/// used to abort at a 4 GB cap.
#[test]
fn read_range_of_the_whole_grid_is_refused_before_anything_is_allocated() {
    let _alone = alone();
    let wb = workbook_with_values();
    for sheet in ["Sheet1", "NoSuchSheet"] {
        let ((grid, tried), peak) = measured(|| {
            let address = whole_grid(sheet);
            (wb.read_range(&address), wb.try_read_range(&address))
        });
        // The infallible form answers with one error cell.
        match grid.as_slice() {
            [row] => match row.as_slice() {
                [LiteralValue::Error(error)] => assert_eq!(error.kind, ExcelErrorKind::Num),
                other => panic!("{other:?}"),
            },
            other => panic!("{} rows", other.len()),
        }
        match tried {
            Err(IoError::Engine(error)) => {
                assert_eq!(error.kind, ExcelErrorKind::Num);
                let message = error.message().unwrap_or_default();
                assert!(message.contains("1048576 x 16384"), "{message}");
            }
            other => panic!("expected #NUM!, got {:?}", other.map(|grid| grid.len())),
        }
        assert!(peak < MIB, "{sheet}: peak {peak} bytes");
    }
}

#[test]
fn read_range_within_the_budget_is_unchanged() {
    let _alone = alone();
    let wb = workbook_with_values();
    let address = RangeAddress::new("Sheet1", 1, 1, 2, 3).unwrap();
    let expected = vec![
        vec![
            LiteralValue::Number(1.0),
            LiteralValue::Empty,
            LiteralValue::Empty,
        ],
        vec![
            LiteralValue::Empty,
            LiteralValue::Text("b2".into()),
            LiteralValue::Empty,
        ],
    ];
    assert_eq!(wb.read_range(&address), expected);
    assert_eq!(wb.try_read_range(&address).unwrap(), expected);
    // A whole column is an ordinary read.
    let column = RangeAddress::new("Sheet1", 1, 1, 1_048_576, 1).unwrap();
    assert_eq!(wb.try_read_range(&column).unwrap().len(), 1_048_576);
}

/// The cap is the engine's materialized-cell budget, so it moves with it.
#[test]
fn read_range_follows_the_materialized_cell_budget() {
    let _alone = alone();
    let mut config = WorkbookConfig::ephemeral();
    config
        .eval
        .evaluation_budgets
        .scratch
        .materialized_array_cells = Some(6);
    let mut wb = Workbook::new_with_config(config);
    wb.add_sheet("Sheet1").unwrap();
    wb.set_value("Sheet1", 1, 1, LiteralValue::Number(1.0))
        .unwrap();
    let at = RangeAddress::new("Sheet1", 1, 1, 2, 3).unwrap();
    let over = RangeAddress::new("Sheet1", 1, 1, 2, 4).unwrap();
    assert_eq!(wb.try_read_range(&at).unwrap().len(), 2);
    assert!(matches!(wb.try_read_range(&over), Err(IoError::Engine(_))));
    assert_eq!(wb.read_range(&over).len(), 1);

    let handle = WorksheetHandle::new(Arc::new(RwLock::new(wb)), "Sheet1");
    assert_eq!(handle.try_read_range(&at).unwrap().len(), 2);
    assert!(matches!(
        handle.try_read_range(&over),
        Err(IoError::Engine(_))
    ));
}
