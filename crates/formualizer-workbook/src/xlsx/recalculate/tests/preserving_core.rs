//! The held recalculation state: a source opened once can be evaluated in
//! passes and materialized repeatedly, and every output equals the one-shot
//! entry point's, byte for byte.
use super::super::preserving::PreservingCore;
use super::super::{XlsxRecalculateOptions, XlsxRecalculateResult, recalculate_xlsx_bytes};
use super::dynamic_admission::{SHEET, pack, package, producer, refused};
use super::dynamic_publication::new_vertical;
use crate::PreservationState as CoreState;
use crate::{IoError, SourceCalculationCoverage};
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_eval::engine::CancelToken;
use std::io::{Cursor, Read};
use std::sync::Arc;

/// Everything a result reports besides its bytes.
fn receipt(result: &XlsxRecalculateResult) -> String {
    let mut result = result.clone();
    result.bytes.clear();
    format!("{result:?}")
}
/// Two outputs of one core: everything is equal.
fn assert_same(actual: &XlsxRecalculateResult, expected: &XlsxRecalculateResult, case: &str) {
    assert!(
        actual.bytes == expected.bytes,
        "{case}: output bytes differ"
    );
    assert_eq!(receipt(actual), receipt(expected), "{case}");
}
/// A core's output against a separate one-shot run: everything is equal but
/// the system-clock instant, which each run samples for itself and which the
/// core reports as pinned.
fn assert_matches_one_shot(
    core: &PreservingCore<'_>,
    one_shot: &XlsxRecalculateResult,
    case: &str,
) -> XlsxRecalculateResult {
    let actual = core.materialize().unwrap();
    assert_eq!(actual.clock_now_utc, core.pinned_clock_utc(), "{case}");
    let mut expected = one_shot.clone();
    expected.clock_now_utc = actual.clock_now_utc;
    assert_same(&actual, &expected, case);
    actual
}
fn sheet_xml(bytes: &[u8]) -> String {
    let mut z = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
    let mut s = String::new();
    z.by_name(SHEET).unwrap().read_to_string(&mut s).unwrap();
    s
}
fn rows(rows: &str) -> Vec<u8> {
    pack(&package("A1:D3", rows, ""))
}
/// An unknown function with a dependent: under the workbook profile both
/// caches are invalidated and the workbook is flagged for a full recalculation.
fn coverage_gap() -> Vec<u8> {
    rows(
        "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\"><f>SOME_MISSING_FN(A1)</f><v>99</v></c><c r=\"C1\"><f>B1+1</f><v>99</v></c><c r=\"D1\"><f>A1*3</f><v>99</v></c></row>",
    )
}
/// Sources that between them take every publication path: a spill grown in
/// existing metadata, a new spill that adds the metadata part with its
/// relationship and content type, scalar caches only, a calculation gap that
/// rewrites `xl/workbook.xml`, and a source whose caches are already current.
fn sources() -> Vec<(&'static str, Vec<u8>, XlsxRecalculateOptions)> {
    let scalar = rows(
        "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\"><f>A1*2</f><v>99</v></c><c r=\"C1\"><f>B1&amp;\"x\"</f><v>99</v></c></row>",
    );
    let current = recalculate_xlsx_bytes(&scalar, Default::default())
        .unwrap()
        .bytes;
    vec![
        ("grown spill", pack(&producer()), Default::default()),
        ("added metadata", pack(&new_vertical()), Default::default()),
        ("scalar", scalar, Default::default()),
        (
            "coverage gap",
            coverage_gap(),
            XlsxRecalculateOptions::workbook(),
        ),
        ("current caches", current, Default::default()),
    ]
}

#[test]
fn materializing_twice_gives_identical_bytes_and_receipts() {
    for (case, bytes, options) in sources() {
        let one_shot = recalculate_xlsx_bytes(&bytes, options.clone()).unwrap();
        let source = bytes.clone();
        let mut core = PreservingCore::open_borrowed(&bytes, options).unwrap();
        core.recalculate().unwrap();
        let worksheets: Vec<Vec<u8>> = core.worksheets().iter().map(|data| data.to_vec()).collect();
        assert!(!worksheets.is_empty(), "{case}");
        let first = assert_matches_one_shot(&core, &one_shot, case);
        let second = core.materialize().unwrap();
        assert_same(&second, &first, case);
        // Publication read the source; it rewrote none of it.
        assert!(bytes == source, "{case}: source bytes changed");
        assert!(
            core.worksheets()
                .iter()
                .copied()
                .eq(worksheets.iter().map(Vec::as_slice)),
            "{case}: worksheet source changed"
        );
        assert_eq!((core.state(), core.pass()), (CoreState::Clean, 1), "{case}");
    }
}

#[test]
fn every_publication_path_is_exercised() {
    let outputs: Vec<_> = sources()
        .into_iter()
        .map(|(case, bytes, options)| {
            let out = recalculate_xlsx_bytes(&bytes, options).unwrap();
            (case, out.bytes != bytes, out)
        })
        .collect();
    let names = |bytes: &[u8]| {
        let z = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
        z.file_names()
            .map(|n| n.unwrap().into_owned())
            .collect::<Vec<_>>()
    };
    for (case, changed, out) in &outputs {
        match *case {
            "added metadata" => {
                assert!(names(&out.bytes).contains(&"xl/metadata.xml".to_owned()));
            }
            "coverage gap" => {
                assert_eq!(out.coverage, SourceCalculationCoverage::Partial);
                assert!(out.calculation_flags_changed && out.caches_invalidated > 0);
            }
            "current caches" => assert!(!changed, "an exact no-op returns the source bytes"),
            _ => assert!(*changed && out.cache_cells_changed > 0, "{case}"),
        }
    }
}

#[test]
fn shared_source_matches_the_one_shot() {
    for (case, bytes, options) in sources() {
        let one_shot = recalculate_xlsx_bytes(&bytes, options.clone()).unwrap();
        let mut core = PreservingCore::open_shared(Arc::from(bytes.as_slice()), options).unwrap();
        // The core owns its bytes: the caller's buffer can go.
        drop(bytes);
        core.recalculate().unwrap();
        let first = assert_matches_one_shot(&core, &one_shot, case);
        assert_same(&core.materialize().unwrap(), &first, case);
    }
}

#[test]
fn a_source_without_formulas_or_tables_is_its_own_output() {
    let bytes = rows("<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\" t=\"s\"><v>0</v></c></row>");
    let one_shot = recalculate_xlsx_bytes(&bytes, Default::default()).unwrap();
    assert!(one_shot.bytes == bytes);
    let mut core =
        PreservingCore::open_shared(Arc::from(bytes.as_slice()), Default::default()).unwrap();
    // Nothing was ingested, so there is no engine and nothing to wait for.
    assert!(core.engine().is_none() && core.engine_mut().is_none());
    let before = core.materialize().unwrap();
    core.recalculate().unwrap();
    assert_eq!((core.state(), core.pass()), (CoreState::Clean, 1));
    assert_eq!(core.last_eval_elapsed(), None);
    let after = assert_matches_one_shot(&core, &one_shot, "after a pass");
    assert_same(&before, &after, "before a pass");
}

#[test]
fn a_second_pass_republishes_the_same_output() {
    let bytes = pack(&producer());
    let one_shot = recalculate_xlsx_bytes(&bytes, Default::default()).unwrap();
    let mut core = PreservingCore::open_borrowed(&bytes, Default::default()).unwrap();
    assert_eq!((core.state(), core.pass()), (CoreState::Ingested, 0));
    refused(core.materialize(), "without a completed recalculation pass");
    core.recalculate().unwrap();
    assert!(core.last_eval_elapsed().is_some());
    let engine = core.engine().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 9, 3),
        Some(LiteralValue::Number(15.0))
    );
    core.recalculate().unwrap();
    assert_eq!((core.state(), core.pass()), (CoreState::Clean, 2));
    assert_matches_one_shot(&core, &one_shot, "second pass");
}

#[test]
fn handing_out_the_engine_withholds_output_until_the_next_pass() {
    let bytes = pack(&producer());
    let mut core = PreservingCore::open_borrowed(&bytes, Default::default()).unwrap();
    // Before any pass there is nothing to withdraw.
    assert!(core.engine_mut().is_some());
    assert_eq!(core.state(), CoreState::Ingested);
    core.recalculate().unwrap();
    let first = core.materialize().unwrap();
    assert!(core.engine_mut().is_some());
    assert_eq!(core.state(), CoreState::Dirty);
    refused(core.materialize(), "without a completed recalculation pass");
    core.recalculate().unwrap();
    assert_eq!(core.state(), CoreState::Clean);
    assert_same(&core.materialize().unwrap(), &first, "after the next pass");
}

#[test]
fn a_failed_pass_publishes_nothing_and_a_later_pass_can_succeed() {
    let bytes = pack(&producer());
    let token = CancelToken::new();
    let options = XlsxRecalculateOptions {
        cancel: Some(token.clone()),
        ..Default::default()
    };
    let mut core = PreservingCore::open_borrowed(&bytes, options).unwrap();
    token.cancel();
    match core.recalculate() {
        Err(IoError::Engine(e)) => assert_eq!(e.kind, ExcelErrorKind::Cancelled),
        other => panic!("expected cancellation, got {other:?}"),
    }
    // Nothing was completed: the core is where it was, and says so.
    assert_eq!((core.state(), core.pass()), (CoreState::Ingested, 0));
    refused(core.materialize(), "without a completed recalculation pass");
    // The token stays cancelled, so the same pass fails the same way.
    assert!(core.recalculate().is_err());
    assert_eq!((core.state(), core.pass()), (CoreState::Ingested, 0));
}

#[test]
fn a_pass_that_fails_after_a_clean_one_withholds_output_until_one_succeeds() {
    let bytes = pack(&producer());
    let token = CancelToken::new();
    let options = XlsxRecalculateOptions {
        cancel: Some(token.clone()),
        ..Default::default()
    };
    let one_shot = recalculate_xlsx_bytes(&bytes, Default::default()).unwrap();
    let mut core = PreservingCore::open_borrowed(&bytes, options).unwrap();
    core.recalculate().unwrap();
    token.cancel();
    assert!(core.recalculate().is_err());
    assert_eq!((core.state(), core.pass()), (CoreState::Dirty, 1));
    refused(core.materialize(), "without a completed recalculation pass");
    // Nothing is published under a cancelled token; the engine is intact.
    assert_eq!(
        core.engine().unwrap().get_cell_value("Sheet1", 9, 3),
        Some(LiteralValue::Number(15.0))
    );
    assert_eq!(one_shot.formula_cells, 3);
}

#[test]
fn a_later_pass_keeps_an_earlier_pass_gaps() {
    // The engine reports an unavailable operation once, in the pass that
    // evaluated it. A second pass re-evaluates nothing here: without the
    // first pass's evidence it would see complete coverage and publish the
    // stale results the first pass withheld.
    let bytes = coverage_gap();
    for options in [
        XlsxRecalculateOptions::workbook(),
        XlsxRecalculateOptions::default(),
    ] {
        let one_shot = recalculate_xlsx_bytes(&bytes, options.clone()).unwrap();
        assert_eq!(one_shot.coverage, SourceCalculationCoverage::Partial);
        let mut core = PreservingCore::open_borrowed(&bytes, options).unwrap();
        for pass in 1..=3 {
            core.recalculate().unwrap();
            assert_eq!((core.state(), core.pass()), (CoreState::Clean, pass));
            let out = assert_matches_one_shot(&core, &one_shot, "a later pass");
            assert_eq!(
                out.coverage,
                SourceCalculationCoverage::Partial,
                "pass {pass}"
            );
        }
    }
}

#[test]
fn deterministic_mode_pins_its_fixed_timestamp() {
    use chrono::TimeZone;
    let timestamp = chrono::Utc.with_ymd_and_hms(2024, 5, 6, 7, 8, 9).unwrap();
    let mut options = XlsxRecalculateOptions::default();
    options.eval_config.deterministic_mode = formualizer_eval::engine::DeterministicMode::Enabled {
        timestamp_utc: timestamp,
        timezone: formualizer_eval::timezone::TimeZoneSpec::Utc,
    };
    let bytes = pack(&producer());
    let mut core = PreservingCore::open_borrowed(&bytes, options).unwrap();
    assert_eq!(core.pinned_clock_utc(), Some(timestamp));
    core.recalculate().unwrap();
    assert_eq!(core.materialize().unwrap().clock_now_utc, Some(timestamp));
}

#[cfg(feature = "system-clock")]
#[test]
fn every_pass_observes_the_instant_pinned_at_open() {
    use chrono::TimeZone;
    let bytes = rows(
        "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\"><f>NOW()</f><v>1</v></c><c r=\"C1\"><f>B1+A1</f><v>1</v></c></row>",
    );
    let mut options = XlsxRecalculateOptions::default();
    options.eval_config.deterministic_mode =
        formualizer_eval::engine::DeterministicMode::Disabled {
            timezone: formualizer_eval::timezone::TimeZoneSpec::Utc,
        };
    let before = chrono::SubsecRound::trunc_subsecs(chrono::Utc::now(), 0);
    let mut core = PreservingCore::open_borrowed(&bytes, options).unwrap();
    let pinned = core.pinned_clock_utc().expect("one system-clock sample");
    assert!(before <= pinned && pinned <= chrono::Utc::now());
    // Move the pinned instant away from the wall clock: a pass that sampled
    // the system clock again would compute a serial a quarter century later.
    let instant = chrono::Utc.with_ymd_and_hms(2001, 2, 3, 4, 5, 6).unwrap();
    core.set_pinned_clock_utc(instant);
    let serial = 36_925.0 + (4.0 * 3600.0 + 5.0 * 60.0 + 6.0) / 86_400.0;
    let now =
        |core: &PreservingCore<'_>| match core.engine().unwrap().get_cell_value("Sheet1", 1, 2) {
            Some(LiteralValue::Number(n)) => n,
            other => panic!("NOW() gave {other:?}"),
        };
    core.recalculate().unwrap();
    assert!((now(&core) - serial).abs() < 1e-6, "{}", now(&core));
    let first = core.materialize().unwrap();
    assert_eq!(first.clock_now_utc, Some(instant));
    // NOW() is volatile: the second pass evaluates it again, at the same instant.
    core.recalculate().unwrap();
    assert_eq!(core.pass(), 2);
    assert!((now(&core) - serial).abs() < 1e-6, "{}", now(&core));
    assert_same(&core.materialize().unwrap(), &first, "second pass");
    assert!(
        sheet_xml(&first.bytes).contains("<f>NOW()</f><v>36925.17"),
        "{}",
        sheet_xml(&first.bytes)
    );
}
