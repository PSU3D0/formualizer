#![cfg(feature = "xlsx-recalc")]
mod support {
    pub mod source_xlsx;
}
use formualizer_workbook::{XlsxRecalculateOptions, recalculate_xlsx_bytes};
use support::source_xlsx::*;
fn source(formula: &str, hidden: &str) -> Vec<u8> {
    pack(&without_metadata(package(
        "A1:D3",
        &format!(
            "<row r=\"1\"><c r=\"A1\"><v>2</v></c><c r=\"B1\"><f>{}</f><v>99</v></c><c r=\"C1\"><f>B1*2</f><v>99</v></c><c r=\"D1\"><f>C1+1</f><v>99</v></c></row><row r=\"2\"{hidden}><c r=\"A2\"><v>3</v></c></row><row r=\"3\"><c r=\"A3\"><v>4</v></c></row>",
            quick_xml::escape::escape(formula)
        ),
        "",
    )))
}
#[test]
fn volatile_results_and_chains_are_one_current_evaluation() {
    for (formula, expected) in [
        ("SUM(OFFSET(A1,0,0,2,1))", Some(5.0)),
        ("INDIRECT(\"A1\")", Some(2.0)),
        ("SUBTOTAL(9,A1:A2)", Some(5.0)),
        ("SUBTOTAL(109,A1:A2)", Some(5.0)),
        ("AGGREGATE(9,0,A1:A2)", Some(5.0)),
        ("RAND()", None),
    ] {
        let out = recalculate_xlsx_bytes(&source(formula, ""), Default::default()).unwrap();
        let sheet = parse_sheet(&sheet_xml(&out.bytes));
        let b: f64 = sheet.cell("B1").v.as_ref().unwrap().parse().unwrap();
        if let Some(expected) = expected {
            assert_eq!(b, expected, "{formula}");
        } else {
            assert!((0.0..1.0).contains(&b));
        }
        let c: f64 = sheet.cell("C1").v.as_ref().unwrap().parse().unwrap();
        let d: f64 = sheet.cell("D1").v.as_ref().unwrap().parse().unwrap();
        assert_eq!(c, b * 2.0);
        assert_eq!(d, c + 1.0);
        assert_eq!(out.summary.evaluated, 3);
    }
}
#[test]
fn now_and_today_use_the_request_clock_sample() {
    use formualizer_common::{DateSystem, LiteralValue};
    for formula in ["NOW()", "TODAY()"] {
        let before = chrono::Utc::now().naive_utc();
        let mut options = XlsxRecalculateOptions::default();
        options.eval_config.deterministic_mode =
            formualizer_eval::engine::DeterministicMode::Enabled {
                timestamp_utc: before.and_utc(),
                timezone: formualizer_eval::timezone::TimeZoneSpec::Utc,
            };
        let out = recalculate_xlsx_bytes(&source(formula, ""), options).unwrap();
        let after = chrono::Utc::now().naive_utc();
        let serial = |t: chrono::NaiveDateTime| {
            if formula == "TODAY()" {
                LiteralValue::Date(t.date())
            } else {
                LiteralValue::DateTime(t)
            }
            .as_serial_number_for(DateSystem::Excel1900)
            .unwrap()
        };
        let sheet = parse_sheet(&sheet_xml(&out.bytes));
        let b: f64 = sheet.cell("B1").v.as_ref().unwrap().parse().unwrap();
        assert!(
            b >= serial(before) - 1.0 / 86400.0 && b <= serial(after) + 1.0 / 86400.0,
            "{formula}: {b}"
        );
        assert_eq!(
            sheet.cell("C1").v.as_ref().unwrap().parse::<f64>().unwrap(),
            b * 2.0
        );
    }
}
#[test]
fn hidden_rows_are_hydrated_as_manual_visibility_for_subtotal_and_aggregate() {
    // Row 1: A1=2, Row 2 (hidden="1"): A2=3, Row 3: A3=4.
    // Manually hidden row 2 is included by SUBTOTAL(9) & AGGREGATE(9,0),
    // and excluded by SUBTOTAL(109) & AGGREGATE(9,1/5/7).
    for (formula, expected) in [
        ("SUBTOTAL(9,A1:A2)", "5"),
        ("SUBTOTAL(109,A1:A2)", "2"),
        ("AGGREGATE(9,0,A1:A2)", "5"),
        ("AGGREGATE(9,1,A1:A2)", "2"),
        ("AGGREGATE(9,5,A1:A2)", "2"),
        ("SUBTOTAL(109,A3:A3)", "4"),
    ] {
        let out = recalculate_xlsx_bytes(&source(formula, " hidden=\"1\""), Default::default())
            .unwrap_or_else(|e| panic!("{formula}: {e}"));
        assert_eq!(
            parse_sheet(&sheet_xml(&out.bytes)).cell("B1").v.as_deref(),
            Some(expected),
            "{formula}"
        );
    }
}

#[cfg(not(feature = "system-clock"))]
#[test]
fn portable_date_time_formulas_refuse_the_epoch_fallback() {
    for formula in ["TODAY()", "NOW()", "IF(TRUE,NOW(),0)"] {
        let err = recalculate_xlsx_bytes(&source(formula, ""), Default::default())
            .unwrap_err()
            .to_string();
        assert!(err.contains("wall clock") && err.contains("B1"), "{err}");
    }
    let out = recalculate_xlsx_bytes(&source("\"TODAY()\"", ""), Default::default()).unwrap();
    assert_eq!(
        parse_sheet(&sheet_xml(&out.bytes)).cell("B1").v.as_deref(),
        Some("TODAY()")
    );
    let p = edit(
        without_metadata(package(
            "A1",
            "<row r=\"1\"><c r=\"A1\"><f>ClockValue</f><v>99</v></c></row>",
            "",
        )),
        "xl/workbook.xml",
        "</workbook>",
        "<definedNames><definedName name=\"ClockValue\">TODAY()</definedName></definedNames></workbook>",
    );
    let err = recalculate_xlsx_bytes(&pack(&p), Default::default())
        .unwrap_err()
        .to_string();
    assert!(err.contains("wall clock"), "{err}");
}

#[test]
fn active_filters_without_hidden_row_flags_are_not_guessed() {
    let filter = "<autoFilter ref=\"A1:A3\"><filterColumn colId=\"0\"><filters><filter val=\"3\"/></filters></filterColumn></autoFilter>";
    let filtered = |formula: &str| {
        let bytes = source(formula, "");
        let p = edit(
            unpack(&bytes),
            "xl/worksheets/sheet1.xml",
            "</worksheet>",
            &format!("{filter}</worksheet>"),
        );
        pack(&p)
    };
    for formula in ["SUBTOTAL(9,A1:A2)", "AGGREGATE(9,0,A1:A3)"] {
        assert!(
            recalculate_xlsx_bytes(&filtered(formula), Default::default()).is_err(),
            "{formula}"
        );
    }
    for (formula, value) in [("SUM(A1:A2)", "5"), ("SUBTOTAL(109,A1:A1)", "2")] {
        let out = recalculate_xlsx_bytes(&filtered(formula), Default::default()).unwrap();
        assert_eq!(
            parse_sheet(&sheet_xml(&out.bytes)).cell("B1").v.as_deref(),
            Some(value)
        );
    }
}

#[test]
fn active_filters_with_absolute_and_mixed_refs_are_enforced_and_preserved() {
    for reference in ["$A$1:$A$3", "$A1:A$3", "A$1:$A3"] {
        let filter = format!(
            "<autoFilter ref=\"{reference}\"><filterColumn colId=\"0\"><filters><filter val=\"3\"/></filters></filterColumn></autoFilter>"
        );
        let filtered = |formula: &str| {
            let bytes = source(formula, "");
            let p = edit(
                unpack(&bytes),
                "xl/worksheets/sheet1.xml",
                "</worksheet>",
                &format!("{filter}</worksheet>"),
            );
            pack(&p)
        };
        for formula in ["SUBTOTAL(9,A1:A2)", "AGGREGATE(9,0,A1:A3)"] {
            assert!(
                recalculate_xlsx_bytes(&filtered(formula), Default::default()).is_err(),
                "{reference} / {formula}"
            );
        }
        for (formula, value) in [("SUM(A1:A2)", "5"), ("SUBTOTAL(109,A1:A1)", "2")] {
            let out = recalculate_xlsx_bytes(&filtered(formula), Default::default()).unwrap();
            let xml = sheet_xml(&out.bytes);
            assert_eq!(
                parse_sheet(&xml).cell("B1").v.as_deref(),
                Some(value),
                "{reference} / {formula}"
            );
            assert!(xml.contains(&filter), "{reference}: missing autoFilter");
        }
    }
}

/// A1:A5 = 1..5 with `row_attrs` and the reducer in C1.
fn visibility(formula_text: &str, rows: &[(u32, &str)], pre: &str, names: &str) -> Vec<u8> {
    let mut cells: Vec<_> = (1..=5)
        .map(|r| num(&format!("A{r}"), f64::from(r)))
        .collect();
    cells.push(formula("C1", formula_text));
    let mut ws = Ws::new("Sheet1", cells).pre(pre);
    for (row, attrs) in rows {
        ws = ws.row_attr(*row, attrs);
    }
    book(&[ws], names)
}
fn refused(bytes: &[u8], context: &str) {
    match recalculate_xlsx_bytes(bytes, Default::default()) {
        Err(formualizer_workbook::IoError::Unsupported { .. }) => {}
        Err(other) => panic!("{context}: expected Unsupported, got {other:?}"),
        Ok(out) => panic!(
            "{context}: expected Unsupported, published C1={:?}",
            value_at(&out.bytes, 1, "C1")
        ),
    }
}
fn published(bytes: &[u8], context: &str) -> Option<String> {
    let out = recalculate_xlsx_bytes(bytes, Default::default())
        .unwrap_or_else(|e| panic!("{context}: {e}"));
    value_at(&out.bytes, 1, "C1")
}
#[test]
fn reducer_spans_through_range_operators_and_bindings_are_proven_or_refused() {
    // Collapsed outline rows (without explicit `hidden="1"`) remain unprovable
    // and exercise the visibility guard's static-span and binding checks.
    let unprovable = [(3, "outlineLevel=\"1\""), (4, "collapsed=\"1\"")];
    for formula in [
        "SUBTOTAL(109,INDEX(A1:A1,1):A5)",
        "SUBTOTAL(109,A1:INDEX(A5:A5,1))",
        "SUBTOTAL(109,Sheet1!A1:Sheet1!A5)",
        "SUBTOTAL(109,A1:A2:A5)",
        "SUBTOTAL(109,(A1,A5))",
        "SUBTOTAL(109,A1:A5 A2:A4)",
        "SUBTOTAL(109,A1:IF(TRUE,A5))",
        "AGGREGATE(9,5,A1:INDEX(A:A,5))",
    ] {
        refused(&visibility(formula, &unprovable, "", ""), formula);
    }
    refused(
        &visibility(
            "LET(r,A1:A5,SUBTOTAL(109,r))",
            &unprovable,
            "",
            "<definedName name=\"r\">Sheet1!$A$5</definedName>",
        ),
        "LET shadowing a workbook name",
    );
    for formula in [
        "LET(r,A4:A5,SUBTOTAL(109,r))",
        "LAMBDA(x,SUBTOTAL(109,x))(A4:A5)",
    ] {
        refused(&visibility(formula, &unprovable, "", ""), formula);
    }
    // Static same-sheet spans that avoid the unprovable row stay admitted.
    for formula in [
        "SUBTOTAL(109,Sheet1!A4:Sheet1!A5)",
        "SUBTOTAL(109,A4:A4:A5)",
    ] {
        assert_eq!(
            published(&visibility(formula, &unprovable, "", ""), formula).as_deref(),
            Some("9"),
            "{formula}"
        );
    }
}
#[test]
fn zero_height_and_collapsed_outline_rows_count_as_hidden() {
    let listed = [
        (1, "ht=\"15\" customHeight=\"1\""),
        (2, "ht=\"15\" customHeight=\"1\""),
        (4, "ht=\"15\" customHeight=\"1\""),
        (5, "ht=\"15\" customHeight=\"1\""),
    ];
    let zero_height = "<sheetFormatPr defaultRowHeight=\"15\" zeroHeight=\"1\"/>";
    for formula in ["SUBTOTAL(109,A1:A5)", "SUBTOTAL(109,A4:A5)"] {
        refused(&visibility(formula, &listed, zero_height, ""), formula);
    }
    // Explicit row `ht="0"` hydrates as manual hidden row: excluded by 109 (1+2+4+5=12),
    // included by 9 (1+2+3+4+5=15).
    let ht0 = [(3, "ht=\"0\" customHeight=\"1\"")];
    assert_eq!(
        published(&visibility("SUBTOTAL(109,A1:A5)", &ht0, "", ""), "ht=0 109").as_deref(),
        Some("12")
    );
    assert_eq!(
        published(&visibility("SUBTOTAL(9,A1:A5)", &ht0, "", ""), "ht=0 9").as_deref(),
        Some("15")
    );
    assert_eq!(
        published(
            &visibility("SUBTOTAL(109,A4:A5)", &ht0, "", ""),
            "ht=0 disjoint"
        )
        .as_deref(),
        Some("9")
    );
    let collapsed = [(3, "outlineLevel=\"1\""), (4, "collapsed=\"1\"")];
    refused(
        &visibility("SUBTOTAL(109,A1:A5)", &collapsed, "", ""),
        "collapsed outline",
    );
    assert_eq!(
        published(
            &visibility("SUBTOTAL(109,A4:A5)", &collapsed, "", ""),
            "outline disjoint"
        )
        .as_deref(),
        Some("9")
    );
    // An expanded outline (no collapsed row) hides nothing.
    let expanded = [(3, "outlineLevel=\"1\"")];
    assert_eq!(
        published(
            &visibility("SUBTOTAL(109,A1:A5)", &expanded, "", ""),
            "expanded outline"
        )
        .as_deref(),
        Some("15")
    );
}

fn clock_options(
    timestamp_utc: chrono::DateTime<chrono::Utc>,
    timezone: formualizer_eval::timezone::TimeZoneSpec,
) -> XlsxRecalculateOptions {
    let mut options = XlsxRecalculateOptions::default();
    options.eval_config.deterministic_mode = formualizer_eval::engine::DeterministicMode::Enabled {
        timestamp_utc,
        timezone,
    };
    options
}

#[test]
fn clock_now_utc_reports_the_instant_today_and_now_observed() {
    use formualizer_common::{DateSystem, LiteralValue};
    use formualizer_eval::timezone::TimeZoneSpec;
    let fixed = chrono::DateTime::parse_from_rfc3339("2026-03-01T23:30:00Z")
        .unwrap()
        .to_utc();
    let out = recalculate_xlsx_bytes(
        &source("NOW()", ""),
        clock_options(fixed, TimeZoneSpec::FixedOffsetSeconds(3600)),
    )
    .unwrap();
    assert_eq!(out.clock_now_utc, Some(fixed));
    let b: f64 = parse_sheet(&sheet_xml(&out.bytes))
        .cell("B1")
        .v
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    let local = chrono::NaiveDate::from_ymd_opt(2026, 3, 2)
        .unwrap()
        .and_hms_opt(0, 30, 0)
        .unwrap();
    assert_eq!(
        b,
        LiteralValue::DateTime(local)
            .as_serial_number_for(DateSystem::Excel1900)
            .unwrap()
    );
    // A fixed-zone system clock reports its single whole-second sample.
    #[cfg(feature = "system-clock")]
    {
        let mut options = XlsxRecalculateOptions::default();
        options.eval_config.deterministic_mode =
            formualizer_eval::engine::DeterministicMode::Disabled {
                timezone: TimeZoneSpec::FixedOffsetSeconds(-5 * 3600),
            };
        let out = recalculate_xlsx_bytes(&source("NOW()", ""), options).unwrap();
        let now = out.clock_now_utc.expect("system clock sample");
        assert_eq!(now.timestamp_subsec_nanos(), 0);
        let local = now
            .with_timezone(&chrono::FixedOffset::west_opt(5 * 3600).unwrap())
            .naive_local();
        let b: f64 = parse_sheet(&sheet_xml(&out.bytes))
            .cell("B1")
            .v
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            b,
            LiteralValue::DateTime(local)
                .as_serial_number_for(DateSystem::Excel1900)
                .unwrap()
        );
    }
}

#[test]
fn deterministic_mode_with_local_timezone_is_rejected_not_ignored() {
    let error = recalculate_xlsx_bytes(
        &source("NOW()", ""),
        clock_options(
            chrono::DateTime::UNIX_EPOCH,
            formualizer_eval::timezone::TimeZoneSpec::Local,
        ),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("Local"), "{error}");
}

#[cfg(not(feature = "system-clock"))]
#[test]
fn portable_fixed_clock_admits_today_and_now() {
    let fixed = chrono::DateTime::parse_from_rfc3339("2026-03-01T23:30:00Z")
        .unwrap()
        .to_utc();
    for formula in ["TODAY()", "NOW()"] {
        let out = recalculate_xlsx_bytes(
            &source(formula, ""),
            clock_options(fixed, formualizer_eval::timezone::TimeZoneSpec::Utc),
        )
        .unwrap();
        assert_eq!(out.clock_now_utc, Some(fixed));
    }
    let out = recalculate_xlsx_bytes(&source("1+1", ""), Default::default()).unwrap();
    assert_eq!(out.clock_now_utc, None);
}
