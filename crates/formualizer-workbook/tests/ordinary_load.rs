#![cfg(feature = "xlsx-recalc")]
use formualizer_eval::engine::ingest::EngineLoadStream;
use formualizer_workbook::{
    CancelToken, NativeXlsxAdapter, SpreadsheetReader, Workbook, XlsxLoadLimits,
    XlsxRecalculateLimits,
};
use std::{
    collections::BTreeMap,
    io::{Cursor, Read, Write},
};
use zip::{CompressionMethod, ZipArchive, ZipWriter, write::SimpleFileOptions};

const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const OFFICE: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const RELS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
const SHEET: &str = "xl/worksheets/sheet1.xml";
const LINK: &str = "xl/externalLinks/externalLink1.xml";
fn parts(external: bool) -> BTreeMap<String, String> {
    let mut p = BTreeMap::from([
        (
            "_rels/.rels".into(),
            format!(
                "<Relationships xmlns=\"{RELS}\"><Relationship Id=\"r\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>"
            ),
        ),
        (
            "xl/workbook.xml".into(),
            format!(
                "<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets><sheet name=\"Sheet1\" sheetId=\"1\" r:id=\"s\"/></sheets>{}</workbook>",
                if external {
                    "<externalReferences><externalReference r:id=\"e\"/></externalReferences>"
                } else {
                    ""
                }
            ),
        ),
        (
            "xl/_rels/workbook.xml.rels".into(),
            format!(
                "<Relationships xmlns=\"{RELS}\"><Relationship Id=\"s\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/>{}</Relationships>",
                if external {
                    format!(
                        "<Relationship Id=\"e\" Type=\"{OFFICE}/externalLink\" Target=\"externalLinks/externalLink1.xml\"/>"
                    )
                } else {
                    String::new()
                }
            ),
        ),
        (
            SHEET.into(),
            format!(
                "<worksheet xmlns=\"{MAIN}\"><sheetData><row r=\"1\"><c r=\"A1\"><f>{}</f><v>7</v></c></row></sheetData></worksheet>",
                if external { "[1]Data!A1" } else { "1+6" }
            ),
        ),
    ]);
    if external {
        p.insert("[Content_Types].xml".into(), format!("<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Override PartName=\"/{LINK}\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.externalLink+xml\"/></Types>"));
        p.insert(LINK.into(), format!("<externalLink xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><externalBook r:id=\"r\"><sheetNames><sheetName val=\"Data\"/></sheetNames><sheetDataSet><sheetData sheetId=\"0\"><row r=\"1\"><cell r=\"A1\"><v>7</v></cell></row></sheetData></sheetDataSet></externalBook></externalLink>"));
    }
    p
}
fn pack(p: &BTreeMap<String, String>, method: CompressionMethod) -> Vec<u8> {
    let mut z = ZipWriter::new(Cursor::new(Vec::new()));
    for (name, text) in p {
        z.start_file(
            name,
            SimpleFileOptions::default().compression_method(method),
        )
        .unwrap();
        z.write_all(text.as_bytes()).unwrap();
    }
    z.finish().unwrap().into_inner()
}
fn damage(bytes: &mut [u8], name: &str, size: bool) {
    let mut z = ZipArchive::new(Cursor::new(&*bytes)).unwrap();
    let file = z.by_name(name).unwrap();
    let local = file.header_start() as usize;
    let crc = file.crc32();
    let declared = file.size() as u32;
    drop(file);
    drop(z);
    let central = bytes
        .windows(4)
        .enumerate()
        .find(|(i, w)| {
            *w == b"PK\x01\x02" && bytes.get(i + 46..i + 46 + name.len()) == Some(name.as_bytes())
        })
        .unwrap()
        .0;
    if size {
        bytes[local + 22..local + 26].copy_from_slice(&(declared + 1).to_le_bytes());
        bytes[central + 24..central + 28].copy_from_slice(&(declared + 1).to_le_bytes());
    } else {
        bytes[local + 14..local + 18].copy_from_slice(&(crc ^ 1).to_le_bytes());
        bytes[central + 16..central + 20].copy_from_slice(&(crc ^ 1).to_le_bytes());
    }
}

#[test]
fn unused_corruption_and_huge_output_are_not_consumed() {
    let mut p = parts(false);
    p.insert(
        "xl/embeddings/unused.bin".into(),
        "x".repeat(2 * 1024 * 1024),
    );
    for corrupt in [false, true] {
        let mut bytes = pack(&p, CompressionMethod::Deflated);
        if corrupt {
            damage(&mut bytes, "xl/embeddings/unused.bin", false);
        }
        for aggregate in [4096, 4 * 1024 * 1024] {
            let limits = XlsxLoadLimits {
                max_part_bytes: 4096,
                max_expanded_bytes: aggregate,
                ..Default::default()
            };
            let mut a = NativeXlsxAdapter::open_bytes_with_limits(bytes.clone(), limits).unwrap();
            assert!(a.read_sheet("Sheet1").is_ok());
        }
    }
}
#[test]
fn selected_strings_and_styles_integrity_failures_are_not_skipped() {
    let mut p = parts(false);
    let relations = p.get_mut("xl/_rels/workbook.xml.rels").unwrap();
    *relations = relations.replace("</Relationships>", &format!("<Relationship Id=\"strings\" Type=\"{OFFICE}/sharedStrings\" Target=\"sharedStrings.xml\"/><Relationship Id=\"styles\" Type=\"{OFFICE}/styles\" Target=\"styles.xml\"/></Relationships>"));
    p.insert(
        "xl/sharedStrings.xml".into(),
        format!("<sst xmlns=\"{MAIN}\"><si><t>x</t></si></sst>"),
    );
    p.insert(
        "xl/styles.xml".into(),
        format!("<styleSheet xmlns=\"{MAIN}\"/>"),
    );
    for target in ["xl/sharedStrings.xml", "xl/styles.xml"] {
        for method in [CompressionMethod::Stored, CompressionMethod::Deflated] {
            let mut bytes = pack(&p, method);
            damage(&mut bytes, target, false);
            assert!(
                NativeXlsxAdapter::open_bytes(bytes).is_err(),
                "{target} {method:?}"
            );
        }
    }
}
#[test]
fn selected_crc_and_wrong_size_are_refused_for_both_methods() {
    for method in [CompressionMethod::Stored, CompressionMethod::Deflated] {
        for size in [false, true] {
            let mut bytes = pack(&parts(false), method);
            damage(&mut bytes, SHEET, size);
            assert!(
                NativeXlsxAdapter::open_bytes(bytes).is_err(),
                "{method:?} size={size}"
            );
        }
    }
}
#[test]
fn limits_are_applied_before_reader_access_and_at_current_position() {
    let bytes = pack(&parts(false), CompressionMethod::Stored);
    let limits = XlsxLoadLimits {
        max_input_bytes: bytes.len(),
        ..Default::default()
    };
    let mut prefixed = b"prefix".to_vec();
    prefixed.extend_from_slice(&bytes);
    let mut cursor = Cursor::new(prefixed);
    cursor.set_position(6);
    assert!(NativeXlsxAdapter::open_reader_with_limits(Box::new(cursor), limits.clone()).is_ok());
    assert!(
        NativeXlsxAdapter::open_bytes_with_limits(
            bytes.clone(),
            XlsxLoadLimits {
                max_input_bytes: bytes.len() - 1,
                ..limits
            }
        )
        .is_err()
    );
    struct NoRead;
    impl Read for NoRead {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            panic!("invalid config read input")
        }
    }
    assert!(
        NativeXlsxAdapter::open_reader_with_limits(
            Box::new(NoRead),
            XlsxLoadLimits {
                max_part_bytes: usize::MAX,
                ..Default::default()
            }
        )
        .is_err()
    );
    let cancel = CancelToken::new();
    cancel.cancel();
    assert!(
        NativeXlsxAdapter::open_bytes_cancellable_with_limits(bytes, cancel, Default::default())
            .is_err()
    );
}
#[test]
fn aggregate_is_actual_and_exact_boundaries_work() {
    let p = parts(false);
    let consumed: usize = p.values().map(String::len).sum();
    let bytes = pack(&p, CompressionMethod::Deflated);
    for (limit, accepted) in [
        (0, false),
        (consumed - 1, false),
        (consumed, true),
        (consumed + 1, true),
    ] {
        assert_eq!(
            NativeXlsxAdapter::open_bytes_with_limits(
                bytes.clone(),
                XlsxLoadLimits {
                    max_expanded_bytes: limit,
                    ..Default::default()
                }
            )
            .is_ok(),
            accepted,
            "{limit}"
        );
    }
}
#[test]
fn external_safety_failures_survive_retry_and_second_ingestion() {
    for method in [CompressionMethod::Stored, CompressionMethod::Deflated] {
        for size in [false, true] {
            let mut bytes = pack(&parts(true), method);
            damage(&mut bytes, LINK, size);
            let full = NativeXlsxAdapter::open_bytes(bytes.clone()).unwrap();
            assert!(
                Workbook::from_reader(
                    full,
                    formualizer_workbook::LoadStrategy::EagerAll,
                    formualizer_workbook::WorkbookConfig::ephemeral()
                )
                .is_err()
            );
            let mut adapter = NativeXlsxAdapter::open_bytes(bytes).unwrap();
            assert!(adapter.cached_external_link_values().is_none());
            assert!(adapter.cached_external_link_values().is_none());
            assert!(
                adapter
                    .stream_into_engine(Workbook::new().engine_mut())
                    .is_err()
            );
            assert!(
                adapter
                    .stream_into_engine(Workbook::new().engine_mut())
                    .is_err()
            );
            assert!(adapter.read_sheet("Sheet1").is_err());
        }
    }
}
#[test]
fn external_budget_includes_real_metadata_rereads_and_is_memoized() {
    let p = parts(true);
    let opening: usize = [
        "_rels/.rels",
        "xl/_rels/workbook.xml.rels",
        "xl/workbook.xml",
        SHEET,
    ]
    .iter()
    .map(|n| p[*n].len())
    .sum();
    let lazy: usize = [
        "xl/_rels/workbook.xml.rels",
        "xl/workbook.xml",
        "[Content_Types].xml",
        LINK,
    ]
    .iter()
    .map(|n| p[*n].len())
    .sum();
    let bytes = pack(&p, CompressionMethod::Deflated);
    for (limit, accepted) in [
        (opening, false),
        (opening + lazy - 1, false),
        (opening + lazy, true),
    ] {
        let mut adapter = NativeXlsxAdapter::open_bytes_with_limits(
            bytes.clone(),
            XlsxLoadLimits {
                max_expanded_bytes: limit,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            adapter.cached_external_link_values().is_some(),
            accepted,
            "{limit}"
        );
        assert_eq!(
            adapter.cached_external_link_values().is_some(),
            accepted,
            "memoization/retry {limit}"
        );
        assert_eq!(
            adapter
                .stream_into_engine(Workbook::new().engine_mut())
                .is_ok(),
            accepted
        );
        assert_eq!(
            adapter
                .stream_into_engine(Workbook::new().engine_mut())
                .is_ok(),
            accepted
        );
    }
}
#[test]
fn semantic_invalid_cache_is_still_best_effort() {
    for body in [
        "<invalid/>",
        &format!("<externalLink xmlns=\"{MAIN}\"><ddeLink/></externalLink>"),
    ] {
        let mut p = parts(true);
        p.insert(LINK.into(), body.into());
        let mut adapter =
            NativeXlsxAdapter::open_bytes(pack(&p, CompressionMethod::Stored)).unwrap();
        assert!(adapter.cached_external_link_values().is_some());
        assert!(
            adapter
                .stream_into_engine(Workbook::new().engine_mut())
                .is_ok()
        );
    }
}
#[test]
fn external_depth_part_and_cancellation_failures_are_terminal() {
    let p = parts(true);
    let bytes = pack(&p, CompressionMethod::Deflated);
    let mut adapter = NativeXlsxAdapter::open_bytes_with_limits(
        bytes.clone(),
        XlsxLoadLimits {
            max_xml_depth: 5,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(adapter.cached_external_link_values().is_none());
    assert!(
        adapter
            .stream_into_engine(Workbook::new().engine_mut())
            .is_err()
    );
    let cancel = CancelToken::new();
    let mut adapter = NativeXlsxAdapter::open_bytes_cancellable_with_limits(
        bytes,
        cancel.clone(),
        Default::default(),
    )
    .unwrap();
    cancel.cancel();
    assert!(adapter.cached_external_link_values().is_none());
    assert!(adapter.cached_external_link_values().is_none());
    assert!(
        adapter
            .stream_into_engine(Workbook::new().engine_mut())
            .is_err()
    );
    let mut p = p;
    p.get_mut(LINK).unwrap().push_str(&" ".repeat(4096));
    let mut adapter = NativeXlsxAdapter::open_bytes_with_limits(
        pack(&p, CompressionMethod::Deflated),
        XlsxLoadLimits {
            max_part_bytes: 1024,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(adapter.cached_external_link_values().is_none());
    assert!(
        adapter
            .stream_into_engine(Workbook::new().engine_mut())
            .is_err()
    );
}
#[test]
fn external_unsupported_targets_and_absent_descriptions_remain_semantic() {
    for target in ["../escape.xml", "https://example.invalid/cache.xml"] {
        let mut p = parts(true);
        p.insert(
            "xl/_rels/workbook.xml.rels".into(),
            p["xl/_rels/workbook.xml.rels"].replace("externalLinks/externalLink1.xml", target),
        );
        let mut adapter =
            NativeXlsxAdapter::open_bytes(pack(&p, CompressionMethod::Deflated)).unwrap();
        assert!(adapter.cached_external_link_values().is_some());
        assert!(
            adapter
                .stream_into_engine(Workbook::new().engine_mut())
                .is_ok()
        );
    }
    let mut p = parts(true);
    p.remove(LINK);
    let mut adapter = NativeXlsxAdapter::open_bytes(pack(&p, CompressionMethod::Deflated)).unwrap();
    assert!(adapter.cached_external_link_values().is_some());
    assert!(
        adapter
            .stream_into_engine(Workbook::new().engine_mut())
            .is_ok()
    );
}
#[test]
fn external_does_not_sum_unused_expansion() {
    let mut p = parts(true);
    p.insert("unused.xml".into(), "x".repeat(1024 * 1024));
    let mut adapter = NativeXlsxAdapter::open_bytes_with_limits(
        pack(&p, CompressionMethod::Deflated),
        XlsxLoadLimits {
            max_expanded_bytes: 8192,
            max_part_bytes: 4096,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(adapter.cached_external_link_values().is_some());
    assert!(
        adapter
            .stream_into_engine(Workbook::new().engine_mut())
            .is_ok()
    );
}
#[test]
fn repeated_worksheet_targets_charge_each_actual_read() {
    let mut p = parts(false);
    let workbook = p.get_mut("xl/workbook.xml").unwrap();
    *workbook = workbook.replace(
        "</sheets>",
        "<sheet name=\"Second\" sheetId=\"2\" r:id=\"s\"/></sheets>",
    );
    let actual: usize = p.values().map(String::len).sum::<usize>() + p[SHEET].len();
    let bytes = pack(&p, CompressionMethod::Deflated);
    for (limit, accepted) in [(actual - 1, false), (actual, true)] {
        assert_eq!(
            NativeXlsxAdapter::open_bytes_with_limits(
                bytes.clone(),
                XlsxLoadLimits {
                    max_expanded_bytes: limit,
                    ..Default::default()
                }
            )
            .is_ok(),
            accepted
        );
    }
}
#[test]
fn explicit_path_limits_and_retained_source_apply_to_both_aliases() {
    use formualizer_workbook::{CalamineAdapter, XlsxPathSource};
    let bytes = pack(&parts(true), CompressionMethod::Deflated);
    for source in [XlsxPathSource::SharedFile, XlsxPathSource::DirectMmap] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.xlsx");
        std::fs::write(&path, &bytes).unwrap();
        let low = XlsxLoadLimits {
            max_input_bytes: bytes.len() - 1,
            ..Default::default()
        };
        assert!(
            NativeXlsxAdapter::open_path_with_source_and_limits(&path, source, low.clone())
                .is_err()
        );
        assert!(CalamineAdapter::open_path_with_source_and_limits(&path, source, low).is_err());
        let limits = XlsxLoadLimits {
            max_input_bytes: bytes.len(),
            ..Default::default()
        };
        let mut a =
            NativeXlsxAdapter::open_path_with_source_and_limits(&path, source, limits).unwrap();
        std::fs::rename(&path, dir.path().join("retained.xlsx")).unwrap();
        std::fs::write(&path, b"replacement").unwrap();
        assert!(a.cached_external_link_values().is_some());
        assert!(a.read_sheet("Sheet1").is_ok());
    }
}
#[test]
fn bounds_resource_failure_is_terminal_for_all_reads() {
    let mut p = parts(false);
    p.get_mut("xl/workbook.xml").unwrap().clone_from(&format!(
        "<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets><sheet name=\"Sheet1\" sheetId=\"1\" r:id=\"s\"/><sheet name=\"Good\" sheetId=\"2\" r:id=\"good\"/></sheets></workbook>"
    ));
    p.get_mut("xl/_rels/workbook.xml.rels").unwrap().clone_from(&format!(
        "<Relationships xmlns=\"{RELS}\"><Relationship Id=\"s\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/><Relationship Id=\"good\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/good.xml\"/></Relationships>"
    ));
    p.insert(SHEET.into(), format!(
        "<worksheet xmlns=\"{MAIN}\"><sheetData><row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>too deep</t></is></c></row></sheetData></worksheet>"
    ));
    p.insert("xl/worksheets/good.xml".into(), format!(
        "<worksheet xmlns=\"{MAIN}\"><sheetData><row r=\"1\"><c r=\"A1\"><v>7</v></c></row></sheetData></worksheet>"
    ));
    let bytes = pack(&p, CompressionMethod::Deflated);
    let mut adapter = NativeXlsxAdapter::open_bytes_with_limits(
        bytes,
        XlsxLoadLimits {
            max_xml_depth: 5,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(adapter.sheet_bounds("Good"), Some((1, 1)));
    assert!(adapter.sheet_bounds("Sheet1").is_none());
    assert!(
        adapter.sheet_bounds("Good").is_none(),
        "cached bounds cannot escape terminal failure"
    );
    assert!(adapter.read_sheet("Good").is_err());
    assert!(adapter.read_cell("Good", 1, 1).is_err());
    assert!(adapter.read_range("Good", (1, 1), (1, 1)).is_err());
    assert!(
        adapter
            .stream_into_engine(Workbook::new().engine_mut())
            .is_err()
    );
}

#[test]
fn bounds_are_unavailable_after_external_safety_failure() {
    let p = parts(true);
    let opening: usize = [
        "_rels/.rels",
        "xl/_rels/workbook.xml.rels",
        "xl/workbook.xml",
        SHEET,
    ]
    .iter()
    .map(|name| p[*name].len())
    .sum();
    for corruption in [false, true] {
        let mut bytes = pack(&p, CompressionMethod::Deflated);
        let mut limits = XlsxLoadLimits::default();
        if corruption {
            damage(&mut bytes, LINK, false);
        } else {
            limits.max_expanded_bytes = opening;
        }
        let mut adapter = NativeXlsxAdapter::open_bytes_with_limits(bytes, limits).unwrap();
        assert!(adapter.cached_external_link_values().is_none());
        assert!(
            adapter.sheet_bounds("Sheet1").is_none(),
            "terminal external failure cannot permit bounds: corrupt={corruption}"
        );
        assert!(adapter.read_sheet("Sheet1").is_err());
    }
}

#[test]
fn ordinary_defaults_are_independent_of_recalculation() {
    let strict = XlsxRecalculateLimits::default();
    let limits = XlsxLoadLimits::default();
    assert_eq!(limits.max_input_bytes, 133_169_152);
    assert_eq!(limits.max_entries, 10_000);
    assert_eq!(limits.max_expanded_bytes, 256 * 1024 * 1024);
    assert_eq!(limits.max_part_bytes, 128 * 1024 * 1024);
    assert_eq!(limits.max_xml_depth, 128);
    assert_eq!(strict.max_input_bytes, 64 * 1024 * 1024);
    assert!(NativeXlsxAdapter::open_bytes_with_limits(Vec::new(), limits).is_err());
}

/// Excel's save shape for `=SEQUENCE(A1)` in `C1` with `A1 = 5`: an XLDAPR
/// anchor (`cm`, `t="array"`, `ref`) followed by plain cached spill children.
fn saved_spill_parts(metadata: bool) -> BTreeMap<String, String> {
    let mut p = parts(false);
    let meta_rel =
        format!("<Relationship Id=\"m\" Type=\"{OFFICE}/sheetMetadata\" Target=\"metadata.xml\"/>");
    p.insert(
        "xl/_rels/workbook.xml.rels".into(),
        format!(
            "<Relationships xmlns=\"{RELS}\"><Relationship Id=\"s\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/>{}</Relationships>",
            if metadata { meta_rel.as_str() } else { "" }
        ),
    );
    if metadata {
        p.insert("xl/metadata.xml".into(), format!(
            "<metadata xmlns=\"{MAIN}\" xmlns:xda=\"http://schemas.microsoft.com/office/spreadsheetml/2017/dynamicarray\"><metadataTypes count=\"1\"><metadataType name=\"XLDAPR\" minSupportedVersion=\"120000\" copy=\"1\" pasteAll=\"1\" pasteValues=\"1\" merge=\"1\" splitFirst=\"1\" rowColShift=\"1\" clearFormats=\"1\" clearComments=\"1\" assign=\"1\" coerce=\"1\" cellMeta=\"1\"/></metadataTypes><futureMetadata name=\"XLDAPR\" count=\"1\"><bk><extLst><ext uri=\"{{bdbb8cdc-fa1e-496e-a857-3c3f30c029c3}}\"><xda:dynamicArrayProperties fDynamic=\"1\" fCollapsed=\"0\"/></ext></extLst></bk></futureMetadata><cellMetadata count=\"1\"><bk><rc t=\"1\" v=\"0\"/></bk></cellMetadata></metadata>"
        ));
    }
    let children: String = (2..=5)
        .map(|r| format!("<row r=\"{r}\"><c r=\"C{r}\"><v>{r}</v></c></row>"))
        .collect();
    p.insert(
        SHEET.into(),
        format!(
            "<worksheet xmlns=\"{MAIN}\"><sheetData><row r=\"1\"><c r=\"A1\"><v>5</v></c><c r=\"C1\" cm=\"1\"><f t=\"array\" ref=\"C1:C5\">_xlfn.SEQUENCE(A1)</f><v>1</v></c><c r=\"H1\"><f>SUM(_xlfn.ANCHORARRAY(C1))</f><v>15</v></c></row>{children}<row r=\"7\"><c r=\"C7\"><v>70</v></c></row></sheetData></worksheet>"
        ),
    );
    p
}

#[test]
fn saved_dynamic_array_children_do_not_block_the_recalculated_spill() {
    use formualizer_common::LiteralValue::{Empty, Number};
    let bytes = pack(&saved_spill_parts(true), CompressionMethod::Deflated);
    let mut wb = Workbook::from_reader(
        NativeXlsxAdapter::open_bytes(bytes.clone()).unwrap(),
        formualizer_workbook::LoadStrategy::EagerAll,
        formualizer_workbook::WorkbookConfig::ephemeral(),
    )
    .unwrap();
    let column = |wb: &Workbook| -> Vec<_> {
        (1..=8)
            .map(|r| wb.get_value("Sheet1", r, 3).unwrap_or(Empty))
            .collect()
    };
    wb.evaluate_all().unwrap();
    let n = |v: &[f64]| v.iter().map(|x| Number(*x)).collect::<Vec<_>>();
    let mut expected = n(&[1.0, 2.0, 3.0, 4.0, 5.0]);
    expected.extend([Empty, Number(70.0), Empty]);
    assert_eq!(column(&wb), expected);
    assert_eq!(wb.get_value("Sheet1", 1, 8), Some(Number(15.0)));
    // The spill follows its input: no stale saved children survive a shrink.
    wb.set_value("Sheet1", 1, 1, Number(3.0)).unwrap();
    wb.evaluate_all().unwrap();
    let mut expected = n(&[1.0, 2.0, 3.0]);
    expected.extend([Empty, Empty, Empty, Number(70.0), Empty]);
    assert_eq!(column(&wb), expected);
    assert_eq!(wb.get_value("Sheet1", 1, 8), Some(Number(6.0)));
    // Growth past the saved extent is blocked only by real user content.
    wb.set_value("Sheet1", 1, 1, Number(6.0)).unwrap();
    wb.evaluate_all().unwrap();
    let mut expected = n(&[1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
    expected.extend([Number(70.0), Empty]);
    assert_eq!(column(&wb), expected);
    wb.set_value("Sheet1", 1, 1, Number(8.0)).unwrap();
    wb.evaluate_all().unwrap();
    assert!(matches!(
        wb.get_value("Sheet1", 1, 3),
        Some(formualizer_common::LiteralValue::Error(e))
            if e.kind == formualizer_common::ExcelErrorKind::Spill
    ));

    // The generic reader surface still reports the saved cached children.
    let mut adapter = NativeXlsxAdapter::open_bytes(bytes).unwrap();
    let sheet = adapter.read_sheet("Sheet1").unwrap();
    assert_eq!(sheet.cells[&(3, 3)].value, Some(Number(3.0)));
}

#[test]
fn array_cells_without_dynamic_metadata_keep_their_saved_values() {
    // Without an XLDAPR declaration nothing proves C2:C5 are generated, so
    // they stay user content and the anchor reports #SPILL!, as before.
    let bytes = pack(&saved_spill_parts(false), CompressionMethod::Deflated);
    let mut wb = Workbook::from_reader(
        NativeXlsxAdapter::open_bytes(bytes).unwrap(),
        formualizer_workbook::LoadStrategy::EagerAll,
        formualizer_workbook::WorkbookConfig::ephemeral(),
    )
    .unwrap();
    wb.evaluate_all().unwrap();
    assert_eq!(
        wb.get_value("Sheet1", 2, 3),
        Some(formualizer_common::LiteralValue::Number(2.0))
    );
}

#[test]
fn cell_filename_reports_only_a_path_the_host_supplies() {
    use formualizer_common::{ExcelErrorKind, LiteralValue};
    let mut p = parts(false);
    p.insert(
        SHEET.into(),
        format!(
            "<worksheet xmlns=\"{MAIN}\"><sheetData><row r=\"1\"><c r=\"A1\"><f>CELL(\"filename\")</f></c><c r=\"B1\"><f>CELL(\"filename\",A1)</f></c></row><row r=\"2\"><c r=\"A2\"><f t=\"shared\" ref=\"A2:A3\" si=\"0\">CELL(\"filename\",B2)</f></c></row><row r=\"3\"><c r=\"A3\"><f t=\"shared\" si=\"0\"/></c></row></sheetData></worksheet>"
        ),
    );
    let bytes = pack(&p, CompressionMethod::Deflated);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("Book One.xlsx");
    std::fs::write(&path, &bytes).unwrap();
    let load = |adapter| {
        let mut wb = Workbook::from_reader(
            adapter,
            formualizer_workbook::LoadStrategy::EagerAll,
            formualizer_workbook::WorkbookConfig::ephemeral(),
        )
        .unwrap();
        wb.evaluate_all().unwrap();
        wb
    };
    let cells = |wb: &Workbook| {
        [(1, 1), (1, 2), (2, 1), (3, 1)].map(|(row, col)| wb.get_value("Sheet1", row, col))
    };
    // Neither a file nor bytes say anything the results may disclose.
    for mut wb in [
        load(NativeXlsxAdapter::open_path(&path).unwrap()),
        load(NativeXlsxAdapter::open_bytes(bytes).unwrap()),
    ] {
        for value in cells(&wb) {
            assert!(
                matches!(&value, Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Value),
                "{value:?}"
            );
        }
        wb.set_workbook_path(Some("reports/2026/Book One.xlsx".into()));
        wb.evaluate_all().unwrap();
        let expected = Some(LiteralValue::Text(
            "reports/2026/[Book One.xlsx]Sheet1".into(),
        ));
        assert_eq!(cells(&wb), [(); 4].map(|()| expected.clone()));
    }
}

fn linked_workbook_parts(
    sheets: &[(&str, &str)],
    defined_names: &str,
    link_cells: &str,
) -> BTreeMap<String, String> {
    let mut sheet_xml = String::new();
    let mut rels_xml = String::new();
    let mut p = BTreeMap::from([
        (
            "_rels/.rels".into(),
            format!(
                "<Relationships xmlns=\"{RELS}\"><Relationship Id=\"r\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>"
            ),
        ),
        (
            "[Content_Types].xml".into(),
            format!(
                "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Override PartName=\"/{LINK}\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.externalLink+xml\"/></Types>"
            ),
        ),
        (
            LINK.into(),
            format!(
                "<externalLink xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><externalBook r:id=\"r\"><sheetNames><sheetName val=\"Data\"/></sheetNames><sheetDataSet><sheetData sheetId=\"0\">{link_cells}</sheetData></sheetDataSet></externalBook></externalLink>"
            ),
        ),
    ]);
    for (idx, (name, body)) in sheets.iter().enumerate() {
        let n = idx + 1;
        sheet_xml.push_str(&format!(
            "<sheet name=\"{name}\" sheetId=\"{n}\" r:id=\"s{n}\"/>"
        ));
        rels_xml.push_str(&format!(
            "<Relationship Id=\"s{n}\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet{n}.xml\"/>"
        ));
        p.insert(
            format!("xl/worksheets/sheet{n}.xml"),
            format!("<worksheet xmlns=\"{MAIN}\"><sheetData>{body}</sheetData></worksheet>"),
        );
    }
    let names_xml = if defined_names.is_empty() {
        String::new()
    } else {
        format!("<definedNames>{defined_names}</definedNames>")
    };
    p.insert(
        "xl/workbook.xml".into(),
        format!(
            "<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets>{sheet_xml}</sheets><externalReferences><externalReference r:id=\"e\"/></externalReferences>{names_xml}</workbook>"
        ),
    );
    p.insert(
        "xl/_rels/workbook.xml.rels".into(),
        format!(
            "<Relationships xmlns=\"{RELS}\">{rels_xml}<Relationship Id=\"e\" Type=\"{OFFICE}/externalLink\" Target=\"externalLinks/externalLink1.xml\"/></Relationships>"
        ),
    );
    p
}

fn load_and_eval_ordinary(bytes: Vec<u8>) -> Workbook {
    let mut wb = Workbook::from_reader(
        NativeXlsxAdapter::open_bytes(bytes).unwrap(),
        formualizer_workbook::LoadStrategy::EagerAll,
        formualizer_workbook::WorkbookConfig::ephemeral(),
    )
    .unwrap();
    wb.evaluate_all().unwrap();
    wb
}

fn is_ref_error(value: Option<formualizer_common::LiteralValue>) -> bool {
    matches!(
        value,
        Some(formualizer_common::LiteralValue::Error(e))
            if e.kind == formualizer_common::ExcelErrorKind::Ref
    )
}

#[test]
fn ordinary_linked_empty_refused_names_evaluates_and_preserves_local_shadowing() {
    use formualizer_common::LiteralValue::Number;
    let p = linked_workbook_parts(
        &[
            (
                "Sheet1",
                concat!(
                    "<row r=\"1\"><c r=\"A1\"><f>[1]Data!A1+LocalVal</f></c><c r=\"B1\"><v>10</v></c><c r=\"C1\"><v>30</v></c></row>",
                    "<row r=\"2\"><c r=\"A2\"><f>SafeExt</f></c></row>",
                ),
            ),
            (
                "Other",
                concat!(
                    "<row r=\"1\"><c r=\"A1\"><f>LocalVal</f></c><c r=\"B1\"><v>20</v></c></row>",
                    "<row r=\"2\"><c r=\"A2\"><f>SafeExt+[1]Data!B1</f></c></row>",
                ),
            ),
        ],
        concat!(
            "<definedName name=\"LocalVal\">Sheet1!$B$1</definedName>",
            "<definedName name=\"LocalVal\" localSheetId=\"1\">Other!$B$1</definedName>",
            "<definedName name=\"SafeExt\">[1]Data!$A$1</definedName>",
            "<definedName name=\"SafeExt\" localSheetId=\"0\">Sheet1!$C$1</definedName>",
        ),
        "<row r=\"1\"><cell r=\"A1\"><v>7</v></cell><cell r=\"B1\"><v>11</v></cell></row>",
    );
    let wb = load_and_eval_ordinary(pack(&p, CompressionMethod::Deflated));
    assert_eq!(wb.get_value("Sheet1", 1, 1), Some(Number(17.0)));
    assert_eq!(wb.get_value("Sheet1", 2, 1), Some(Number(30.0)));
    assert_eq!(wb.get_value("Other", 1, 1), Some(Number(20.0)));
    assert_eq!(wb.get_value("Other", 2, 1), Some(Number(18.0)));
}

#[test]
fn ordinary_linked_empty_refused_names_preserves_terminal_safety_and_cancel() {
    // External range area overflow sets `safety_error` inside `serve` while
    // `refused_names` stays empty; the empty-refused-names fast path must still
    // surface the terminal error and poison the adapter budget.
    let area_overflow = linked_workbook_parts(
        &[(
            "Sheet1",
            "<row r=\"1\"><c r=\"A1\"><f>SUM([1]Data!$A$1:$AZ$1048576)</f></c></row>",
        )],
        "",
        "<row r=\"1\"><cell r=\"A1\"><v>7</v></cell></row>",
    );
    let bytes = pack(&area_overflow, CompressionMethod::Deflated);
    assert!(
        Workbook::from_reader(
            NativeXlsxAdapter::open_bytes(bytes.clone()).unwrap(),
            formualizer_workbook::LoadStrategy::EagerAll,
            formualizer_workbook::WorkbookConfig::ephemeral(),
        )
        .is_err()
    );
    let mut adapter = NativeXlsxAdapter::open_bytes(bytes).unwrap();
    assert!(adapter.cached_external_link_values().is_none());
    assert!(adapter.read_sheet("Sheet1").is_err());

    // Cancellation on a linked workbook with empty `refused_names` remains
    // terminal through the public Workbook entry path.
    let ok_linked = linked_workbook_parts(
        &[(
            "Sheet1",
            "<row r=\"1\"><c r=\"A1\"><f>[1]Data!A1</f></c></row>",
        )],
        "<definedName name=\"LocalVal\">10</definedName>",
        "<row r=\"1\"><cell r=\"A1\"><v>7</v></cell></row>",
    );
    let ok_bytes = pack(&ok_linked, CompressionMethod::Deflated);
    let cancel = CancelToken::new();
    let adapter = NativeXlsxAdapter::open_bytes_cancellable_with_limits(
        ok_bytes,
        cancel.clone(),
        Default::default(),
    )
    .unwrap();
    cancel.cancel();
    assert!(
        Workbook::from_reader(
            adapter,
            formualizer_workbook::LoadStrategy::EagerAll,
            formualizer_workbook::WorkbookConfig::ephemeral(),
        )
        .is_err()
    );
}

#[test]
fn ordinary_linked_refused_names_reject_direct_transitive_and_shadowed_main_semantics() {
    use formualizer_common::LiteralValue::Number;
    // Wrapping refused-name reads in `IFERROR(..., 99)` distinguishes cell-level
    // refusal in the second formula pass (`#REF!`) from mere `#REF!` name
    // masking (which `IFERROR` would catch and turn into `99`).
    let p = linked_workbook_parts(
        &[
            (
                "Sheet1",
                concat!(
                    "<row r=\"1\"><c r=\"A1\"><f>[1]Data!A1</f></c><c r=\"B1\"><v>10</v></c><c r=\"C1\"><v>30</v></c></row>",
                    "<row r=\"2\"><c r=\"A2\"><f>LocalVal</f></c></row>",
                    "<row r=\"3\"><c r=\"A3\"><f>IFERROR(BadExt,99)</f></c></row>",
                    "<row r=\"4\"><c r=\"A4\"><f>IFERROR(DerivedExt,99)</f></c></row>",
                    "<row r=\"5\"><c r=\"A5\"><f>IFERROR(Twin,99)</f></c></row>",
                ),
            ),
            (
                "Other",
                concat!(
                    "<row r=\"1\"><c r=\"B1\"><v>20</v></c></row>",
                    "<row r=\"2\"><c r=\"A2\"><f>LocalVal</f></c></row>",
                    "<row r=\"3\"><c r=\"A3\"><f>IFERROR(Twin,99)</f></c></row>",
                ),
            ),
        ],
        concat!(
            "<definedName name=\"BadExt\">[1]Data!$A$1:$B$1*2</definedName>",
            "<definedName name=\"DerivedExt\">BadExt+1</definedName>",
            "<definedName name=\"LocalVal\">Sheet1!$B$1</definedName>",
            "<definedName name=\"LocalVal\" localSheetId=\"1\">Other!$B$1</definedName>",
            "<definedName name=\"Twin\">Sheet1!$C$1</definedName>",
            "<definedName name=\"Twin\" localSheetId=\"1\">[1]Data!$A$1:$B$1*2</definedName>",
        ),
        "<row r=\"1\"><cell r=\"A1\"><v>7</v></cell><cell r=\"B1\"><v>11</v></cell></row>",
    );
    let wb = load_and_eval_ordinary(pack(&p, CompressionMethod::Deflated));
    // Unrelated external read and locally shadowed non-refused names still evaluate.
    assert_eq!(wb.get_value("Sheet1", 1, 1), Some(Number(7.0)));
    assert_eq!(wb.get_value("Sheet1", 2, 1), Some(Number(10.0)));
    assert_eq!(wb.get_value("Other", 2, 1), Some(Number(20.0)));
    // Direct and transitive refused external names are refused at the cell level.
    assert!(is_ref_error(wb.get_value("Sheet1", 3, 1)));
    assert!(is_ref_error(wb.get_value("Sheet1", 4, 1)));
    // On current main (spelling-based `refused_names` without #773), both the
    // sheet-local refused twin on `Other` and the same-spelled workbook name on
    // `Sheet1` are refused as `#REF!`.
    assert!(is_ref_error(wb.get_value("Other", 3, 1)));
    assert!(is_ref_error(wb.get_value("Sheet1", 5, 1)));
}
