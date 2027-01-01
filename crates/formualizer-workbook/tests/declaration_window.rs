#![cfg(feature = "xlsx-recalc")]
use formualizer_eval::engine::ingest::EngineLoadStream;
use formualizer_eval::engine::{Engine, EvalConfig};
use formualizer_eval::test_workbook::TestWorkbook;
use formualizer_parse::parser::parse;
use formualizer_workbook::{
    LiteralValue, LoadStrategy, NativeXlsxAdapter, SpreadsheetReader, Workbook, WorkbookConfig,
};
use std::io::{Cursor, Write};

const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const OFFICE: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const RELS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";

fn pack_xlsx(rows_xml: &str) -> Vec<u8> {
    let metadata = format!(
        "<metadata xmlns=\"{MAIN}\" xmlns:xda=\"http://schemas.microsoft.com/office/spreadsheetml/2017/dynamicarray\"><metadataTypes count=\"1\"><metadataType name=\"XLDAPR\" minSupportedVersion=\"120000\" cellMeta=\"1\"/></metadataTypes><futureMetadata name=\"XLDAPR\" count=\"1\"><bk><extLst><ext uri=\"{{bdbb8cdc-fa1e-496e-a857-3c3f30c029c3}}\"><xda:dynamicArrayProperties fDynamic=\"1\" fCollapsed=\"0\"/></ext></extLst></bk></futureMetadata><cellMetadata count=\"1\"><bk><rc t=\"1\" v=\"0\"/></bk></cellMetadata></metadata>"
    );
    let parts = vec![
        (
            "[Content_Types].xml",
            "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Default Extension=\"xml\" ContentType=\"application/xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/><Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/><Override PartName=\"/xl/metadata.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheetMetadata+xml\"/></Types>".to_owned(),
        ),
        (
            "_rels/.rels",
            format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"book\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>"),
        ),
        (
            "xl/workbook.xml",
            format!("<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets><sheet name=\"Probe\" sheetId=\"1\" r:id=\"sheet\"/></sheets></workbook>"),
        ),
        (
            "xl/_rels/workbook.xml.rels",
            format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"sheet\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/><Relationship Id=\"meta\" Type=\"{OFFICE}/sheetMetadata\" Target=\"metadata.xml\"/></Relationships>"),
        ),
        ("xl/metadata.xml", metadata),
        (
            "xl/styles.xml",
            format!("<styleSheet xmlns=\"{MAIN}\"><fonts count=\"1\"><font/></fonts><fills count=\"1\"><fill><patternFill patternType=\"none\"/></fill></fills><borders count=\"1\"><border/></borders><cellStyleXfs count=\"1\"><xf/></cellStyleXfs><cellXfs count=\"1\"><xf xfId=\"0\"/></cellXfs></styleSheet>"),
        ),
        (
            "xl/worksheets/sheet1.xml",
            format!("<worksheet xmlns=\"{MAIN}\"><sheetData>{rows_xml}</sheetData></worksheet>"),
        ),
    ];
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, body) in parts {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(body.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

fn array_fixture_bytes() -> Vec<u8> {
    // Dynamic array at A1 (A1:A3 = SEQUENCE(3,1,B1,1)), one-cell dynamic array at C1 (=B1*10),
    // and reader D1 (=SUM(A1:A3)+C1). Cached values are deliberately wrong (999) so recalc is proven.
    pack_xlsx(concat!(
        r#"<row r="1"><c r="A1" cm="1"><f t="array" ref="A1:A3">SEQUENCE(3,1,B1,1)</f><v>999</v></c><c r="B1"><v>5</v></c><c r="C1" cm="1"><f t="array" ref="C1">B1*10</f><v>999</v></c><c r="D1"><f>SUM(A1:A3)+C1</f><v>999</v></c></row>"#,
        r#"<row r="2"><c r="A2"><v>999</v></c></row>"#,
        r#"<row r="3"><c r="A3"><v>999</v></c></row>"#,
    ))
}

fn chain_with_hashref_fixture_bytes(with_arrays: bool) -> Vec<u8> {
    let mut rows = String::new();
    for r in 1..=200u32 {
        rows.push_str(&format!(r#"<row r="{r}">"#));
        if with_arrays {
            rows.push_str(&format!(
                r#"<c r="A{r}" cm="1"><f t="array" ref="A{r}">B{r}+1</f><v>999</v></c>"#
            ));
        } else {
            rows.push_str(&format!(r#"<c r="A{r}"><f>B{r}+1</f><v>999</v></c>"#));
        }
        rows.push_str(&format!(r#"<c r="B{r}"><v>1</v></c>"#));
        let d_formula = if r == 1 {
            "SUM(A1:A200)".to_string()
        } else {
            format!("D{}+1", r - 1)
        };
        rows.push_str(&format!(r#"<c r="D{r}"><f>{d_formula}</f><v>999</v></c>"#));
        if r == 1 {
            rows.push_str(r#"<c r="E1"><f>SUM(A1#)</f><v>999</v></c>"#);
        }
        rows.push_str("</row>");
    }
    pack_xlsx(&rows)
}

// Test 1
#[test]
fn native_public_load_inside_caller_deferred_dirty_scope_with_existing_data() {
    let bytes = array_fixture_bytes();
    for deferred in [false, true] {
        let cfg = EvalConfig {
            defer_graph_building: deferred,
            ..Default::default()
        };
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        // Pre-existing caller data on the same sheet and another sheet (unevaluated engine).
        engine.add_sheet("Caller").unwrap();
        engine
            .set_cell_value("Caller", 1, 1, LiteralValue::Number(4.0))
            .unwrap();
        engine
            .set_cell_formula("Caller", 1, 2, parse("=A1*3+Probe!D1").unwrap())
            .unwrap();
        engine.add_sheet("Probe").unwrap();
        engine
            .set_cell_formula("Probe", 1, 11, parse("=SUM(A1:A3)+1").unwrap())
            .unwrap();

        // Caller opens a deferred-dirty scope before streaming the workbook in.
        engine.begin_deferred_dirty();
        let visits_before_load = engine.dirty_propagation_visits();
        let mut adapter = NativeXlsxAdapter::open_bytes(bytes.clone()).unwrap();
        adapter.stream_into_engine(&mut engine).unwrap();

        // Loader must NOT have flushed or closed the caller's scope.
        assert!(
            engine.deferred_dirty_active(),
            "loader must leave caller's deferred-dirty scope open (deferred={deferred})"
        );
        assert_eq!(
            engine.dirty_propagation_visits(),
            visits_before_load,
            "loader must not flush caller's deferred-dirty scope during stream_into_engine (deferred={deferred})"
        );

        // Caller closes its scope; the ordinary loop queued array declaration marks into it.
        engine.end_deferred_dirty();
        assert!(!engine.deferred_dirty_active());
        assert!(
            engine.dirty_propagation_visits() > visits_before_load,
            "closing caller's deferred-dirty scope must propagate marks queued by the ordinary loop (deferred={deferred})"
        );
        engine.evaluate_all().unwrap();

        // A1:A3 = [5, 6, 7] (sum=18), C1 = 50, D1 = 68, Caller!B1 = 12 + 68 = 80, Probe!K1 = 19.
        assert_eq!(
            engine.get_cell_value("Probe", 1, 1),
            Some(LiteralValue::Number(5.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 2, 1),
            Some(LiteralValue::Number(6.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 3, 1),
            Some(LiteralValue::Number(7.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 1, 3),
            Some(LiteralValue::Number(50.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 1, 4),
            Some(LiteralValue::Number(68.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 1, 11),
            Some(LiteralValue::Number(19.0))
        );
        assert_eq!(
            engine.get_cell_value("Caller", 1, 2),
            Some(LiteralValue::Number(80.0))
        );

        // Subsequent edit must propagate normally.
        engine
            .set_cell_value("Probe", 1, 2, LiteralValue::Number(10.0))
            .unwrap();
        engine.evaluate_all().unwrap();
        // A1:A3 = [10, 11, 12] (sum=33), C1 = 100, D1 = 133, Caller!B1 = 12 + 133 = 145.
        assert_eq!(
            engine.get_cell_value("Probe", 1, 4),
            Some(LiteralValue::Number(133.0))
        );
        assert_eq!(
            engine.get_cell_value("Caller", 1, 2),
            Some(LiteralValue::Number(145.0))
        );
    }
}

// Test 2
#[cfg(feature = "umya")]
#[test]
fn umya2_public_load_inside_caller_deferred_dirty_scope_with_defer_graph_building() {
    let bytes = array_fixture_bytes();
    for deferred in [false, true] {
        let cfg = EvalConfig {
            defer_graph_building: deferred,
            ..Default::default()
        };
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        engine.add_sheet("Caller").unwrap();
        engine
            .set_cell_value("Caller", 1, 1, LiteralValue::Number(4.0))
            .unwrap();
        engine
            .set_cell_formula("Caller", 1, 2, parse("=A1*3+Probe!D1").unwrap())
            .unwrap();

        engine.begin_deferred_dirty();
        let visits_before_load = engine.dirty_propagation_visits();
        let mut adapter = formualizer_workbook::UmyaAdapter::open_bytes(bytes.clone()).unwrap();
        adapter.stream_into_engine(&mut engine).unwrap();

        assert!(
            engine.deferred_dirty_active(),
            "umya loader must leave caller's deferred-dirty scope open (deferred={deferred})"
        );
        assert_eq!(
            engine.dirty_propagation_visits(),
            visits_before_load,
            "umya loader must not flush caller's deferred-dirty scope (deferred={deferred})"
        );

        engine.end_deferred_dirty();
        assert!(
            engine.dirty_propagation_visits() > visits_before_load,
            "closing caller's deferred-dirty scope must propagate marks queued by the ordinary loop (deferred={deferred})"
        );
        engine.evaluate_all().unwrap();

        assert_eq!(
            engine.get_cell_value("Probe", 1, 1),
            Some(LiteralValue::Number(5.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 2, 1),
            Some(LiteralValue::Number(6.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 3, 1),
            Some(LiteralValue::Number(7.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 1, 3),
            Some(LiteralValue::Number(50.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 1, 4),
            Some(LiteralValue::Number(68.0))
        );
        assert_eq!(
            engine.get_cell_value("Caller", 1, 2),
            Some(LiteralValue::Number(80.0))
        );

        engine
            .set_cell_value("Probe", 1, 2, LiteralValue::Number(10.0))
            .unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Probe", 1, 4),
            Some(LiteralValue::Number(133.0))
        );
        assert_eq!(
            engine.get_cell_value("Caller", 1, 2),
            Some(LiteralValue::Number(145.0))
        );
    }
}

// Test 3
#[cfg(feature = "umya3")]
#[test]
fn umya3_public_load_inside_caller_deferred_dirty_scope_with_defer_graph_building() {
    let bytes = array_fixture_bytes();
    for deferred in [false, true] {
        let cfg = EvalConfig {
            defer_graph_building: deferred,
            ..Default::default()
        };
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        engine.add_sheet("Caller").unwrap();
        engine
            .set_cell_value("Caller", 1, 1, LiteralValue::Number(4.0))
            .unwrap();
        engine
            .set_cell_formula("Caller", 1, 2, parse("=A1*3+Probe!D1").unwrap())
            .unwrap();

        engine.begin_deferred_dirty();
        let visits_before_load = engine.dirty_propagation_visits();
        let mut adapter = formualizer_workbook::Umya3Adapter::open_bytes(bytes.clone()).unwrap();
        adapter.stream_into_engine(&mut engine).unwrap();

        assert!(
            engine.deferred_dirty_active(),
            "umya3 loader must leave caller's deferred-dirty scope open (deferred={deferred})"
        );
        assert_eq!(
            engine.dirty_propagation_visits(),
            visits_before_load,
            "umya3 loader must not flush caller's deferred-dirty scope (deferred={deferred})"
        );

        engine.end_deferred_dirty();
        assert!(
            engine.dirty_propagation_visits() > visits_before_load,
            "closing caller's deferred-dirty scope must propagate marks queued by the ordinary loop (deferred={deferred})"
        );
        engine.evaluate_all().unwrap();

        assert_eq!(
            engine.get_cell_value("Probe", 1, 1),
            Some(LiteralValue::Number(5.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 2, 1),
            Some(LiteralValue::Number(6.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 3, 1),
            Some(LiteralValue::Number(7.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 1, 3),
            Some(LiteralValue::Number(50.0))
        );
        assert_eq!(
            engine.get_cell_value("Probe", 1, 4),
            Some(LiteralValue::Number(68.0))
        );
        assert_eq!(
            engine.get_cell_value("Caller", 1, 2),
            Some(LiteralValue::Number(80.0))
        );

        engine
            .set_cell_value("Probe", 1, 2, LiteralValue::Number(10.0))
            .unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Probe", 1, 4),
            Some(LiteralValue::Number(133.0))
        );
        assert_eq!(
            engine.get_cell_value("Caller", 1, 2),
            Some(LiteralValue::Number(145.0))
        );
    }
}

// Test 4
#[test]
fn what_if_data_table_and_array_formulas_load_and_evaluate() {
    // Combines a 1D column what-if data table (E3:F4, input cell A1) with a dynamic
    // array formula (H1:H3 = SEQUENCE(3,1,A1,1)), a one-cell CSE array (I1 = A1*10),
    // and a reader (J1 = SUM(E3:F4)+SUM(H1:H3)+I1).
    let bytes = pack_xlsx(concat!(
        r#"<row r="1"><c r="A1"><v>2</v></c><c r="B1"><v>7</v></c><c r="H1" cm="1"><f t="array" ref="H1:H3">SEQUENCE(3,1,A1,1)</f><v>999</v></c><c r="I1"><f t="array" ref="I1">A1*10</f><v>999</v></c><c r="J1"><f>SUM(E3:F4)+SUM(H1:H3)+I1</f><v>999</v></c></row>"#,
        r#"<row r="2"><c r="A2"><f>A1+B1</f></c><c r="B2"><f>A1*B1</f></c><c r="E2"><f>A2</f></c><c r="F2"><f>B2</f></c><c r="H2"><v>999</v></c></row>"#,
        r#"<row r="3"><c r="D3"><v>3</v></c><c r="E3"><f t="dataTable" ref="E3:F4" dt2D="0" dtr="0" r1="A1"/><v>99</v></c><c r="F3"><v>99</v></c><c r="H3"><v>999</v></c></row>"#,
        r#"<row r="4"><c r="D4"><v>4</v></c><c r="E4"><v>99</v></c><c r="F4"><v>99</v></c></row>"#,
    ));

    let check = |mut wb: Workbook| {
        wb.evaluate_all().unwrap();
        // Data table: A1=3 -> E3=10, F3=21; A1=4 -> E4=11, F4=28. Sum = 70.
        // Dynamic array H1:H3 = [2, 3, 4] (sum=9). CSE I1 = 20. Total J1 = 99.
        assert_eq!(
            wb.get_value("Probe", 3, 5),
            Some(LiteralValue::Number(10.0))
        );
        assert_eq!(
            wb.get_value("Probe", 3, 6),
            Some(LiteralValue::Number(21.0))
        );
        assert_eq!(
            wb.get_value("Probe", 4, 5),
            Some(LiteralValue::Number(11.0))
        );
        assert_eq!(
            wb.get_value("Probe", 4, 6),
            Some(LiteralValue::Number(28.0))
        );
        assert_eq!(wb.get_value("Probe", 1, 8), Some(LiteralValue::Number(2.0)));
        assert_eq!(wb.get_value("Probe", 2, 8), Some(LiteralValue::Number(3.0)));
        assert_eq!(wb.get_value("Probe", 3, 8), Some(LiteralValue::Number(4.0)));
        assert_eq!(
            wb.get_value("Probe", 1, 9),
            Some(LiteralValue::Number(20.0))
        );
        assert_eq!(
            wb.get_value("Probe", 1, 10),
            Some(LiteralValue::Number(99.0))
        );

        // Edit A1 -> 5, B1 -> 10:
        // Data table: A1=3 -> E3=13, F3=30; A1=4 -> E4=14, F4=40. Sum = 97.
        // H1:H3 = [5, 6, 7] (sum=18). I1 = 50. Total J1 = 165.
        wb.set_value("Probe", 1, 1, LiteralValue::Number(5.0))
            .unwrap();
        wb.set_value("Probe", 1, 2, LiteralValue::Number(10.0))
            .unwrap();
        wb.evaluate_all().unwrap();
        assert_eq!(
            wb.get_value("Probe", 3, 5),
            Some(LiteralValue::Number(13.0))
        );
        assert_eq!(
            wb.get_value("Probe", 4, 6),
            Some(LiteralValue::Number(40.0))
        );
        assert_eq!(wb.get_value("Probe", 1, 8), Some(LiteralValue::Number(5.0)));
        assert_eq!(
            wb.get_value("Probe", 1, 9),
            Some(LiteralValue::Number(50.0))
        );
        assert_eq!(
            wb.get_value("Probe", 1, 10),
            Some(LiteralValue::Number(165.0))
        );
    };

    for deferred in [false, true] {
        let mut cfg = WorkbookConfig::interactive();
        cfg.eval.defer_graph_building = deferred;
        let wb = Workbook::from_reader(
            NativeXlsxAdapter::open_bytes(bytes.clone()).unwrap(),
            LoadStrategy::EagerAll,
            cfg,
        )
        .unwrap();
        check(wb);
    }
}

// Test 5
#[test]
fn eligible_load_skips_the_walks_of_known_readers() {
    let array_bytes = chain_with_hashref_fixture_bytes(true);
    let plain_bytes = chain_with_hashref_fixture_bytes(false);

    let verify = |label: &str, mut array_wb: Workbook, mut plain_wb: Workbook| {
        let array_load_visits = array_wb.engine().dirty_propagation_visits();
        let plain_load_visits = plain_wb.engine().dirty_propagation_visits();
        assert_eq!(
            array_load_visits, plain_load_visits,
            "{label}: eligible array load must match plain control visits (array={array_load_visits}, plain={plain_load_visits})"
        );
        assert_eq!(
            array_load_visits, 0,
            "{label}: eligible array load must perform zero dirty-propagation walks"
        );

        array_wb.evaluate_all().unwrap();
        plain_wb.evaluate_all().unwrap();

        // Proof that arrays were declared: E1 = SUM(A1#) is 2.0 on array workbook and #REF! on plain control.
        assert_eq!(
            array_wb.get_value("Probe", 1, 5),
            Some(LiteralValue::Number(2.0)),
            "{label}: E1 = SUM(A1#) must evaluate to 2.0 when A1 is declared as a dynamic array"
        );
        // Since #882 a plain formula cell is also a 1x1 anchor, so the plain
        // control gives the same value; the visit counts above are the proof.
        assert_eq!(
            plain_wb.get_value("Probe", 1, 5),
            Some(LiteralValue::Number(2.0)),
            "{label}: E1 = SUM(A1#) on plain-formula control, got {:?}",
            plain_wb.get_value("Probe", 1, 5)
        );

        // Chain tail D200 = SUM(A1:A200) + 199 = 400 + 199 = 599.
        assert_eq!(
            array_wb.get_value("Probe", 200, 4),
            Some(LiteralValue::Number(599.0)),
            "{label}: initial chain tail D200"
        );
        assert_eq!(
            plain_wb.get_value("Probe", 200, 4),
            Some(LiteralValue::Number(599.0)),
            "{label}: plain initial chain tail D200"
        );

        // Editing B1 to 5 must walk and propagate to both E1 (+4 -> 6) and D200 (+4 -> 603).
        let visits_before_edit = array_wb.engine().dirty_propagation_visits();
        array_wb
            .set_value("Probe", 1, 2, LiteralValue::Number(5.0))
            .unwrap();
        assert!(
            array_wb.engine().dirty_propagation_visits() > visits_before_edit,
            "{label}: post-load edit of B1 must walk dependents"
        );
        array_wb.evaluate_all().unwrap();
        assert_eq!(
            array_wb.get_value("Probe", 1, 5),
            Some(LiteralValue::Number(6.0)),
            "{label}: E1 = SUM(A1#) after B1 = 5"
        );
        assert_eq!(
            array_wb.get_value("Probe", 200, 4),
            Some(LiteralValue::Number(603.0)),
            "{label}: chain tail D200 after B1 = 5"
        );
    };

    for deferred in [false, true] {
        let mut cfg = WorkbookConfig::ephemeral();
        cfg.eval.defer_graph_building = deferred;

        let array_wb = Workbook::from_reader(
            NativeXlsxAdapter::open_bytes(array_bytes.clone()).unwrap(),
            LoadStrategy::EagerAll,
            cfg.clone(),
        )
        .unwrap();
        let plain_wb = Workbook::from_reader(
            NativeXlsxAdapter::open_bytes(plain_bytes.clone()).unwrap(),
            LoadStrategy::EagerAll,
            cfg.clone(),
        )
        .unwrap();
        verify(&format!("native(deferred={deferred})"), array_wb, plain_wb);

        #[cfg(feature = "umya")]
        {
            let array_wb = Workbook::from_reader(
                formualizer_workbook::UmyaAdapter::open_bytes(array_bytes.clone()).unwrap(),
                LoadStrategy::EagerAll,
                cfg.clone(),
            )
            .unwrap();
            let plain_wb = Workbook::from_reader(
                formualizer_workbook::UmyaAdapter::open_bytes(plain_bytes.clone()).unwrap(),
                LoadStrategy::EagerAll,
                cfg.clone(),
            )
            .unwrap();
            verify(&format!("umya(deferred={deferred})"), array_wb, plain_wb);
        }

        #[cfg(feature = "umya3")]
        {
            let array_wb = Workbook::from_reader(
                formualizer_workbook::Umya3Adapter::open_bytes(array_bytes.clone()).unwrap(),
                LoadStrategy::EagerAll,
                cfg.clone(),
            )
            .unwrap();
            let plain_wb = Workbook::from_reader(
                formualizer_workbook::Umya3Adapter::open_bytes(plain_bytes.clone()).unwrap(),
                LoadStrategy::EagerAll,
                cfg.clone(),
            )
            .unwrap();
            verify(&format!("umya3(deferred={deferred})"), array_wb, plain_wb);
        }
    }
}

fn pack_preserving_xlsx(rows_xml: &str) -> Vec<u8> {
    let metadata = format!(
        "<metadata xmlns=\"{MAIN}\" xmlns:xda=\"http://schemas.microsoft.com/office/spreadsheetml/2017/dynamicarray\"><metadataTypes count=\"1\"><metadataType name=\"XLDAPR\" minSupportedVersion=\"120000\" cellMeta=\"1\"/></metadataTypes><futureMetadata name=\"XLDAPR\" count=\"1\"><bk><extLst><ext uri=\"{{bdbb8cdc-fa1e-496e-a857-3c3f30c029c3}}\"><xda:dynamicArrayProperties fDynamic=\"1\" fCollapsed=\"0\"/></ext></extLst></bk></futureMetadata><cellMetadata count=\"1\"><bk><rc t=\"1\" v=\"0\"/></bk></cellMetadata></metadata>"
    );
    let parts = vec![
        (
            "[Content_Types].xml",
            "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\"><Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/><Default Extension=\"xml\" ContentType=\"application/xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/><Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/><Override PartName=\"/xl/metadata.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheetMetadata+xml\"/></Types>".to_owned(),
        ),
        (
            "_rels/.rels",
            format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"book\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>"),
        ),
        (
            "xl/workbook.xml",
            format!("<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\"><sheets><sheet name=\"Probe\" sheetId=\"1\" r:id=\"sheet\"/></sheets></workbook>"),
        ),
        (
            "xl/_rels/workbook.xml.rels",
            format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"sheet\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/><Relationship Id=\"meta\" Type=\"{OFFICE}/sheetMetadata\" Target=\"metadata.xml\"/></Relationships>"),
        ),
        ("xl/metadata.xml", metadata),
        (
            "xl/worksheets/sheet1.xml",
            format!("<worksheet xmlns=\"{MAIN}\"><sheetData>{rows_xml}</sheetData></worksheet>"),
        ),
    ];
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, body) in parts {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(body.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

fn chain_with_hashref_rows_xml(with_arrays: bool) -> String {
    let mut rows = String::new();
    for r in 1..=200u32 {
        rows.push_str(&format!(r#"<row r="{r}">"#));
        if with_arrays {
            rows.push_str(&format!(
                r#"<c r="A{r}" cm="1"><f t="array" ref="A{r}">B{r}+1</f><v>999</v></c>"#
            ));
        } else {
            rows.push_str(&format!(r#"<c r="A{r}"><f>B{r}+1</f><v>999</v></c>"#));
        }
        rows.push_str(&format!(r#"<c r="B{r}"><v>1</v></c>"#));
        let d_formula = if r == 1 {
            "SUM(A1:A200)".to_string()
        } else {
            format!("D{}+1", r - 1)
        };
        rows.push_str(&format!(r#"<c r="D{r}"><f>{d_formula}</f><v>999</v></c>"#));
        if r == 1 {
            rows.push_str(r#"<c r="E1"><f>SUM(A1#)</f><v>999</v></c>"#);
        }
        rows.push_str("</row>");
    }
    rows
}

#[test]
fn open_preserving_declares_anchors_without_dependency_walks() {
    let array_bytes = pack_preserving_xlsx(&chain_with_hashref_rows_xml(true));
    let plain_bytes = pack_preserving_xlsx(&chain_with_hashref_rows_xml(false));

    for deferred in [false, true] {
        let mut options = formualizer_workbook::XlsxRecalculateOptions::workbook();
        options.eval_config.defer_graph_building = deferred;

        let mut array_wb = Workbook::open_preserving(array_bytes.clone(), options.clone()).unwrap();
        let mut plain_wb = Workbook::open_preserving(plain_bytes.clone(), options).unwrap();

        assert_eq!(
            array_wb.engine().dirty_propagation_visits(),
            0,
            "open_preserving(deferred={deferred}): declaring 200 array anchors must not walk dependents"
        );
        assert_eq!(
            plain_wb.engine().dirty_propagation_visits(),
            0,
            "open_preserving(deferred={deferred}): plain workbook load must not walk dependents"
        );

        array_wb.evaluate_all().unwrap();
        plain_wb.evaluate_all().unwrap();
        assert_eq!(
            array_wb.get_value("Probe", 1, 5),
            Some(LiteralValue::Number(2.0)),
            "open_preserving(deferred={deferred}): E1 = SUM(A1#) before edit"
        );
        assert_eq!(
            array_wb.get_value("Probe", 200, 4),
            plain_wb.get_value("Probe", 200, 4),
            "open_preserving(deferred={deferred}): chain tail D200 matches plain workbook"
        );

        let visits_before_edit = array_wb.engine().dirty_propagation_visits();
        array_wb
            .set_value("Probe", 1, 2, LiteralValue::Number(5.0))
            .unwrap();
        assert!(
            array_wb.engine().dirty_propagation_visits() > visits_before_edit,
            "open_preserving(deferred={deferred}): post-load edit of B1 must walk dependents"
        );
        array_wb.evaluate_all().unwrap();
        assert_eq!(
            array_wb.get_value("Probe", 1, 5),
            Some(LiteralValue::Number(6.0)),
            "open_preserving(deferred={deferred}): E1 = SUM(A1#) after B1 = 5"
        );
        assert_eq!(
            array_wb.get_value("Probe", 200, 4),
            Some(LiteralValue::Number(603.0)),
            "open_preserving(deferred={deferred}): chain tail D200 after B1 = 5"
        );
    }
}
