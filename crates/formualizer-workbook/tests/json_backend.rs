use chrono::{Duration as ChronoDuration, NaiveDate, NaiveDateTime, NaiveTime};
use formualizer_common::{
    RangeAddress,
    error::{ExcelError, ExcelErrorKind},
};
#[cfg(feature = "json")]
use formualizer_workbook::JsonAdapter;
#[cfg(feature = "json")]
use formualizer_workbook::backends::json::JsonReadOptions;
use formualizer_workbook::{CellData, LiteralValue, SpreadsheetReader, SpreadsheetWriter};

#[cfg(feature = "json")]
#[test]
fn json_loader_declares_sources_before_formulas() {
    use formualizer_workbook::{LoadStrategy, Workbook, WorkbookConfig};

    let bytes = br#"{
        "version": 1,
        "sources": [
            { "type": "scalar", "name": "Foo", "version": 1 }
        ],
        "sheets": {
            "S": {
                "cells": [
                    { "row": 1, "col": 1, "formula": "Foo" }
                ]
            }
        }
    }"#
    .to_vec();

    let adapter = JsonAdapter::open_bytes(bytes).unwrap();
    let cfg = WorkbookConfig::interactive();
    let mut wb = Workbook::from_reader(adapter, LoadStrategy::EagerAll, cfg).unwrap();
    let v = wb.evaluate_cell("S", 1, 1).unwrap();

    match v {
        LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Ref),
        other => panic!("expected #REF!, got {other:?}"),
    }
}

#[cfg(feature = "json")]
#[test]
fn json_loader_declares_sources_before_formula_ingest_eager_mode() {
    use formualizer_eval::engine::ingest::EngineLoadStream;
    use formualizer_eval::engine::{Engine, EvalConfig};
    use formualizer_eval::traits::{
        EvaluationContext, FunctionProvider, NamedRangeResolver, Range, RangeResolver,
        ReferenceResolver, Resolver, SourceResolver, Table, TableResolver,
    };
    use formualizer_parse::parser::TableReference;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, RwLock};

    #[derive(Clone)]
    struct Ctx {
        v: Arc<RwLock<LiteralValue>>,
        calls: Arc<AtomicUsize>,
    }

    impl Ctx {
        fn new(v: LiteralValue) -> Self {
            Self {
                v: Arc::new(RwLock::new(v)),
                calls: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn set(&self, v: LiteralValue) {
            *self.v.write().unwrap() = v;
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    impl ReferenceResolver for Ctx {
        fn resolve_cell_reference(
            &self,
            _sheet: Option<&str>,
            _row: u32,
            _col: u32,
        ) -> Result<LiteralValue, formualizer_common::error::ExcelError> {
            Err(formualizer_common::error::ExcelError::new(
                ExcelErrorKind::NImpl,
            ))
        }
    }

    impl RangeResolver for Ctx {
        fn resolve_range_reference(
            &self,
            _sheet: Option<&str>,
            _sr: Option<u32>,
            _sc: Option<u32>,
            _er: Option<u32>,
            _ec: Option<u32>,
        ) -> Result<Box<dyn Range>, formualizer_common::error::ExcelError> {
            Err(formualizer_common::error::ExcelError::new(
                ExcelErrorKind::NImpl,
            ))
        }
    }

    impl NamedRangeResolver for Ctx {
        fn resolve_named_range_reference(
            &self,
            _name: &str,
        ) -> Result<Vec<Vec<LiteralValue>>, formualizer_common::error::ExcelError> {
            Err(formualizer_common::error::ExcelError::new(
                ExcelErrorKind::Name,
            ))
        }
    }

    impl TableResolver for Ctx {
        fn resolve_table_reference(
            &self,
            _tref: &TableReference,
        ) -> Result<Box<dyn Table>, formualizer_common::error::ExcelError> {
            Err(formualizer_common::error::ExcelError::new(
                ExcelErrorKind::NImpl,
            ))
        }
    }

    impl SourceResolver for Ctx {
        fn resolve_source_scalar(
            &self,
            _name: &str,
        ) -> Result<LiteralValue, formualizer_common::error::ExcelError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.v.read().unwrap().clone())
        }
    }

    impl FunctionProvider for Ctx {
        fn planning_semantic_revision(&self) -> Option<u64> {
            Some(0)
        }

        fn get_function(
            &self,
            ns: &str,
            name: &str,
        ) -> Option<std::sync::Arc<dyn formualizer_eval::function::Function>> {
            formualizer_eval::function_registry::get(ns, name)
        }

        fn get_function_for_planning(
            &self,
            ns: &str,
            name: &str,
        ) -> Option<std::sync::Arc<dyn formualizer_eval::function::Function>> {
            formualizer_eval::function_registry::get_for_planning(ns, name)
        }
    }

    impl Resolver for Ctx {}
    impl EvaluationContext for Ctx {}

    let ctx = Ctx::new(LiteralValue::Number(1.0));

    let bytes = br#"{
        "version": 1,
        "sources": [
            { "type": "scalar", "name": "Foo", "version": 1 }
        ],
        "sheets": {
            "S": {
                "cells": [
                    { "row": 1, "col": 1, "formula": "Foo" }
                ]
            }
        }
    }"#
    .to_vec();

    let mut adapter = JsonAdapter::open_bytes(bytes).unwrap();

    let cfg = EvalConfig {
        defer_graph_building: false,
        ..Default::default()
    };

    let mut engine: Engine<_> = Engine::new(ctx.clone(), cfg);
    adapter.stream_into_engine(&mut engine).unwrap();

    let v1 = engine
        .evaluate_cell("S", 1, 1)
        .unwrap()
        .expect("computed value");
    assert_eq!(v1, LiteralValue::Number(1.0));

    ctx.set(LiteralValue::Number(2.0));
    engine.invalidate_source("Foo").unwrap();

    let v2 = engine
        .evaluate_cell("S", 1, 1)
        .unwrap()
        .expect("computed value");
    assert_eq!(v2, LiteralValue::Number(2.0));
    assert!(ctx.calls() >= 2);
}

#[cfg(feature = "json")]
#[test]
fn json_roundtrip_in_memory_bytes() {
    let mut adapter = JsonAdapter::new();
    adapter.create_sheet("Sheet1").unwrap();
    adapter
        .write_cell("Sheet1", 1, 1, CellData::from_value(42.0))
        .unwrap();
    adapter
        .write_cell("Sheet1", 2, 1, CellData::from_formula("=A1*2"))
        .unwrap();

    let bytes = adapter.save_to_bytes().unwrap();

    let mut adapter2 = JsonAdapter::open_bytes(bytes).unwrap();
    let data = adapter2.read_sheet("Sheet1").unwrap();

    assert_eq!(
        data.cells.get(&(1, 1)).unwrap().value,
        Some(LiteralValue::Number(42.0))
    );
    assert_eq!(
        data.cells.get(&(2, 1)).unwrap().formula.as_deref(),
        Some("=A1*2")
    );
}

#[cfg(feature = "json")]
#[test]
fn json_strict_dates_reject_invalid_date_strings() {
    let bytes = br#"{
        "version": 1,
        "sheets": {
            "S": {
                "cells": [
                    { "row": 1, "col": 1, "value": { "type": "Date", "value": "not-a-date" } }
                ]
            }
        }
    }"#
    .to_vec();

    let mut adapter = JsonAdapter::open_bytes(bytes).unwrap();
    let err = adapter
        .read_sheet("S")
        .expect_err("expected strict parse error");
    match err {
        formualizer_workbook::IoError::Backend { backend, message } => {
            assert_eq!(backend, "json");
            assert!(message.contains("Invalid date"));
        }
        other => panic!("expected backend error, got {other:?}"),
    }
}

#[cfg(feature = "json")]
#[test]
fn json_non_strict_dates_preserve_invalid_as_text() {
    let bytes = br#"{
        "version": 1,
        "sheets": {
            "S": {
                "cells": [
                    { "row": 1, "col": 1, "value": { "type": "Date", "value": "not-a-date" } }
                ]
            }
        }
    }"#
    .to_vec();

    let mut adapter = JsonAdapter::open_bytes(bytes).unwrap();
    adapter.set_read_options(JsonReadOptions {
        strict_dates: false,
    });
    let sheet = adapter.read_sheet("S").unwrap();
    let v = sheet
        .cells
        .get(&(1, 1))
        .and_then(|c| c.value.clone())
        .unwrap();
    assert_eq!(v, LiteralValue::Text("not-a-date".to_string()));
}

#[cfg(feature = "json")]
#[test]
fn json_defined_names_roundtrip() {
    use formualizer_workbook::backends::JsonAdapter;
    use formualizer_workbook::traits::{DefinedName, DefinedNameDefinition, DefinedNameScope};

    let mut adapter = JsonAdapter::new();
    adapter.create_sheet("Sheet1").unwrap();
    adapter.create_sheet("Sheet2").unwrap();

    let global_range = DefinedName {
        name: "GlobalRange".to_string(),
        scope: DefinedNameScope::Workbook,
        scope_sheet: None,
        definition: DefinedNameDefinition::Range {
            address: RangeAddress::new("Sheet2", 1, 1, 1, 2).unwrap(),
        },
    };

    let sheet_literal = DefinedName {
        name: "LocalLit".to_string(),
        scope: DefinedNameScope::Sheet,
        scope_sheet: Some("Sheet1".to_string()),
        definition: DefinedNameDefinition::Literal {
            value: LiteralValue::Number(3.5),
        },
    };

    // Scope sheet differs from referenced sheet.
    let scoped_other_sheet_range = DefinedName {
        name: "ScopedOther".to_string(),
        scope: DefinedNameScope::Sheet,
        scope_sheet: Some("Sheet1".to_string()),
        definition: DefinedNameDefinition::Range {
            address: RangeAddress::new("Sheet2", 2, 1, 2, 1).unwrap(),
        },
    };

    adapter.set_defined_names(vec![
        global_range.clone(),
        sheet_literal.clone(),
        scoped_other_sheet_range.clone(),
    ]);

    let bytes = adapter.save_to_bytes().unwrap();
    let mut adapter2 = JsonAdapter::open_bytes(bytes).unwrap();
    let mut got = adapter2.defined_names().unwrap();
    got.sort_by(|a, b| {
        (a.name.clone(), a.scope_sheet.clone()).cmp(&(b.name.clone(), b.scope_sheet.clone()))
    });

    let mut expected = vec![global_range, sheet_literal, scoped_other_sheet_range];
    expected.sort_by(|a, b| {
        (a.name.clone(), a.scope_sheet.clone()).cmp(&(b.name.clone(), b.scope_sheet.clone()))
    });

    assert_eq!(got, expected);
}

#[cfg(feature = "json")]
#[test]
fn json_schema_shape() {
    let mut adapter = JsonAdapter::new();
    adapter.create_sheet("Sheet1").unwrap();
    adapter
        .write_cell("Sheet1", 1, 1, CellData::from_value(42.0))
        .unwrap();

    let s = adapter.to_json_string().unwrap();
    let v: serde_json::Value = serde_json::from_str(&s).unwrap();

    assert!(v["sheets"].is_object());
    assert!(v["sheets"]["Sheet1"].is_object());
    assert!(v["sheets"]["Sheet1"]["cells"].is_array());
    assert_eq!(v["sheets"]["Sheet1"]["cells"][0]["row"], 1);
    assert_eq!(v["sheets"]["Sheet1"]["cells"][0]["col"], 1);
    assert_eq!(v["sheets"]["Sheet1"]["cells"][0]["value"]["type"], "Number");
    assert_eq!(v["sheets"]["Sheet1"]["cells"][0]["value"]["value"], 42.0);
}

#[cfg(feature = "json")]
#[test]
fn json_transaction_commit_and_rollback() {
    use formualizer_workbook::WriteTransaction;

    let mut adapter = JsonAdapter::new();
    adapter.create_sheet("Sheet1").unwrap();

    {
        let mut tx = WriteTransaction::new(&mut adapter);
        tx.write_cell("Sheet1", 1, 1, CellData::from_value(1.0));
        // Drop without commit -> rollback
    }

    // Should be empty still
    let sheet = adapter.read_sheet("Sheet1").unwrap();
    assert!(sheet.cells.is_empty());

    {
        let mut tx = WriteTransaction::new(&mut adapter);
        tx.write_cell("Sheet1", 1, 1, CellData::from_value(10.0));
        tx.commit().unwrap();
    }
    let sheet = adapter.read_sheet("Sheet1").unwrap();
    assert_eq!(
        sheet.cells.get(&(1, 1)).unwrap().value,
        Some(LiteralValue::Number(10.0))
    );
}

#[cfg(feature = "json")]
#[test]
fn json_value_variants_roundtrip() {
    let mut adapter = JsonAdapter::new();
    adapter.create_sheet("Sheet1").unwrap();

    let d = NaiveDate::from_ymd_opt(2020, 1, 2).unwrap();
    let dt = NaiveDateTime::new(d, NaiveTime::from_hms_opt(3, 4, 5).unwrap());
    let t = NaiveTime::from_hms_opt(12, 34, 56).unwrap();
    let dur = ChronoDuration::seconds(3600);

    adapter
        .write_cell("Sheet1", 1, 1, CellData::from_value(LiteralValue::Date(d)))
        .unwrap();
    adapter
        .write_cell(
            "Sheet1",
            2,
            1,
            CellData::from_value(LiteralValue::DateTime(dt)),
        )
        .unwrap();
    adapter
        .write_cell("Sheet1", 3, 1, CellData::from_value(LiteralValue::Time(t)))
        .unwrap();
    adapter
        .write_cell(
            "Sheet1",
            4,
            1,
            CellData::from_value(LiteralValue::Duration(dur)),
        )
        .unwrap();
    adapter
        .write_cell(
            "Sheet1",
            5,
            1,
            CellData::from_value(LiteralValue::Array(vec![
                vec![LiteralValue::Number(1.0), LiteralValue::Number(2.0)],
                vec![LiteralValue::Number(3.0), LiteralValue::Number(4.0)],
            ])),
        )
        .unwrap();
    adapter
        .write_cell(
            "Sheet1",
            6,
            1,
            CellData::from_value(LiteralValue::Error(ExcelError::from_error_string(
                "#DIV/0!",
            ))),
        )
        .unwrap();
    adapter
        .write_cell("Sheet1", 7, 1, CellData::from_value(LiteralValue::Pending))
        .unwrap();

    let bytes = adapter.save_to_bytes().unwrap();
    let mut adapter2 = JsonAdapter::open_bytes(bytes).unwrap();
    let sheet = adapter2.read_sheet("Sheet1").unwrap();

    assert!(
        matches!(sheet.cells.get(&(1,1)).unwrap().value, Some(LiteralValue::Date(d2)) if d2==d)
    );
    assert!(
        matches!(sheet.cells.get(&(2,1)).unwrap().value, Some(LiteralValue::DateTime(dt2)) if dt2==dt)
    );
    assert!(
        matches!(sheet.cells.get(&(3,1)).unwrap().value, Some(LiteralValue::Time(t2)) if t2==t)
    );
    assert!(
        matches!(sheet.cells.get(&(4,1)).unwrap().value, Some(LiteralValue::Duration(d2)) if d2==dur)
    );
    assert!(
        matches!(sheet.cells.get(&(6,1)).unwrap().value, Some(LiteralValue::Error(ref e)) if e == "#DIV/0!")
    );
    assert!(matches!(
        sheet.cells.get(&(7, 1)).unwrap().value,
        Some(LiteralValue::Pending)
    ));
    if let Some(LiteralValue::Array(arr)) = &sheet.cells.get(&(5, 1)).unwrap().value {
        assert_eq!(arr.len(), 2);
        assert!(matches!(arr[0][0], LiteralValue::Number(n) if (n-1.0).abs()<1e-9));
        assert!(matches!(arr[1][1], LiteralValue::Number(n) if (n-4.0).abs()<1e-9));
    } else {
        panic!("Array not roundtripped");
    }
}

#[cfg(feature = "json")]
#[test]
fn json_metadata_roundtrip() {
    use formualizer_workbook::traits::NamedRangeScope;
    use formualizer_workbook::{MergedRange, NamedRange, TableDefinition};
    let mut adapter = JsonAdapter::new();
    adapter.create_sheet("Meta").unwrap();

    adapter.set_dimensions("Meta", Some((100, 50)));
    adapter.set_date_system_1904("Meta", true);
    adapter.set_merged_cells(
        "Meta",
        vec![MergedRange {
            start_row: 1,
            start_col: 1,
            end_row: 2,
            end_col: 3,
        }],
    );
    adapter.set_tables(
        "Meta",
        vec![TableDefinition {
            name: "T1".into(),
            range: (1, 1, 10, 3),
            header_row: true,
            headers: vec!["A".into(), "B".into(), "C".into()],
            totals_row: false,
        }],
    );
    adapter.set_named_ranges(
        "Meta",
        vec![NamedRange {
            name: "R1".into(),
            scope: NamedRangeScope::Workbook,
            address: RangeAddress::new("Meta", 1, 1, 2, 2).unwrap(),
        }],
    );

    let bytes = adapter.save_to_bytes().unwrap();
    let mut adapter2 = JsonAdapter::open_bytes(bytes).unwrap();
    let sheet = adapter2.read_sheet("Meta").unwrap();

    assert_eq!(sheet.dimensions, Some((100, 50)));
    assert!(sheet.date_system_1904);
    assert_eq!(sheet.merged_cells.len(), 1);
    assert_eq!(sheet.tables.len(), 1);
    assert!(sheet.tables[0].header_row);
    assert_eq!(sheet.named_ranges.len(), 1);
}

/// Load-time family grouping in the JSON loader (decision 26): the same
/// values as loading every formula on its own, eager and deferred, with
/// member ASTs never interned.
#[cfg(feature = "json")]
#[test]
fn json_load_time_grouping_matches_per_cell_load() {
    use formualizer_workbook::{LoadStrategy, Workbook, WorkbookConfig};
    const ROWS: u32 = 50;
    let mut adapter = JsonAdapter::new();
    adapter.create_sheet("Sheet1").unwrap();
    adapter
        .write_cell("Sheet1", 1, 6, CellData::from_value(2.5))
        .unwrap();
    for r in 1..=ROWS {
        adapter
            .write_cell("Sheet1", r, 1, CellData::from_value(f64::from(r % 7) - 3.0))
            .unwrap();
        for (c, f) in [
            (2, format!("=A{r}*$F$1")),
            (
                3,
                if r == 1 {
                    "=B1".to_string()
                } else {
                    format!("=C{}+B{r}", r - 1)
                },
            ),
            (4, format!("=IF(A{r}>0,SUM($A$1:A{r}),C{r})")),
        ] {
            adapter
                .write_cell("Sheet1", r, c, CellData::from_formula(f))
                .unwrap();
        }
    }
    let bytes = adapter.save_to_bytes().unwrap();
    for deferred in [false, true] {
        let load = |grouping: bool| {
            let mut config = if deferred {
                WorkbookConfig::interactive()
            } else {
                WorkbookConfig::ephemeral()
            };
            config.eval.formula_compression = grouping;
            let adapter = JsonAdapter::open_bytes(bytes.clone()).unwrap();
            let mut wb = Workbook::from_reader(adapter, LoadStrategy::EagerAll, config).unwrap();
            wb.prepare_graph_all().unwrap();
            wb
        };
        let (mut grouped, mut plain) = (load(true), load(false));
        let (g, p) = (
            grouped.engine().baseline_stats().formula_ast_node_count,
            plain.engine().baseline_stats().formula_ast_node_count,
        );
        assert!(g * 2 < p, "deferred={deferred}: {g} vs {p} arena nodes");
        for step in 0..2 {
            for wb in [&mut grouped, &mut plain] {
                if step == 1 {
                    wb.set_value("Sheet1", 4, 1, LiteralValue::Number(9.0))
                        .unwrap();
                }
                wb.evaluate_all().unwrap();
            }
            for r in 1..=ROWS {
                for c in 1..=4 {
                    assert_eq!(
                        grouped.get_value("Sheet1", r, c),
                        plain.get_value("Sheet1", r, c),
                        "deferred={deferred} step {step} R{r}C{c}"
                    );
                }
            }
        }
    }
}

#[cfg(feature = "json")]
#[test]
fn json_subsecond_datetime_and_time_roundtrip() {
    let mut adapter = JsonAdapter::new();
    adapter.create_sheet("Sheet1").unwrap();

    let dt_ms = NaiveDate::from_ymd_opt(2024, 6, 15)
        .unwrap()
        .and_hms_milli_opt(3, 4, 5, 500)
        .unwrap();
    let dt_us = NaiveDate::from_ymd_opt(2024, 6, 15)
        .unwrap()
        .and_hms_micro_opt(8, 30, 45, 123_456)
        .unwrap();
    let t_ns = NaiveTime::from_hms_nano_opt(12, 34, 56, 789_012_345).unwrap();

    adapter
        .write_cell(
            "Sheet1",
            1,
            1,
            CellData::from_value(LiteralValue::DateTime(dt_ms)),
        )
        .unwrap();
    adapter
        .write_cell(
            "Sheet1",
            2,
            1,
            CellData::from_value(LiteralValue::DateTime(dt_us)),
        )
        .unwrap();
    adapter
        .write_cell(
            "Sheet1",
            3,
            1,
            CellData::from_value(LiteralValue::Time(t_ns)),
        )
        .unwrap();

    let bytes = adapter.save_to_bytes().unwrap();
    let mut adapter2 = JsonAdapter::open_bytes(bytes).unwrap();
    let sheet = adapter2.read_sheet("Sheet1").unwrap();

    assert_eq!(
        sheet.cells.get(&(1, 1)).and_then(|c| c.value.clone()),
        Some(LiteralValue::DateTime(dt_ms))
    );
    assert_eq!(
        sheet.cells.get(&(2, 1)).and_then(|c| c.value.clone()),
        Some(LiteralValue::DateTime(dt_us))
    );
    assert_eq!(
        sheet.cells.get(&(3, 1)).and_then(|c| c.value.clone()),
        Some(LiteralValue::Time(t_ns))
    );

    // Also verify ISO 'T'-separated fractional datetime parsing.
    let iso_bytes = br#"{
        "version": 1,
        "sheets": {
            "S": {
                "cells": [
                    { "row": 1, "col": 1, "value": { "type": "DateTime", "value": "2024-06-15T08:30:45.123456" } }
                ]
            }
        }
    }"#
    .to_vec();
    let mut iso_adapter = JsonAdapter::open_bytes(iso_bytes).unwrap();
    let iso_sheet = iso_adapter.read_sheet("S").unwrap();
    assert_eq!(
        iso_sheet.cells.get(&(1, 1)).and_then(|c| c.value.clone()),
        Some(LiteralValue::DateTime(dt_us))
    );
}

/// `read_sheet` and `read_range` return cells in coordinate order whatever
/// the stored order, and a coordinate stored more than once reads as its last
/// stored cell, even when that cell is blank.
#[cfg(feature = "json")]
#[test]
fn json_reads_unsorted_and_duplicate_cells_as_the_last_stored() {
    let doc = br#"{"version":1,"sheets":{"S":{"cells":[
        {"row":3,"col":1,"value":{"type":"Int","value":30}},
        {"row":1,"col":2,"value":{"type":"Int","value":1}},
        {"row":1,"col":1,"value":{"type":"Int","value":7}},
        {"row":3,"col":1,"value":{"type":"Int","value":31}},
        {"row":2,"col":2,"value":{"type":"Text","value":"x"}},
        {"row":1,"col":2,"value":{"type":"Int","value":2}},
        {"row":1,"col":1,"formula":"=1","style":4},
        {"row":3,"col":1,"value":{"type":"Int","value":32}},
        {"row":1,"col":2}
    ]}}}"#;
    let mut adapter = JsonAdapter::open_bytes(doc.to_vec()).unwrap();
    let expected = [
        ((1, 1), None, Some("=1".to_string()), Some(4)),
        ((1, 2), None, None, None),
        ((2, 2), Some(LiteralValue::Text("x".into())), None, None),
        ((3, 1), Some(LiteralValue::Int(32)), None, None),
    ];
    let fields = |cells: std::collections::BTreeMap<(u32, u32), CellData>| {
        cells
            .into_iter()
            .map(|(coord, cell)| (coord, cell.value, cell.formula, cell.style))
            .collect::<Vec<_>>()
    };

    let sheet = adapter.read_sheet("S").unwrap();
    assert_eq!(fields(sheet.cells), expected);
    let range = adapter.read_range("S", (1, 1), (3, 2)).unwrap();
    assert_eq!(fields(range), expected);
    let rows_2_and_3 = adapter.read_range("S", (2, 1), (3, 2)).unwrap();
    assert_eq!(fields(rows_2_and_3), expected[2..]);
}
