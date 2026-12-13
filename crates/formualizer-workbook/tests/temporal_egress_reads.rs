//! `Workbook::get_value_with_temporal_egress`: a per-read temporal egress
//! override that leaves the workbook's configured policy alone.

use chrono::NaiveDate;
use formualizer_common::LiteralValue;
use formualizer_eval::engine::TemporalEgress;
use formualizer_workbook::{Workbook, WorkbookConfig};

fn workbook(policy: TemporalEgress) -> Workbook {
    let mut cfg = WorkbookConfig::interactive();
    cfg.eval.temporal_egress = policy;
    let mut wb = Workbook::new_with_config(cfg);
    wb.add_sheet("S").unwrap();
    wb.set_value(
        "S",
        1,
        1,
        LiteralValue::Date(NaiveDate::from_ymd_opt(2024, 12, 1).unwrap()),
    )
    .unwrap();
    wb.set_value("S", 1, 2, LiteralValue::Text("x".into()))
        .unwrap();
    wb
}

#[test]
fn per_read_egress_overrides_the_configured_policy_for_that_read_only() {
    let date = LiteralValue::Date(NaiveDate::from_ymd_opt(2024, 12, 1).unwrap());
    let serial = LiteralValue::Number(45_627.0);

    let native = workbook(TemporalEgress::Native);
    assert_eq!(native.get_value("S", 1, 1), Some(date.clone()));
    assert_eq!(
        native
            .get_value_with_temporal_egress("S", 1, 1, TemporalEgress::Serial)
            .unwrap(),
        Some(serial.clone())
    );
    assert_eq!(native.get_value("S", 1, 1), Some(date.clone()));

    let serial_wb = workbook(TemporalEgress::Serial);
    assert_eq!(serial_wb.get_value("S", 1, 1), Some(serial.clone()));
    assert_eq!(
        serial_wb
            .get_value_with_temporal_egress("S", 1, 1, TemporalEgress::Native)
            .unwrap(),
        Some(date)
    );
    assert_eq!(serial_wb.get_value("S", 1, 1), Some(serial));

    // Non-temporal values and blanks are unaffected by the policy.
    for policy in [TemporalEgress::Native, TemporalEgress::Serial] {
        assert_eq!(
            native
                .get_value_with_temporal_egress("S", 1, 2, policy)
                .unwrap(),
            Some(LiteralValue::Text("x".into()))
        );
        assert_eq!(
            native
                .get_value_with_temporal_egress("S", 9, 9, policy)
                .unwrap(),
            None
        );
    }
}
