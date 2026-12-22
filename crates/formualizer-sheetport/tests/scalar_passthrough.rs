use formualizer_common::LiteralValue;
use formualizer_sheetport::{
    InputUpdate, ManifestBindings, PortValue, SheetPort, SheetPortError, SheetPortSession,
};
use formualizer_workbook::Workbook;
use sheetport_spec::{Manifest, Schema, ValueType};

const YAML: &str = r#"
spec: fio
spec_version: "0.3.0"
manifest:
  id: scalar-test
  name: Scalar Test
  workbook:
    uri: memory://scalar.xlsx
    locale: en-US
    date_system: 1900
ports:
  - id: mixed
    dir: in
    shape: scalar
    location: { a1: Sheet!A1 }
    schema: { type: number }
  - id: strict
    dir: in
    shape: scalar
    location: { a1: Sheet!B1 }
    schema: { type: number }
  - id: result
    dir: out
    shape: scalar
    location: { a1: Sheet!C1 }
    schema: { type: date }
"#;

fn workbook() -> Workbook {
    let mut wb = Workbook::new();
    wb.add_sheet("Sheet").unwrap();
    wb.set_value("Sheet", 1, 2, LiteralValue::Number(1.))
        .unwrap();
    wb.set_value("Sheet", 1, 3, LiteralValue::Number(45000.))
        .unwrap();
    wb
}

fn update(id: &str, value: LiteralValue) -> InputUpdate {
    let mut update = InputUpdate::new();
    update.insert(id, PortValue::Scalar(value));
    update
}

#[test]
fn passthrough_is_per_port_and_persists_across_session_calls() {
    let bindings = ManifestBindings::new(Manifest::from_yaml_str(YAML).unwrap())
        .unwrap()
        .with_scalar_passthrough("mixed")
        .unwrap()
        .with_scalar_passthrough("result")
        .unwrap();
    let mut session = SheetPortSession::from_parts(workbook(), bindings).unwrap();
    for value in [
        LiteralValue::Text("004".into()),
        LiteralValue::Boolean(true),
        LiteralValue::Number(4.),
    ] {
        session
            .write_inputs(update("mixed", value.clone()))
            .unwrap();
        assert_eq!(
            session
                .read_inputs()
                .unwrap()
                .get("mixed")
                .unwrap()
                .as_scalar(),
            Some(&value)
        );
    }
    assert_eq!(
        session
            .read_outputs()
            .unwrap()
            .get("result")
            .unwrap()
            .as_scalar(),
        Some(&LiteralValue::Number(45000.))
    );
    for value in [
        LiteralValue::Empty,
        LiteralValue::Pending,
        LiteralValue::Array(vec![vec![LiteralValue::Boolean(true)]]),
    ] {
        assert!(matches!(
            session.write_inputs(update("mixed", value)),
            Err(SheetPortError::ConstraintViolation { .. })
        ));
    }
    assert!(matches!(
        session.write_inputs(update("strict", LiteralValue::Boolean(false))),
        Err(SheetPortError::ConstraintViolation { .. })
    ));
}

#[test]
fn default_checks_declared_types_on_read_and_write() {
    let mut wb = workbook();
    wb.set_value("Sheet", 1, 1, LiteralValue::Boolean(true))
        .unwrap();
    let mut port = SheetPort::new(&mut wb, Manifest::from_yaml_str(YAML).unwrap()).unwrap();
    assert!(matches!(
        port.read_inputs(),
        Err(SheetPortError::ConstraintViolation { .. })
    ));
    assert!(matches!(
        port.write_inputs(update("mixed", LiteralValue::Text("004".into()))),
        Err(SheetPortError::ConstraintViolation { .. })
    ));
    assert!(matches!(
        port.read_outputs()
            .unwrap()
            .get("result")
            .unwrap()
            .as_scalar(),
        Some(LiteralValue::Date(_))
    ));
}

#[test]
fn passthrough_keeps_constraints_and_rejects_unknown_ports() {
    let mut manifest = Manifest::from_yaml_str(YAML).unwrap();
    manifest.ports[0].constraints = Some(sheetport_spec::Constraints {
        min: Some(1.),
        ..Default::default()
    });
    let bindings = ManifestBindings::new(manifest).unwrap();
    assert!(bindings.clone().with_scalar_passthrough("missing").is_err());
    let mut wb = workbook();
    let mut port =
        SheetPort::from_bindings(&mut wb, bindings.with_scalar_passthrough("mixed").unwrap())
            .unwrap();
    assert!(matches!(
        port.write_inputs(update("mixed", LiteralValue::Number(0.))),
        Err(SheetPortError::ConstraintViolation { .. })
    ));
}

// This external crate must still compile with the six 0.3 variants.
fn type_name(value: ValueType) -> &'static str {
    match value {
        ValueType::Number => "number",
        ValueType::String => "string",
        ValueType::Integer => "integer",
        ValueType::Boolean => "boolean",
        ValueType::Date => "date",
        ValueType::Datetime => "datetime",
    }
}

#[test]
fn unchanged_03_reader_round_trips_the_original_contract() {
    let manifest = Manifest::from_yaml_str(YAML).unwrap();
    let original = manifest.to_yaml().unwrap();
    let bindings = ManifestBindings::new(manifest)
        .unwrap()
        .with_scalar_passthrough("mixed")
        .unwrap();
    let wire = bindings.manifest().to_yaml().unwrap();
    assert_eq!(wire, original);
    let decoded = Manifest::from_yaml_str(&wire).unwrap();
    decoded.validate().unwrap();
    let Schema::Scalar(schema) = &decoded.ports[0].schema else {
        panic!("expected scalar")
    };
    assert_eq!(type_name(schema.value_type), "number");
    let mut wb = workbook();
    let mut rebound = SheetPort::new(&mut wb, decoded).unwrap();
    assert!(
        rebound
            .write_inputs(update("mixed", LiteralValue::Boolean(true)))
            .is_err()
    );
}

#[test]
fn passthrough_rejects_table_ports() {
    let yaml = include_str!("../../sheetport-spec/tests/fixtures/supply_planning.yaml");
    let bindings = ManifestBindings::new(Manifest::from_yaml_str(yaml).unwrap()).unwrap();
    assert!(bindings.with_scalar_passthrough("sku_inventory").is_err());
}
