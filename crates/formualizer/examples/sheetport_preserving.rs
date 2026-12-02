//! A SheetPort session that saves back into the workbook it was opened from,
//! shown in the SheetPort README; run by `tests/examples.rs`.

/// A model to open: `B1` is the input, `B2` the output and `B3` a formula no
/// port names. Any `.xlsx` the source-preserving reader admits will do.
fn write_model(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut model = formualizer::Workbook::new();
    model.add_sheet("Model")?;
    model.set_value("Model", 1, 2, formualizer::LiteralValue::Number(100.0))?;
    model.set_formula("Model", 2, 2, "=B1*1.2")?;
    model.set_formula("Model", 3, 2, "=B2+1")?;
    std::fs::write(path, model.to_xlsx_bytes()?)?;
    Ok(())
}

pub fn main() -> Result<(), Box<dyn std::error::Error>> {
    use formualizer::sheetport_spec::{Manifest, Port, ValueType};

    let dir = std::env::temp_dir().join(format!(
        "formualizer-sheetport-preserving-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir)?;
    let (input, output) = (dir.join("model.xlsx"), dir.join("model.out.xlsx"));
    write_model(&input)?;
    let manifest = Manifest::new("model")
        .port(Port::input("net", "Model!B1", ValueType::Number))
        .port(Port::output("gross", "Model!B2", ValueType::Number));

    // region readme
    use formualizer::sheetport::{EvalOptions, InputUpdate, SheetPortSession};
    use formualizer::{LiteralValue, Workbook, XlsxRecalculateOptions};

    // The workbook keeps the package it was opened from.
    let workbook = Workbook::open_preserving_file(&input, XlsxRecalculateOptions::workbook())?;
    let mut session = SheetPortSession::new(workbook, manifest)?;
    session.write_inputs(InputUpdate::from_iter([(
        "net",
        LiteralValue::Number(250.0),
    )]))?;
    // The output ports and the cells they read: enough for the outputs.
    let outputs = session.evaluate_once(EvalOptions::default())?;
    // A save needs every formula current: one full pass computes the rest.
    session.workbook_mut().evaluate_all()?;
    // The source package, with the written inputs and the recalculated values.
    session.workbook().save_preserving(&output)?;
    // endregion

    let gross = outputs.get("gross").and_then(|value| value.as_scalar());
    assert_eq!(gross, Some(&LiteralValue::Number(300.0)));

    // The saved file holds the input, and a current value for the formula
    // that `evaluate_once` had no reason to compute.
    let mut saved = Workbook::open_preserving_file(&output, XlsxRecalculateOptions::workbook())?;
    assert_eq!(saved.evaluate_all()?.computed_vertices, 2);
    assert_eq!(
        saved.get_value("Model", 1, 2),
        Some(LiteralValue::Number(250.0))
    );
    assert_eq!(
        saved.get_value("Model", 3, 2),
        Some(LiteralValue::Number(301.0))
    );
    // Nothing changed since that pass: the save is the file it was opened from.
    assert!(saved.to_preserved_xlsx_bytes()?.bytes == std::fs::read(&output)?);

    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
