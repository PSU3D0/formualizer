#[path = "../examples/sheetport_quickstart.rs"]
mod sheetport_quickstart;

#[test]
fn sheetport_quickstart_example() {
    sheetport_quickstart::main().unwrap();
}

#[cfg(feature = "xlsx-recalc")]
#[path = "../examples/sheetport_preserving.rs"]
mod sheetport_preserving;

#[cfg(feature = "xlsx-recalc")]
#[test]
fn sheetport_preserving_example() {
    sheetport_preserving::main().unwrap();
}
