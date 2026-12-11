//! Sheet renames re-spell the qualifier of sheet-qualified defined names
//! (`Sheet1!Tax`, `'Q1 Sales'!Tax`), which the parser keeps inside
//! `ReferenceType::NamedRange`.

use formualizer_parse::parser::{ASTNode, ReferenceType};
use formualizer_parse::{canonical_formula, parse};

fn names_of(ast: &ASTNode) -> Vec<String> {
    ast.get_dependencies()
        .into_iter()
        .filter_map(|reference| match reference {
            ReferenceType::NamedRange(name) => Some(name.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn rename_respells_qualifier_quoting_as_needed() {
    let mut ast =
        parse("=Sheet1!Tax+'SHEET1'!Rate+Tax+Other!Tax+'O''Brien'!Rate+Sheet1!A1").unwrap();

    ast.update_sheet_references(Some("Sheet1"), "Q1 Sales");
    assert_eq!(
        names_of(&ast),
        [
            "'Q1 Sales'!Tax",
            "'Q1 Sales'!Rate",
            "Tax",
            "Other!Tax",
            "'O''Brien'!Rate"
        ]
    );
    assert_eq!(
        canonical_formula(&ast),
        "='Q1 Sales'!Tax + 'Q1 Sales'!Rate + Tax + Other!Tax + 'O''Brien'!Rate + 'Q1 Sales'!A1"
    );

    ast.update_sheet_references(Some("Q1 Sales"), "Data");
    assert_eq!(
        names_of(&ast),
        [
            "Data!Tax",
            "Data!Rate",
            "Tax",
            "Other!Tax",
            "'O''Brien'!Rate"
        ]
    );

    ast.update_sheet_references(Some("O'Brien"), "O'Neil's");
    assert_eq!(
        names_of(&ast),
        [
            "Data!Tax",
            "Data!Rate",
            "Tax",
            "Other!Tax",
            "'O''Neil''s'!Rate"
        ]
    );
}

#[test]
fn global_rename_touches_qualifiers_but_not_bare_names() {
    let mut ast = parse("=Sheet1!Tax+Tax+SUM(Other!Rate)").unwrap();
    ast.update_sheet_references(None, "Data");
    assert_eq!(names_of(&ast), ["Data!Tax", "Tax", "Data!Rate"]);
}

#[test]
fn rename_leaves_external_and_unrelated_names_alone() {
    let mut ast = parse("=[1]Sheet1!Tax+Sheet2!Tax+Tax").unwrap();
    let before = ast.clone();
    ast.update_sheet_references(Some("Sheet1"), "Data");
    assert_eq!(ast, before);
}

#[test]
fn respelled_names_parse_back_to_the_same_name() {
    for sheet in ["Data", "Q1 Sales", "O'Brien", "2024", "_tmp", "Été", "a-b"] {
        let mut ast = parse("=Sheet1!Tax").unwrap();
        ast.update_sheet_references(Some("Sheet1"), sheet);
        let [spelled] = names_of(&ast).try_into().unwrap();
        let reparsed = parse(format!("={spelled}")).unwrap();
        assert_eq!(
            names_of(&reparsed),
            std::slice::from_ref(&spelled),
            "{sheet}"
        );

        // And renaming back restores the original spelling.
        let mut back = reparsed;
        back.update_sheet_references(Some(sheet), "Sheet1");
        assert_eq!(names_of(&back), ["Sheet1!Tax"], "{sheet}");
    }
}
