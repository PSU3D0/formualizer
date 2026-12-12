//! A defined name cannot contain `]`, `!` or `'`. Text that would need one of
//! them to be a name is a syntax error, not a `NamedRange`.

use formualizer_parse::{RecoveryAction, TokenStream, Tokenizer, parse};

#[test]
fn closing_bracket_outside_a_bracket_is_an_error() {
    for formula in ["=1]", "=A1]", "=SUM(1,2])", "=SUM(1,2]", "=A1]+1", "=]"] {
        assert!(
            parse(formula).is_err(),
            "{formula} parsed: {:?}",
            parse(formula)
        );
    }
    match Tokenizer::new("=A1]") {
        Ok(_) => panic!("=A1] tokenized"),
        Err(error) => assert_eq!(error.pos, 3, "{error:?}"),
    }
}

#[test]
fn best_effort_skips_a_stray_closing_bracket() {
    let stream = TokenStream::new_best_effort("=A1]");
    let diagnostics = stream.diagnostics();
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].recovery,
        RecoveryAction::SkippedUnmatchedCloser
    );
    assert_eq!((diagnostics[0].span.start, diagnostics[0].span.end), (3, 4));
    assert_eq!(stream.render_formula(), "=A1]");
}

#[test]
fn sheet_qualifier_with_no_reference_is_an_error() {
    for formula in [
        "=Sheet1!",
        "='My Sheet'!",
        "=Sheet1!+1",
        "=SUM(Sheet1!)",
        "=[1]Sheet1!",
    ] {
        assert!(
            parse(formula).is_err(),
            "{formula} parsed: {:?}",
            parse(formula)
        );
    }
}

#[test]
fn quoted_name_with_no_reference_is_an_error() {
    for formula in ["='abc'", "='It''s'", "=SUM('My Sheet')", "='abc'+1"] {
        assert!(
            parse(formula).is_err(),
            "{formula} parsed: {:?}",
            parse(formula)
        );
    }
}

#[test]
fn names_qualifiers_and_brackets_that_are_valid_still_parse() {
    for formula in [
        "=MyName",
        "=Sheet1!MyName",
        "='My Sheet'!MyName",
        "='My Sheet'!A1",
        "='It''s'!A1:B2",
        "=Sheet1:Sheet3!A1",
        "=[1]Sheet1!A1",
        "=[1]!MyName",
        "=[0]!MyName",
        "='[Book.xlsx]Sheet 1'!A1",
        "=Table1[Col]",
        "=Table1[[#This Row],[Col]]",
        "=Table1[Col ']]",
        "=[@Col]",
        "=[@[Col Name]]",
        "=R[1]C[2]",
        "=\"a]\"",
        "=\"Sheet1!\"",
        "=\"'abc'\"",
        "=SUM(Sheet2!A:A)",
    ] {
        if let Err(error) = parse(formula) {
            panic!("{formula} no longer parses: {error}");
        }
    }
}
