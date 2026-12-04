//! `repair_formula`: append-only repair of a typed formula that does not
//! parse. The cases come from typing each formula into Google Sheets and Quip
//! and committing it; the comments note where Sheets differs.

use formualizer_parse::{
    FormulaDialect, FormulaRepair, UnrepairableReason, parse, repair_formula,
    repair_formula_with_dialect,
};

const CORPUS: &str = include_str!("data/tokenizer_corpus.txt");

fn repaired(formula: &str) -> Result<String, String> {
    match repair_formula(formula) {
        FormulaRepair::Repaired {
            formula, appended, ..
        } => {
            assert!(formula.ends_with(&appended));
            Ok(formula)
        }
        other => Err(format!("{other:?}")),
    }
}

fn reason(formula: &str) -> Result<UnrepairableReason, String> {
    match repair_formula(formula) {
        FormulaRepair::Unrepairable { reason, .. } => Ok(reason),
        other => Err(format!("{other:?}")),
    }
}

#[test]
fn unclosed_parens_braces_and_strings_are_closed_innermost_first() {
    let cases = [
        ("=SUM(A1", "=SUM(A1)"),
        ("=SUM(1,2", "=SUM(1,2)"),
        ("=(1+2", "=(1+2)"),
        ("=SUM(Sheet2!A:A", "=SUM(Sheet2!A:A)"),
        ("=SUM(A1:B", "=SUM(A1:B)"),
        ("=SUM(1 ", "=SUM(1 )"),
        ("=SUM(A1 B1", "=SUM(A1 B1)"),
        ("=SUM(MAX(1,2", "=SUM(MAX(1,2))"),
        ("=IF(A1,SUM(B1", "=IF(A1,SUM(B1))"),
        ("=SUM((1", "=SUM((1))"),
        // Sheets also drops the redundant pair: `=(1+2)`.
        ("=((1+2", "=((1+2))"),
        ("=IF(1>0,\"y\",\"n\"", "=IF(1>0,\"y\",\"n\")"),
        ("=SUM(", "=SUM()"),
        ("=IF(", "=IF()"),
        ("=NOT(", "=NOT()"),
        ("=SUM(1,", "=SUM(1,)"),
        ("=SUM(A1,", "=SUM(A1,)"),
        ("=SUM(1)+(2", "=SUM(1)+(2)"),
        ("=LET(x,1,x", "=LET(x,1,x)"),
        ("=\"abc", "=\"abc\""),
        ("=CONCAT(\"a\",\"b", "=CONCAT(\"a\",\"b\")"),
        ("=SUM(1,\"a", "=SUM(1,\"a\")"),
        // The paren is inside the string. Quip stores `=SUM("a))`.
        ("=SUM(\"a)", "=SUM(\"a)\")"),
        ("=LEN(\"(", "=LEN(\"(\")"),
        // Sheets does not close `{`: it stores `={1,2` and `=SUM({1,2)`.
        ("={1,2", "={1,2}"),
        ("=SUM({1,2", "=SUM({1,2})"),
        ("={1,\"a", "={1,\"a\"}"),
        // Byte offsets past a non-ASCII sheet name.
        ("=SUM('Ünïcode'!A1", "=SUM('Ünïcode'!A1)"),
    ];
    let mut wrong = Vec::new();
    for (input, expected) in cases {
        match repaired(input) {
            Ok(got) if got == expected => {}
            Ok(got) => wrong.push(format!("{input}: repaired to {got}, expected {expected}")),
            Err(got) => wrong.push(format!("{input}: {got}, expected {expected}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn formulas_that_parse_are_valid() {
    for formula in [
        "=LEN(\"(\")",
        "=\"(\"",
        "=SUM(AVERAGE)",
        "=FOO(1)",
        "=1/0",
        "=1++2",
        "=1%",
        "=#REF!",
        "=#N/A",
        "={1,2}",
        "=SUM()",
        "=SUM(1,)",
        "=SUM(,1)",
        "=A1:B",
        "=Sheet1!MyName",
        "=Table1[Col]",
        "=[@Col]",
    ] {
        assert_eq!(repair_formula(formula), FormulaRepair::Valid, "{formula}");
    }
}

#[test]
fn text_without_a_leading_equals_is_not_a_formula() {
    for text in ["SUM(1)", "", " =1", "abc"] {
        assert_eq!(repair_formula(text), FormulaRepair::NotFormula, "{text:?}");
    }
}

#[test]
fn unrepairable_formulas_report_why() {
    use UnrepairableReason::*;
    let cases = [
        // Sheets refuses these with "There was a problem".
        ("=", Empty),
        ("= ", Empty),
        ("=1+", TrailingOperator),
        ("=1*", TrailingOperator),
        ("=1/", TrailingOperator),
        ("=-", TrailingOperator),
        ("=\"a\"&", TrailingOperator),
        ("='Sheet1'!A1+", TrailingOperator),
        ("='Ünïcode'!A1+", TrailingOperator),
        ("=SUM(1))", UnmatchedCloser),
        ("=1)", UnmatchedCloser),
        ("=SUM(A1))+1", UnmatchedCloser),
        ("=SUM(1,2))", UnmatchedCloser),
        ("=,", Syntax),
        ("=SUM('My Sheet", UnterminatedQuotedName),
        // Sheets stores these, most as `#ERROR!`.
        ("=@", TrailingOperator),
        ("=SUM(1+", TrailingOperator),
        ("=1]", UnmatchedCloser),
        ("=A1]", UnmatchedCloser),
        ("=SUM(1,2]", UnmatchedCloser),
        ("=(1}", UnmatchedCloser),
        ("=[", UnmatchedBracket),
        ("=Table1[Col", UnmatchedBracket),
        ("='abc", UnterminatedQuotedName),
        ("=#BAD", InvalidErrorLiteral),
        ("=A1:", InvalidReference),
        ("=SUM(A1:", InvalidReference),
        ("=Sheet1!", InvalidReference),
        ("='My Sheet'!", InvalidReference),
        ("=Sheet1!+1", InvalidReference),
        ("='abc'", InvalidReference),
        ("=1+*2", Syntax),
        ("=1 2", Syntax),
        ("=%", Syntax),
        ("=(", Syntax),
        ("=((", Syntax),
        ("=SUM((", Syntax),
        ("=1+(", Syntax),
        ("=-(", Syntax),
        // `;` is not an argument separator in the Excel dialect. Sheets
        // rewrites it to `,`; that is locale behavior, not a repair.
        ("=SUM(1;2", Syntax),
    ];
    let mut wrong = Vec::new();
    for (input, expected) in cases {
        match reason(input) {
            Ok(got) if got == expected => {}
            Ok(got) => wrong.push(format!("{input}: {got:?}, expected {expected:?}")),
            Err(got) => wrong.push(format!("{input}: {got}, expected {expected:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn spans_are_utf8_byte_offsets_into_the_input() {
    let span = |formula: &str| match repair_formula(formula) {
        FormulaRepair::Unrepairable { span, .. } => span,
        other => panic!("{formula}: {other:?}"),
    };
    // `Ü`, `ï` are two bytes each: the `+` is at byte 15.
    assert_eq!(span("='Ünïcode'!A1+"), Some((15, 16)));
    assert_eq!(span("=SUM(1))"), Some((7, 8)));
    assert_eq!(span("=A1]"), Some((3, 4)));
    assert_eq!(span("=SUM('My Sheet"), Some((5, 14)));
    assert_eq!(span("=SUM(1+"), Some((6, 7)));
    // An invalid reference names its operand.
    assert_eq!(span("=Sheet1!"), Some((1, 8)));
    assert_eq!(span("=A1:"), Some((1, 4)));
    assert_eq!(span("=SUM(A1:"), Some((5, 8)));
    assert_eq!(span("='abc'+1"), Some((1, 6)));
}

#[test]
fn a_source_over_the_limit_is_limit_exceeded() {
    let long = format!("=SUM({}", "1,".repeat(40_000));
    assert_eq!(reason(&long), Ok(UnrepairableReason::LimitExceeded));
}

#[test]
fn the_dialect_decides_the_argument_separator() {
    match repair_formula_with_dialect("=SUM(1;2", FormulaDialect::OpenFormula) {
        FormulaRepair::Repaired {
            formula, appended, ..
        } => assert_eq!((formula.as_str(), appended.as_str()), ("=SUM(1;2)", ")")),
        other => panic!("{other:?}"),
    }
}

/// `Valid` exactly when the formula parses; a repair is the input plus the
/// appended closers and parses. Over the tokenizer corpus, every prefix of
/// each formula, and pseudo-random formulas.
#[test]
fn repair_agrees_with_the_parser() {
    let mut inputs: Vec<String> = Vec::new();
    for line in CORPUS.lines().filter(|line| line.starts_with('=')) {
        inputs.push(line.to_string());
        for (index, _) in line.char_indices().skip(1) {
            inputs.extend(line.get(..index).map(str::to_string));
        }
    }
    let alphabet: Vec<char> = "=(){}[]!#+-*/^&<>,;:.A1B2$%@ '\"SUM(".chars().collect();
    let mut state = 0x5EED_F00D_u64;
    for _ in 0..2_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let len = (state % 24) as usize + 1;
        let mut formula = String::from("=");
        let mut cursor = state;
        for _ in 0..len {
            cursor ^= cursor << 5;
            cursor ^= cursor >> 3;
            cursor ^= cursor << 7;
            formula.push(alphabet[(cursor as usize) % alphabet.len()]);
        }
        inputs.push(formula);
    }

    let (mut valid, mut repairs, mut refusals) = (0, 0, 0);
    for input in &inputs {
        let parses = parse(input).is_ok();
        match repair_formula(input) {
            FormulaRepair::Valid => {
                valid += 1;
                assert!(parses, "{input}: Valid but does not parse");
            }
            FormulaRepair::NotFormula => assert!(!input.starts_with('='), "{input}"),
            FormulaRepair::Repaired {
                formula, appended, ..
            } => {
                repairs += 1;
                assert!(!parses, "{input}: parses but was repaired");
                assert_eq!(formula, format!("{input}{appended}"), "{input}");
                assert!(!appended.is_empty(), "{input}");
                assert!(
                    appended.chars().all(|c| matches!(c, ')' | '}' | '"')),
                    "{input}: appended {appended:?}"
                );
                assert!(parse(&formula).is_ok(), "{input}: {formula} does not parse");
            }
            FormulaRepair::Unrepairable { span, .. } => {
                refusals += 1;
                assert!(!parses, "{input}: parses but is unrepairable");
                if let Some((start, end)) = span {
                    assert!(start <= end && end <= input.len(), "{input}: {span:?}");
                    assert!(input.is_char_boundary(start) && input.is_char_boundary(end));
                }
            }
            other => panic!("{input}: {other:?}"),
        }
    }
    eprintln!(
        "{} inputs: {valid} valid, {repairs} repaired, {refusals} unrepairable",
        inputs.len()
    );
    assert!(valid > 500 && repairs > 500 && refusals > 500);
}

/// Callers refuse a commit on some reasons and store the formula on others,
/// so a reason that moves between these groups changes what users can enter.
/// This pins the boundary of the three most common refusal reasons.
#[test]
fn refusal_reasons_are_stable() {
    use UnrepairableReason::*;
    for (formula, expected) in [
        ("=", Empty),
        ("= ", Empty),
        ("=1+", TrailingOperator),
        ("=\"a\"&", TrailingOperator),
        ("=SUM(1))", UnmatchedCloser),
        ("=1)", UnmatchedCloser),
        ("=A1]", UnmatchedCloser),
    ] {
        assert_eq!(reason(formula), Ok(expected), "{formula}");
    }
    for formula in ["=1+*2", "=A1:", "=Sheet1!", "=1 2", "=%", "=[", "=#BAD"] {
        let got = reason(formula).unwrap_or_else(|other| panic!("{formula}: {other}"));
        assert!(
            !matches!(got, Empty | TrailingOperator | UnmatchedCloser),
            "{formula}: {got:?}"
        );
    }
}
