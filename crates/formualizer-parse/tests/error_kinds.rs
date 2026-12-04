//! `ParserError::kind` and `TokenizerError::kind` classify a failure without
//! matching its message.

use formualizer_parse::parser::ParserError;
use formualizer_parse::{ParserErrorKind, Tokenizer, TokenizerError, parse};

#[test]
fn every_parse_failure_reports_its_kind() {
    use ParserErrorKind::*;
    let cases: &[(&str, ParserErrorKind)] = &[
        ("=", Empty),
        ("= ", Empty),
        ("=1+", UnexpectedEnd),
        ("=-", UnexpectedEnd),
        ("=@", UnexpectedEnd),
        ("=\"a\"&", UnexpectedEnd),
        ("=1+*2", UnexpectedToken),
        ("=1 2", UnexpectedToken),
        ("=%", UnexpectedToken),
        ("=,", UnexpectedToken),
        ("=SUM(1;2)", UnexpectedToken),
        ("=SUM(1+)", UnexpectedToken),
        ("=()", UnexpectedToken),
        ("=SUM(A1", UnmatchedOpener),
        ("={1,2", UnmatchedOpener),
        ("=SUM(1))", UnmatchedCloser),
        ("=1)", UnmatchedCloser),
        ("=A1]", UnmatchedCloser),
        ("=(1}", MismatchedPair),
        ("=\"abc", UnterminatedString),
        ("='Sheet", UnterminatedString),
        ("=[", UnmatchedBracket),
        ("=Table1[Col", UnmatchedBracket),
        ("=#BAD", InvalidErrorLiteral),
        ("=A1:", InvalidReference),
        ("=SUM(A1:)", InvalidReference),
        ("=Sheet1!", InvalidReference),
        ("='abc'", InvalidReference),
        ("={1,2;3}", RaggedArray),
    ];
    let mut wrong = Vec::new();
    for &(formula, kind) in cases {
        match parse(formula) {
            Ok(ast) => wrong.push(format!("{formula}: parsed as {ast:?}")),
            Err(error) if error.kind != kind => {
                wrong.push(format!(
                    "{formula}: {:?}, expected {kind:?} ({error})",
                    error.kind
                ));
            }
            Err(_) => {}
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn limits_report_limit_exceeded() {
    let long = format!("={}", "1+".repeat(40_000)) + "1";
    assert_eq!(
        parse(&long).unwrap_err().kind,
        ParserErrorKind::LimitExceeded
    );

    let deep = format!("={}1{}", "(".repeat(200), ")".repeat(200));
    assert_eq!(
        parse(&deep).unwrap_err().kind,
        ParserErrorKind::LimitExceeded
    );
}

#[test]
fn tokenizer_errors_carry_the_same_kind() {
    for (formula, kind) in [
        ("=SUM(A1", ParserErrorKind::UnmatchedOpener),
        ("=1)", ParserErrorKind::UnmatchedCloser),
        ("=\"abc", ParserErrorKind::UnterminatedString),
        ("=#BAD", ParserErrorKind::InvalidErrorLiteral),
    ] {
        match Tokenizer::new(formula) {
            Ok(_) => panic!("{formula} tokenized"),
            Err(error) => assert_eq!(error.kind, kind, "{formula}: {error}"),
        }
    }
}

#[test]
fn kind_names_are_snake_case() {
    assert_eq!(ParserErrorKind::UnexpectedEnd.as_str(), "unexpected_end");
    assert_eq!(
        ParserErrorKind::InvalidReference.as_str(),
        "invalid_reference"
    );
}

#[test]
fn errors_are_built_with_constructors() {
    let error = ParserError::new(ParserErrorKind::UnexpectedEnd, "end", Some(3));
    assert_eq!(
        (error.kind, error.message.as_str(), error.position),
        (ParserErrorKind::UnexpectedEnd, "end", Some(3))
    );
    let error = TokenizerError::new(ParserErrorKind::UnmatchedCloser, "closer", 2);
    let ParserError { kind, .. } = ParserError::from(error);
    assert_eq!(kind, ParserErrorKind::UnmatchedCloser);
}
