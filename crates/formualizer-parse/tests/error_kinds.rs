//! `ParserDiagnostic::kind` and `TokenizerDiagnostic::kind` classify a failure without
//! matching its message.

use formualizer_parse::parser::ParserDiagnostic;
use formualizer_parse::{ParserErrorKind, Tokenizer, TokenizerDiagnostic, parse_diagnostic};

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
        match parse_diagnostic(formula) {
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
        parse_diagnostic(&long).unwrap_err().kind,
        ParserErrorKind::LimitExceeded
    );

    let deep = format!("={}1{}", "(".repeat(200), ")".repeat(200));
    assert_eq!(
        parse_diagnostic(&deep).unwrap_err().kind,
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
        match Tokenizer::new_diagnostic(formula) {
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
    let error = ParserDiagnostic::new(ParserErrorKind::UnexpectedEnd, "end", Some(3));
    assert_eq!(
        (error.kind, error.message.as_str(), error.position),
        (ParserErrorKind::UnexpectedEnd, "end", Some(3))
    );
    let error = TokenizerDiagnostic::new(ParserErrorKind::UnmatchedCloser, "closer", 2);
    let ParserDiagnostic { kind, .. } = ParserDiagnostic::from(error);
    assert_eq!(kind, ParserErrorKind::UnmatchedCloser);
}

#[test]
fn diagnostics_keep_legacy_errors_and_batch_results() {
    use formualizer_parse::{
        FormulaDialect, Parser, TokenStream, parse_with_dialect, parser::BatchParser,
    };

    for dialect in [FormulaDialect::Excel, FormulaDialect::OpenFormula] {
        let mut batch = BatchParser::builder().dialect(dialect).build();
        for formula in ["=1+", "=)", "=\"é\"&", "=SUM(1", "=1+*2"] {
            let old = parse_with_dialect(formula, dialect).unwrap_err();
            let diagnostic = Parser::builder()
                .dialect(dialect)
                .parse_diagnostic(formula)
                .unwrap_err();
            assert_eq!(diagnostic.to_string(), old.to_string());
            let kind = diagnostic.kind;
            let converted = diagnostic.into_error();
            assert_eq!(
                (converted.message, converted.position),
                (old.message, old.position)
            );
            for _ in 0..2 {
                assert_eq!(batch.parse_diagnostic(formula).unwrap_err().kind, kind);
            }
        }
        let lexical = Tokenizer::new_diagnostic_with_dialect("=)", dialect)
            .err()
            .unwrap();
        let stream_error = TokenStream::new_diagnostic_with_dialect("=)", dialect)
            .err()
            .unwrap();
        assert_eq!(lexical.kind, stream_error.kind);
        assert_eq!(
            lexical.to_string(),
            Tokenizer::new_with_dialect("=)", dialect)
                .err()
                .unwrap()
                .to_string()
        );
        let converted = lexical.into_error();
        assert_eq!(
            (converted.message, converted.pos),
            (stream_error.message, stream_error.pos)
        );
    }
}

#[test]
fn diagnostics_distinguish_invalid_streams_and_limits() {
    use formualizer_parse::{Parser, ParserLimits, TokenStream};
    let mut stream = TokenStream::new("=1").unwrap();
    stream.spans[0].start = usize::MAX;
    let mut parser = Parser::from_token_stream(&stream);
    assert_eq!(
        parser.parse_diagnostic().unwrap_err().kind,
        ParserErrorKind::Other
    );
    assert_eq!(
        parser.parse().unwrap_err().message,
        "Invalid external token span sequence"
    );
    for limits in [
        ParserLimits::default().with_source_bytes(2),
        ParserLimits::default().with_tokens(1),
        ParserLimits::default().with_ast_nodes(1),
        ParserLimits::default().with_ast_height(1),
        ParserLimits::default().with_pratt_frames(1),
    ] {
        let result = Parser::builder().limits(limits).parse_diagnostic("=1+2");
        assert_eq!(result.unwrap_err().kind, ParserErrorKind::LimitExceeded);
    }
    let rejected = TokenStream::new_best_effort(&"=".repeat(65_537));
    let err = Parser::from_token_stream(&rejected)
        .parse_diagnostic()
        .unwrap_err();
    assert_eq!(err.kind, ParserErrorKind::LimitExceeded);
}
