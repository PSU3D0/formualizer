//! Compile as a downstream crate so new fields or non-exhaustive markers break this test.
use formualizer_parse::{ASTNode, FormulaDialect, Parser, TokenStream, Tokenizer, parse};
use formualizer_parse::{parser::ParserError, tokenizer::TokenizerError};

#[test]
fn downstream_errors() {
    let ParserError { message, position } = ParserError {
        message: "x".into(),
        position: Some(1),
    };
    let TokenizerError { message, pos } = TokenizerError {
        message,
        pos: position.unwrap(),
    };
    assert_eq!((message.as_str(), pos), ("x", 1));
}

#[test]
fn downstream_signatures_and_messages() {
    for dialect in [FormulaDialect::Excel, FormulaDialect::OpenFormula] {
        let constructor: Result<Parser, TokenizerError> = Parser::new_with_dialect("=1+", dialect);
        let result: Result<ASTNode, ParserError> = constructor.unwrap().parse();
        let error = result.unwrap_err();
        assert_eq!(error.position, Some(3));
        assert_eq!(
            error.to_string(),
            "ParserError at position 3: Unexpected end of tokens"
        );
        match dialect {
            FormulaDialect::Excel => assert_eq!(parse("=1+").unwrap_err().message, error.message),
            FormulaDialect::OpenFormula => assert!(parse("=1").is_ok()),
        }
    }
    let stream: Result<TokenStream, TokenizerError> = TokenStream::new("=)");
    let tokenizer: Result<Tokenizer, TokenizerError> = Tokenizer::new("=)");
    let converted = ParserError::from(stream.err().unwrap());
    let lexical = tokenizer.err().unwrap();
    assert_eq!(converted.position, Some(lexical.pos));
    assert_eq!(converted.message, lexical.message);
    assert_eq!(converted.to_string(), parse("=)").unwrap_err().to_string());
    let _: Result<Parser, TokenizerError> = Parser::try_from_formula("=1");
    let _: Result<Parser, TokenizerError> = Parser::builder().build("=1");
    let _: Result<ASTNode, ParserError> = Parser::builder().parse("=1");
    let _: Result<ASTNode, ParserError> = "=1".parse();
}
