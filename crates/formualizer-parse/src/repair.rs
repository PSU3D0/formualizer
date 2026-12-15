//! Append-only repair of a typed formula that does not parse.
//!
//! Spreadsheet editors close what the user left open when a formula is
//! committed: `=SUM(A1` becomes `=SUM(A1)`. [`repair_formula`] finds what is
//! unclosed with the best-effort tokenizer, so a paren inside a string
//! (`=LEN("(")`) is not counted, appends the closers, and returns the result
//! only if it parses. Anything else is reported with a reason, for the caller
//! to refuse or store as typed.

use crate::parser::{Parser, ParserDiagnostic};
use crate::tokenizer::{RecoveryAction, TokenSpan, TokenStream, TokenType};
use crate::types::{FormulaDialect, ParserErrorKind};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// The outcome of [`repair_formula`]. Offsets are UTF-8 byte offsets into
/// the input, like [`TokenSpan`].
#[non_exhaustive]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(tag = "kind", rename_all = "snake_case"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FormulaRepair {
    /// The text does not start with `=`, so it is a literal, not a formula.
    NotFormula,
    /// The formula parses as is. A formula that parses but evaluates to an
    /// error (`=SUM(AVERAGE)`, `=1/0`) is valid.
    Valid,
    /// The formula does not parse; `formula` does, and is the input with
    /// `appended` added at the end.
    #[non_exhaustive]
    Repaired { formula: String, appended: String },
    /// The formula does not parse and appending closers does not fix it.
    #[non_exhaustive]
    Unrepairable {
        reason: UnrepairableReason,
        /// The offending part of the input, when it is known.
        span: Option<(usize, usize)>,
        /// The tokenizer's or parser's message, for people.
        message: String,
    },
}

/// Why [`repair_formula`] could not repair a formula.
#[non_exhaustive]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnrepairableReason {
    /// Nothing after the `=`.
    Empty,
    /// A closer with no opener: `=SUM(1))`, `=1)`, `=A1]`.
    UnmatchedCloser,
    /// The formula ends with an operator, possibly inside unclosed parens:
    /// `=1+`, `="a"&`, `=-`, `=SUM(1+`.
    TrailingOperator,
    /// A `[` that is never closed: `=[`, `=Table1[Col`.
    UnmatchedBracket,
    /// A quoted sheet name that is never closed: `='My Sheet`. Closing it
    /// would not help: a quoted name needs a `!` and a reference after it.
    UnterminatedQuotedName,
    /// A `#` literal that is not an error code: `=#BAD`.
    InvalidErrorLiteral,
    /// An operand that is not a reference: `=A1:`, `=SUM(A1:`, `=Sheet1!`.
    InvalidReference,
    /// The formula exceeds a `ParserLimits` budget.
    LimitExceeded,
    /// Any other syntax error: `=1+*2`, `=1 2`, `=%`, `=SUM(1;2`.
    Syntax,
}

impl UnrepairableReason {
    /// The snake_case name, as serialized and as the bindings report it.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Empty => "empty",
            Self::UnmatchedCloser => "unmatched_closer",
            Self::TrailingOperator => "trailing_operator",
            Self::UnmatchedBracket => "unmatched_bracket",
            Self::UnterminatedQuotedName => "unterminated_quoted_name",
            Self::InvalidErrorLiteral => "invalid_error_literal",
            Self::InvalidReference => "invalid_reference",
            Self::LimitExceeded => "limit_exceeded",
            Self::Syntax => "syntax",
        }
    }
}

/// Check a typed formula and repair it if only closers are missing, in the
/// Excel dialect. See [`repair_formula_with_dialect`].
pub fn repair_formula(formula: &str) -> FormulaRepair {
    repair_formula_with_dialect(formula, FormulaDialect::Excel)
}

/// Check a typed formula and repair it if only closers are missing.
///
/// - A formula that parses is [`FormulaRepair::Valid`]; this costs one parse.
/// - An unclosed `(`, `{` or `"` is closed, innermost first, and the result
///   is [`FormulaRepair::Repaired`] if it parses. Nothing is inserted,
///   removed or rewritten inside the text.
/// - Everything else is [`FormulaRepair::Unrepairable`] with a reason.
///
/// Whether to apply a repair silently, offer it, or refuse the formula is
/// left to the caller.
pub fn repair_formula_with_dialect(formula: &str, dialect: FormulaDialect) -> FormulaRepair {
    if !formula.starts_with('=') {
        return FormulaRepair::NotFormula;
    }
    if let Err(error) = crate::ParserLimits::default().check_source(formula) {
        return unrepairable(UnrepairableReason::LimitExceeded, None, error.message);
    }
    // Only the parser can decide emptiness. Unicode spaces can be operands.
    let error = match Parser::builder().dialect(dialect).parse_diagnostic(formula) {
        Ok(_) => return FormulaRepair::Valid,
        Err(error) if error.kind == ParserErrorKind::Empty => {
            return unrepairable(UnrepairableReason::Empty, None, error.message);
        }
        Err(error) => error,
    };
    if error.kind == ParserErrorKind::LimitExceeded {
        return unrepairable(UnrepairableReason::LimitExceeded, None, error.message);
    }

    let stream = TokenStream::new_best_effort_with_dialect(formula, dialect);
    let mut closers: Vec<(usize, char)> = Vec::new();
    for diagnostic in stream.diagnostics_ref() {
        let span = diagnostic.span;
        let first = formula
            .get(span.start..)
            .and_then(|rest| rest.chars().next());
        let last = formula
            .get(..span.end)
            .and_then(|head| head.chars().next_back());
        let closer = match diagnostic.recovery {
            RecoveryAction::UnmatchedOpener => match last {
                Some('(') => ')',
                Some('{') => '}',
                _ => return from_diagnostic(UnrepairableReason::Syntax, span, &diagnostic.message),
            },
            RecoveryAction::UnterminatedString => match first {
                Some('"') => '"',
                _ => {
                    return from_diagnostic(
                        UnrepairableReason::UnterminatedQuotedName,
                        span,
                        &diagnostic.message,
                    );
                }
            },
            RecoveryAction::SkippedUnmatchedCloser => {
                return from_diagnostic(
                    UnrepairableReason::UnmatchedCloser,
                    span,
                    &diagnostic.message,
                );
            }
            RecoveryAction::UnmatchedBracket => {
                return from_diagnostic(
                    UnrepairableReason::UnmatchedBracket,
                    span,
                    &diagnostic.message,
                );
            }
            RecoveryAction::InvalidErrorLiteral => {
                return from_diagnostic(
                    UnrepairableReason::InvalidErrorLiteral,
                    span,
                    &diagnostic.message,
                );
            }
            RecoveryAction::ResourceLimitExceeded => {
                return unrepairable(
                    UnrepairableReason::LimitExceeded,
                    None,
                    diagnostic.message.clone(),
                );
            }
        };
        closers.push((span.start, closer));
    }

    if closers.is_empty() {
        return classify(formula, &stream, &error);
    }
    // The opener that starts last is the innermost, so it closes first.
    closers.sort_unstable_by_key(|&(start, _)| std::cmp::Reverse(start));
    let appended: String = closers.iter().map(|&(_, closer)| closer).collect();
    let repaired = format!("{formula}{appended}");
    match Parser::builder()
        .dialect(dialect)
        .parse_diagnostic(&repaired)
    {
        Ok(_) => FormulaRepair::Repaired {
            formula: repaired,
            appended,
        },
        Err(error) => classify(formula, &stream, &error),
    }
}

fn unrepairable(
    reason: UnrepairableReason,
    span: Option<(usize, usize)>,
    message: String,
) -> FormulaRepair {
    FormulaRepair::Unrepairable {
        reason,
        span,
        message,
    }
}

fn from_diagnostic(reason: UnrepairableReason, span: TokenSpan, message: &str) -> FormulaRepair {
    unrepairable(reason, Some((span.start, span.end)), message.to_string())
}

/// Classify a parse failure of `formula`, or of `formula` with closers
/// appended. `stream` is the best-effort token stream of `formula`.
fn classify(formula: &str, stream: &TokenStream, error: &ParserDiagnostic) -> FormulaRepair {
    let last = stream
        .spans
        .iter()
        .rev()
        .find(|span| span.token_type != TokenType::Whitespace);
    // The parser stopped at or after the last token, and that token is an
    // operator: the formula ends with an operator. `=,` stops on the
    // operator itself, so it is a syntax error, not a trailing operator.
    if let (Some(last), Some(position)) = (last, error.position)
        && matches!(last.token_type, TokenType::OpInfix | TokenType::OpPrefix)
        && position >= last.end
        && matches!(
            error.kind,
            ParserErrorKind::UnexpectedEnd | ParserErrorKind::UnexpectedToken
        )
    {
        // OpenFormula tokenizes a stray semicolon as infix, but it is
        // only a separator. Keep the offending span and parser message.
        let reason = if formula.get(last.start..last.end) == Some(";") {
            UnrepairableReason::Syntax
        } else {
            UnrepairableReason::TrailingOperator
        };
        return from_diagnostic(reason, *last, &error.message);
    }
    let reason = match error.kind {
        ParserErrorKind::Empty => UnrepairableReason::Empty,
        ParserErrorKind::InvalidReference => UnrepairableReason::InvalidReference,
        ParserErrorKind::UnmatchedCloser | ParserErrorKind::MismatchedPair => {
            UnrepairableReason::UnmatchedCloser
        }
        ParserErrorKind::UnmatchedBracket => UnrepairableReason::UnmatchedBracket,
        ParserErrorKind::InvalidErrorLiteral => UnrepairableReason::InvalidErrorLiteral,
        ParserErrorKind::LimitExceeded => {
            // The parser's cursor at exhaustion need not identify a bad token.
            return unrepairable(
                UnrepairableReason::LimitExceeded,
                None,
                error.message.clone(),
            );
        }
        _ => UnrepairableReason::Syntax,
    };
    // The error position is in `formula` or in the closers appended to it;
    // name the token of `formula` that holds it. An invalid reference is
    // reported just past its operand (`=Sheet1!` at 8), so name the operand
    // that ends there.
    let span = error.position.and_then(|position| {
        let operand_ending_here = || {
            stream
                .spans
                .iter()
                .find(|span| span.end == position && span.token_type == TokenType::Operand)
        };
        let token_holding = || {
            stream
                .spans
                .iter()
                .find(|span| span.start <= position && position < span.end)
        };
        if error.kind == ParserErrorKind::InvalidReference {
            operand_ending_here().or_else(token_holding)
        } else {
            token_holding()
        }
        .map(|span| (span.start, span.end))
    });
    debug_assert!(span.is_none_or(|(_, end)| end <= formula.len()));
    unrepairable(reason, span, error.message.clone())
}
