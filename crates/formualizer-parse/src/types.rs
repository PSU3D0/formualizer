use std::fmt::{self, Display};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FormulaDialect {
    #[default]
    Excel,
    OpenFormula,
}

/// Why a formula failed to tokenize or parse. Carried by both
/// `TokenizerDiagnostic::kind` and `ParserDiagnostic::kind`, so a caller can classify
/// a failure without matching message text.
#[non_exhaustive]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ParserErrorKind {
    /// Nothing after the `=`: `=`, `= `.
    Empty,
    /// The formula ends where an operand or a closer is required:
    /// `=1+`, `=-`, `=@`.
    UnexpectedEnd,
    /// A token where it cannot go: `=1+*2`, `=1 2`, `=%`, `=,`.
    UnexpectedToken,
    /// An opening `(` or `{` that is never closed: `=SUM(A1`.
    UnmatchedOpener,
    /// A closer with no opener: `=SUM(1))`, `=1)`, `=A1]`.
    UnmatchedCloser,
    /// A closer of the wrong kind: `=(1}`.
    MismatchedPair,
    /// A string or quoted name that is never closed: `="abc`, `='Sheet`.
    UnterminatedString,
    /// A `[` that is never closed: `=[`, `=Table1[Col`.
    UnmatchedBracket,
    /// A `#` literal that is not an error code: `=#BAD`.
    InvalidErrorLiteral,
    /// An operand that is not a valid reference: `=A1:`, `=Sheet1!`.
    InvalidReference,
    /// A number token that does not convert.
    InvalidNumber,
    /// Array rows of different lengths: `={1,2;3}`.
    RaggedArray,
    /// A source, token, node or nesting budget of `ParserLimits` was exceeded.
    LimitExceeded,
    /// Any other failure, such as an invalid external token stream.
    Other,
}

impl ParserErrorKind {
    /// The snake_case name, as serialized and as the bindings report it.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Empty => "empty",
            Self::UnexpectedEnd => "unexpected_end",
            Self::UnexpectedToken => "unexpected_token",
            Self::UnmatchedOpener => "unmatched_opener",
            Self::UnmatchedCloser => "unmatched_closer",
            Self::MismatchedPair => "mismatched_pair",
            Self::UnterminatedString => "unterminated_string",
            Self::UnmatchedBracket => "unmatched_bracket",
            Self::InvalidErrorLiteral => "invalid_error_literal",
            Self::InvalidReference => "invalid_reference",
            Self::InvalidNumber => "invalid_number",
            Self::RaggedArray => "ragged_array",
            Self::LimitExceeded => "limit_exceeded",
            Self::Other => "other",
        }
    }
}

#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub enum ParsingError {
    InvalidReference(String),
}

impl Display for ParsingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
