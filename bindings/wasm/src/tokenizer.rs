use crate::{FormulaDialect, token::Token};
use formualizer::parse::{RecoveryAction, TokenDiagnostic, TokenStream};
use formualizer::{FormulaDialect as CoreFormulaDialect, Tokenizer as CoreTokenizer};
use serde::Serialize;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub struct Tokenizer {
    inner: CoreTokenizer,
    /// Recovery diagnostics; always empty for the strict constructor.
    diagnostics: Vec<TokenDiagnostic>,
}

#[wasm_bindgen(typescript_custom_section)]
const TOKEN_DIAGNOSTIC_TYPES: &str = r#"
/** How the best-effort tokenizer recovered from a malformed span. */
export type TokenRecovery =
  | "unmatched_opener"
  | "skipped_unmatched_closer"
  | "unterminated_string"
  | "unmatched_bracket"
  | "invalid_error_literal"
  | "resource_limit_exceeded"
  | "other";

/** A malformed span found by `Tokenizer.bestEffort`. Offsets are UTF-8 bytes. */
export interface TokenDiagnostic {
  start: number;
  end: number;
  message: string;
  recovery: TokenRecovery;
}
"#;

/// The JS shape of a best-effort diagnostic. Offsets are UTF-8 bytes.
#[derive(Serialize)]
struct Diagnostic<'a> {
    start: usize,
    end: usize,
    message: &'a str,
    recovery: &'static str,
}

fn recovery_name(recovery: RecoveryAction) -> &'static str {
    match recovery {
        RecoveryAction::UnmatchedOpener => "unmatched_opener",
        RecoveryAction::SkippedUnmatchedCloser => "skipped_unmatched_closer",
        RecoveryAction::UnterminatedString => "unterminated_string",
        RecoveryAction::UnmatchedBracket => "unmatched_bracket",
        RecoveryAction::InvalidErrorLiteral => "invalid_error_literal",
        RecoveryAction::ResourceLimitExceeded => "resource_limit_exceeded",
        _ => "other",
    }
}

#[wasm_bindgen]
impl Tokenizer {
    #[wasm_bindgen(constructor)]
    pub fn new(formula: &str, dialect: Option<FormulaDialect>) -> Result<Tokenizer, JsValue> {
        let dialect: CoreFormulaDialect = dialect.map(Into::into).unwrap_or_default();
        CoreTokenizer::new_with_dialect(formula, dialect)
            .map(|inner| Tokenizer {
                inner,
                diagnostics: Vec::new(),
            })
            .map_err(|e| {
                JsValue::from_str(&format!(
                    "Tokenizer error: {message} at position {pos}",
                    message = e.message,
                    pos = e.pos
                ))
            })
    }

    /// Tokenize text that may not parse. Never throws: malformed spans
    /// become tokens and are reported by `diagnostics()`. For a formula the
    /// constructor accepts, the tokens are the same as the constructor's and
    /// `diagnostics()` is empty, so it can replace the constructor.
    #[wasm_bindgen(js_name = "bestEffort")]
    pub fn best_effort(formula: &str, dialect: Option<FormulaDialect>) -> Tokenizer {
        let dialect: CoreFormulaDialect = dialect.map(Into::into).unwrap_or_default();
        let stream = TokenStream::new_best_effort_with_dialect(formula, dialect);
        Tokenizer {
            inner: CoreTokenizer::from_token_stream(&stream),
            diagnostics: stream.diagnostics(),
        }
    }

    /// `[{ start, end, message, recovery }]`, in UTF-8 byte offsets.
    #[wasm_bindgen(js_name = "diagnostics", unchecked_return_type = "TokenDiagnostic[]")]
    pub fn diagnostics(&self) -> Result<JsValue, JsValue> {
        let diagnostics: Vec<Diagnostic<'_>> = self
            .diagnostics
            .iter()
            .map(|diagnostic| Diagnostic {
                start: diagnostic.span.start,
                end: diagnostic.span.end,
                message: &diagnostic.message,
                recovery: recovery_name(diagnostic.recovery),
            })
            .collect();
        crate::utils::to_js_value(&diagnostics)
    }

    #[wasm_bindgen(js_name = "tokens")]
    pub fn tokens(&self) -> Result<JsValue, JsValue> {
        let tokens: Vec<Token> = self
            .inner
            .items
            .iter()
            .map(|token| Token::from_core(token.clone()))
            .collect();

        crate::utils::to_js_value(&tokens)
    }

    #[wasm_bindgen(js_name = "render")]
    pub fn render(&self) -> String {
        self.inner.render()
    }

    #[wasm_bindgen(js_name = "length")]
    pub fn length(&self) -> usize {
        self.inner.items.len()
    }

    #[wasm_bindgen(js_name = "getToken")]
    pub fn get_token(&self, index: usize) -> Result<JsValue, JsValue> {
        if index >= self.inner.items.len() {
            return Err(JsValue::from_str("Index out of range"));
        }

        let token = Token::from_core(self.inner.items[index].clone());
        crate::utils::to_js_value(&token)
    }

    #[wasm_bindgen(js_name = "toString")]
    #[allow(clippy::inherent_to_string)]
    pub fn to_string(&self) -> String {
        format!("Tokenizer({} tokens)", self.inner.items.len())
    }
}
