use formualizer_parse::{TokenStream, Tokenizer};

#[test]
fn unmatched_openers_keep_stack_order_at_the_token_limit() {
    use formualizer_parse::{FormulaDialect, ParserLimits, RecoveryAction};

    let cap = ParserLimits::default().tokens();
    for dialect in [FormulaDialect::Excel, FormulaDialect::OpenFormula] {
        for prefix in ["=", "=)"] {
            let skipped = prefix.len() - 1;
            let input = format!("{prefix}{}", "(".repeat(cap - skipped));
            let stream = TokenStream::new_best_effort_with_dialect(&input, dialect);
            let diagnostics = stream.diagnostics_ref();
            assert_eq!(stream.spans.len(), cap);
            assert_eq!(diagnostics.len(), cap);
            if skipped != 0 {
                assert_eq!(
                    diagnostics[0].recovery,
                    RecoveryAction::SkippedUnmatchedCloser
                );
            }
            for (diagnostic, span) in diagnostics[skipped..]
                .iter()
                .zip(stream.spans[skipped..].iter().rev())
            {
                assert_eq!(diagnostic.span, *span);
                assert_eq!(diagnostic.recovery, RecoveryAction::UnmatchedOpener);
                assert_eq!(
                    diagnostic.message,
                    "Unmatched opening parenthesis or bracket"
                );
            }
        }
    }
}

#[test]
fn integration_best_effort_render_roundtrip_and_coverage() {
    let formulas = [
        "=A1+",
        "=A1+)",
        "=SUM(A1",
        "=\"unterminated",
        "=[A1",
        "=#BAD",
        "=(1}",
        "=A1+{1,2,3}",
    ];

    for formula in formulas {
        let stream = TokenStream::new_best_effort(formula);
        assert_eq!(stream.render_formula(), formula);
        assert_full_span_coverage(formula, &stream.spans);
    }
}

#[test]
fn integration_best_effort_parses_without_strict_tokenizer_regression() {
    assert!(Tokenizer::new("=A1+").is_ok());
    assert!(Tokenizer::new("=A1+)").is_err());

    let stream = TokenStream::new_best_effort("=A1+)");
    assert!(stream.has_errors());
    assert_eq!(stream.invalid_spans().len(), 1);
    assert_eq!(
        (
            stream.invalid_spans()[0].start,
            stream.invalid_spans()[0].end
        ),
        (4, 5)
    );
}

#[test]
fn integration_property_like_best_effort_random_coverage() {
    let alphabet = [
        '=', '(', ')', '{', '}', '[', ']', '!', '#', '+', '-', '*', '/', '^', '&', '<', '>', '=',
        ',', ';', '.', 'A', '1', '2', '3', '4', '5', 'X', 'Y', 'Z', '\'', '"', ' ', '\n',
    ];

    let mut state = 0xDEAD_BEEF_CAFE_u64;
    for _ in 0..128 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;

        let len = ((state % 32) as usize) + 1;
        let mut formula = String::with_capacity(len);
        let mut cursor = state;
        for _ in 0..len {
            cursor ^= cursor << 5;
            cursor ^= cursor >> 3;
            cursor ^= cursor << 7;
            formula.push(alphabet[(cursor as usize) % alphabet.len()]);
        }

        let stream = TokenStream::new_best_effort(&formula);
        assert_eq!(stream.render_formula(), formula);
        assert_full_span_coverage(&formula, &stream.spans);
    }
}

fn assert_full_span_coverage(formula: &str, spans: &[formualizer_parse::TokenSpan]) {
    let mut covered = vec![false; formula.len()];
    let offset = if formula.starts_with('=') { 1 } else { 0 };

    for span in spans {
        assert!(span.start <= span.end, "invalid span order {:?}", span);
        assert!(span.end <= formula.len(), "span out of bounds {:?}", span);
        for (idx, slot) in covered
            .iter_mut()
            .enumerate()
            .take(span.end)
            .skip(span.start)
        {
            assert!(!*slot, "overlap at {idx} for formula {formula:?}");
            *slot = true;
        }
    }

    if formula.len() > offset {
        assert!(
            covered
                .iter()
                .enumerate()
                .skip(offset)
                .all(|(_, covered)| *covered)
        );
    }
}

/// Best effort is a drop-in for the strict tokenizer: on every formula the
/// strict tokenizer accepts, it returns the same tokens and no diagnostics.
/// Over the tokenizer corpus, every prefix of each line, pseudo-random
/// formulas and inputs at the source and token limits, in both dialects.
#[test]
fn best_effort_equals_strict_on_every_accepted_formula() {
    use formualizer_parse::FormulaDialect;

    let corpus = include_str!("data/tokenizer_corpus.txt");
    let mut inputs: Vec<String> = Vec::new();
    for line in corpus.lines() {
        inputs.push(line.to_string());
        for (index, _) in line.char_indices().skip(1) {
            inputs.extend(line.get(..index).map(str::to_string));
        }
    }
    let alphabet: Vec<char> = "=(){}[]!#+-*/^&<>,;:.A1B2$%@ '\"SUM(é\n".chars().collect();
    let mut state = 0xB357_EFF0_u64;
    for _ in 0..4_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let len = (state % 32) as usize + 1;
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
    // At and past the default budgets (65,536 source bytes, 16,384 tokens).
    inputs.push(format!("={}1", "1+".repeat(8_191)));
    inputs.push(format!("={}1", "1+".repeat(8_192)));
    inputs.push(format!("=\"{}\"", "a".repeat(65_533)));
    inputs.push(format!("=\"{}\"", "a".repeat(65_534)));

    let mut accepted = 0;
    for dialect in [FormulaDialect::Excel, FormulaDialect::OpenFormula] {
        for input in &inputs {
            let Ok(strict) = TokenStream::new_with_dialect(input, dialect) else {
                continue;
            };
            accepted += 1;
            let best = TokenStream::new_best_effort_with_dialect(input, dialect);
            assert_eq!(best.spans, strict.spans, "{dialect:?} {input:?}");
            assert!(best.diagnostics().is_empty(), "{dialect:?} {input:?}");
            let strict_items = Tokenizer::new_with_dialect(input, dialect).unwrap().items;
            let best_items = Tokenizer::new_best_effort_with_dialect(input, dialect).items;
            assert_eq!(best_items, strict_items, "{dialect:?} {input:?}");
        }
    }
    eprintln!(
        "{} inputs per dialect, {accepted} accepted by the strict tokenizer",
        inputs.len()
    );
    assert!(accepted > 8_000);
}
