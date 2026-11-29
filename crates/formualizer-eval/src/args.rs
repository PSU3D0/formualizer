use crate::traits::ArgumentHandle;
// Note: Validator no longer depends on EvaluationContext; keep it engine-agnostic.
use formualizer_common::{ArgKind, DateSystem, ExcelError, ExcelErrorKind, LiteralValue};
use smallvec::{SmallVec, smallvec};
use std::borrow::Cow;

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ShapeKind {
    Scalar,
    Range,
    Array,
}

pub use formualizer_common::CoercionPolicy;

#[derive(Clone, Debug)]
pub struct ArgSchema {
    pub kinds: SmallVec<[ArgKind; 2]>,
    pub required: bool,
    pub by_ref: bool,
    pub shape: ShapeKind,
    pub coercion: CoercionPolicy,
    pub max: Option<usize>,
    pub repeating: Option<usize>,
    pub default: Option<LiteralValue>,
}

impl ArgSchema {
    pub fn any() -> Self {
        Self {
            kinds: smallvec![ArgKind::Any],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::None,
            max: None,
            repeating: None,
            default: None,
        }
    }

    pub fn number_lenient_scalar() -> Self {
        Self {
            kinds: smallvec![ArgKind::Number],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::NumberLenientText,
            max: None,
            repeating: None,
            default: None,
        }
    }

    /// A scalar date argument: a serial, a date value, numeric text or
    /// date/time text (`"10/26/1999"`), as Excel's date functions accept.
    pub fn date_serial_scalar() -> Self {
        Self {
            kinds: smallvec![ArgKind::Number],
            required: true,
            by_ref: false,
            shape: ShapeKind::Scalar,
            coercion: CoercionPolicy::DateTimeSerial,
            max: None,
            repeating: None,
            default: None,
        }
    }
}

#[derive(Clone, Debug)]
pub enum CriteriaPredicate {
    Eq(LiteralValue),
    Ne(LiteralValue),
    Gt(f64),
    Ge(f64),
    Lt(f64),
    Le(f64),
    TextLike {
        pattern: String,
        case_insensitive: bool,
    },
    /// `"<>a*"`: the complement of [`CriteriaPredicate::TextLike`]; numbers,
    /// booleans, errors and blank cells match.
    NotTextLike {
        pattern: String,
        case_insensitive: bool,
    },
    /// `">b"` and friends with a non-numeric operand: compares text cells
    /// only (case-insensitive); other cells never match.
    TextGt(String),
    TextGe(String),
    TextLt(String),
    TextLe(String),
    /// `"="`: a truly blank cell (not empty text).
    IsBlank,
    /// `"<>"`: any cell that is not truly blank (empty text matches).
    NotBlank,
    IsNumber,
    IsText,
    IsLogical,
}

#[derive(Debug)]
pub enum PreparedArg<'a> {
    Value(Cow<'a, LiteralValue>),
    Range(crate::engine::range_view::RangeView<'a>),
    Reference(formualizer_parse::parser::ReferenceType),
    Predicate(CriteriaPredicate),
}

pub struct PreparedArgs<'a> {
    pub items: Vec<PreparedArg<'a>>,
}

pub(crate) struct InlinePreparedArgs<'a> {
    pub items: SmallVec<[PreparedArg<'a>; 4]>,
}

#[derive(Default)]
pub struct ValidationOptions {
    pub warn_only: bool,
    /// Minimum number of arguments the function requires.  When non-zero,
    /// `validate_and_prepare` rejects calls with fewer arguments before any
    /// per-argument validation runs, preventing out-of-bounds panics in
    /// `eval` implementations.
    pub min_args: usize,
}

// Legacy adapter removed in clean break.

/// Parse a criteria argument (COUNTIF/SUMIF/...IFS, MAXIFS/MINIFS and the
/// database functions) into a predicate, following Excel's rules:
/// - a number, boolean or error criterion matches that value;
/// - a reference to an empty cell is the number 0 (blank cells do not match);
/// - `""` matches blank cells and empty text, `"="` only blank cells, and
///   `"<>"` every cell that is not blank;
/// - `?`, `*` and `~` are wildcards, matched against text cells only, with or
///   without a leading `=` (`"<>a*"` is the complement);
/// - `>`, `>=`, `<`, `<=` compare numbers with a numeric operand and text
///   with a text operand;
/// - an error value, or the text of one (`"#N/A"`, `"=#DIV/0!"`), matches
///   cells holding that error (`"<>#N/A"` every other cell).
///
/// Date operands (`"10/26/1999"`, `">=10/26/1999"`) and date values
/// (`LiteralValue::Date`) become serials in the Excel 1900 system
/// (`Eq(Number)`, or the operator's predicate). The engine parses with the
/// workbook's own system, so a predicate from this function matches dates
/// correctly only in a 1900 workbook.
pub fn parse_criteria(v: &LiteralValue) -> Result<CriteriaPredicate, ExcelError> {
    parse_criteria_for(v, DateSystem::Excel1900)
}

/// [`parse_criteria`] in a workbook's date system: a date operand
/// (`"10/26/1999"`, `">=2/1/02"`) and a date value (`LiteralValue::Date`) are
/// serials in `system`, as the cells they are compared with are.
pub(crate) fn parse_criteria_for(
    v: &LiteralValue,
    system: DateSystem,
) -> Result<CriteriaPredicate, ExcelError> {
    parse_criteria_with_wildcards(v, system, false)
}

pub(crate) fn parse_database_criteria(
    v: &LiteralValue,
    system: DateSystem,
) -> Result<CriteriaPredicate, ExcelError> {
    parse_criteria_with_wildcards(v, system, true)
}

fn parse_criteria_with_wildcards(
    v: &LiteralValue,
    system: DateSystem,
    implicit_tilde_pattern: bool,
) -> Result<CriteriaPredicate, ExcelError> {
    match v {
        LiteralValue::Text(s) => {
            // Leading spaces before an operator are tolerated; the text operand
            // itself is matched exactly, so trailing spaces are significant
            // (`"Ltd "` does not match `"Ltd"`).
            let s_trim = s.trim_start();

            let unquote = |t: &str| -> String {
                let q = t.trim();
                if let Some(inner) = q.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
                    inner.replace("\"\"", "\"")
                } else {
                    t.to_string()
                }
            };
            // Conditional aggregators enter wildcard mode only when a
            // wildcard character appears. Database criteria also use ~~
            // to escape a tilde in an otherwise literal pattern.
            let is_pattern =
                |t: &str| t.contains(['*', '?']) || (implicit_tilde_pattern && t.contains("~~"));

            // Operators: >=, <=, <>, >, <, =
            let ops = [">=", "<=", "<>", ">", "<", "="];
            for op in ops.iter() {
                if let Some(rhs) = s_trim.strip_prefix(op) {
                    // Numbers, then date/time text (`">=2/1/02"`), as Excel
                    // reads the operand the way it reads typed input.
                    if let Some(n) = parse_criteria_number(rhs.trim())
                        .or_else(|| parse_criteria_datetime(rhs.trim(), system))
                    {
                        return Ok(match *op {
                            ">=" => CriteriaPredicate::Ge(n),
                            "<=" => CriteriaPredicate::Le(n),
                            ">" => CriteriaPredicate::Gt(n),
                            "<" => CriteriaPredicate::Lt(n),
                            "=" => CriteriaPredicate::Eq(LiteralValue::Number(n)),
                            "<>" => CriteriaPredicate::Ne(LiteralValue::Number(n)),
                            _ => unreachable!(),
                        });
                    }
                    // Fallback: non-numeric operand (support Excel-style quoted strings: ="aa")
                    let text = unquote(rhs);
                    if let Some(error) = error_operand(&text) {
                        match *op {
                            "=" => return Ok(CriteriaPredicate::Eq(error)),
                            "<>" => return Ok(CriteriaPredicate::Ne(error)),
                            _ => {}
                        }
                    }
                    let boolean = match text.to_ascii_lowercase().as_str() {
                        "true" => Some(true),
                        "false" => Some(false),
                        _ => None,
                    };
                    return Ok(match *op {
                        "=" if text.is_empty() => CriteriaPredicate::IsBlank,
                        "<>" if text.is_empty() => CriteriaPredicate::NotBlank,
                        "=" if is_pattern(&text) => CriteriaPredicate::TextLike {
                            pattern: text,
                            case_insensitive: true,
                        },
                        "<>" if is_pattern(&text) => CriteriaPredicate::NotTextLike {
                            pattern: text,
                            case_insensitive: true,
                        },
                        "=" => match boolean {
                            Some(b) => CriteriaPredicate::Eq(LiteralValue::Boolean(b)),
                            None => CriteriaPredicate::Eq(LiteralValue::Text(text)),
                        },
                        "<>" => match boolean {
                            Some(b) => CriteriaPredicate::Ne(LiteralValue::Boolean(b)),
                            None => CriteriaPredicate::Ne(LiteralValue::Text(text)),
                        },
                        ">=" => CriteriaPredicate::TextGe(text),
                        "<=" => CriteriaPredicate::TextLe(text),
                        ">" => CriteriaPredicate::TextGt(text),
                        "<" => CriteriaPredicate::TextLt(text),
                        _ => unreachable!(),
                    });
                }
            }

            let plain = unquote(s);
            if let Some(error) = error_operand(&plain) {
                return Ok(CriteriaPredicate::Eq(error));
            }

            // Wildcard patterns include escapes such as ~* and ~?.
            if is_pattern(&plain) {
                return Ok(CriteriaPredicate::TextLike {
                    pattern: plain,
                    case_insensitive: true,
                });
            }
            // Booleans TRUE/FALSE
            let lower = plain.to_ascii_lowercase();
            if lower == "true" {
                return Ok(CriteriaPredicate::Eq(LiteralValue::Boolean(true)));
            } else if lower == "false" {
                return Ok(CriteriaPredicate::Eq(LiteralValue::Boolean(false)));
            }
            // A bare numeric criterion compares by value, including against
            // text cells with alternate spellings such as "005".
            if let Some(number) = parse_criteria_number(plain.trim())
                .or_else(|| parse_criteria_datetime(plain.trim(), system))
            {
                return Ok(CriteriaPredicate::Eq(LiteralValue::Number(number)));
            }
            // Plain text equality
            Ok(CriteriaPredicate::Eq(LiteralValue::Text(plain)))
        }
        // Excel: a criteria argument that references an empty cell is 0.
        LiteralValue::Empty => Ok(CriteriaPredicate::Eq(LiteralValue::Number(0.0))),
        LiteralValue::Number(n) => Ok(CriteriaPredicate::Eq(LiteralValue::Number(*n))),
        // Normalize integer criteria to Number for Excel-style numeric coercions
        // (numeric text == number, etc.)
        LiteralValue::Int(i) => Ok(CriteriaPredicate::Eq(LiteralValue::Number(*i as f64))),
        LiteralValue::Boolean(b) => Ok(CriteriaPredicate::Eq(LiteralValue::Boolean(*b))),
        // An error criterion matches cells holding the same error.
        LiteralValue::Error(e) => Ok(CriteriaPredicate::Eq(LiteralValue::Error(e.clone()))),
        LiteralValue::Array(arr) => {
            // Treat 1x1 array literals as scalars for criteria parsing
            if arr.len() == 1 && arr.first().map(|r| r.len()).unwrap_or(0) == 1 {
                parse_criteria_for(&arr[0][0], system)
            } else {
                Ok(CriteriaPredicate::Eq(LiteralValue::Array(arr.clone())))
            }
        }
        // A date value (`LiteralValue::Date`, from a host or custom function;
        // `DATE()` returns a number) is its serial in the workbook's
        // system, as the cells it is compared with are stored.
        LiteralValue::Date(_) | LiteralValue::DateTime(_) => Ok(CriteriaPredicate::Eq(
            LiteralValue::Number(v.as_serial_number_for(system).unwrap_or(f64::NAN)),
        )),
        other => Ok(CriteriaPredicate::Eq(other.clone())),
    }
}

/// The error a criteria operand spells exactly (`"#N/A"`, `"#div/0!"`).
fn error_operand(text: &str) -> Option<LiteralValue> {
    if text.trim() != text {
        return None;
    }
    formualizer_common::ExcelErrorKind::try_parse(text)
        .map(|kind| LiteralValue::Error(ExcelError::new(kind)))
}

/// A date or time operand (`"2/1/02"`, `"1-Feb-2002"`, `"13:30"`) as a serial
/// in `system`, read as a date text cell is (`coercion::date_text_serial`), so
/// `"1999-10-26t00:00"` is a date in either case.
fn parse_criteria_datetime(text: &str, system: DateSystem) -> Option<f64> {
    crate::coercion::date_text_serial(system, text)
}

/// A finite number operand of a criteria operator (`">=1e3"`, `"<>-2"`).
fn parse_criteria_number(text: &str) -> Option<f64> {
    text.parse::<f64>().ok().filter(|n| n.is_finite())
}

pub fn validate_and_prepare<'a, 'b>(
    args: &'a [ArgumentHandle<'a, 'b>],
    schema: &[ArgSchema],
    options: ValidationOptions,
) -> Result<PreparedArgs<'a>, ExcelError> {
    validate_and_prepare_inline(args, schema, options).map(|prepared| PreparedArgs {
        items: prepared.items.into_vec(),
    })
}

/// Dispatch keeps up to four prepared arguments on the stack. The public
/// adapter retains its Vec-based API for consumers that need the prepared data.
pub(crate) fn validate_and_prepare_inline<'a, 'b>(
    args: &'a [ArgumentHandle<'a, 'b>],
    schema: &[ArgSchema],
    options: ValidationOptions,
) -> Result<InlinePreparedArgs<'a>, ExcelError> {
    // Minimum arity — reject too-few arguments before per-arg validation so
    // that individual `eval` implementations cannot panic on indexing.
    if options.min_args > 0 && args.len() < options.min_args {
        if options.warn_only {
            return Ok(InlinePreparedArgs {
                items: SmallVec::new(),
            });
        }
        return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
            "Too few arguments: expected at least {}, got {}",
            options.min_args,
            args.len()
        )));
    }

    // Arity: simple rule – if schema.len() == 1, allow variadic repetition; else match up to schema.len()
    if schema.is_empty() {
        return Ok(InlinePreparedArgs {
            items: SmallVec::new(),
        });
    }

    let mut items: SmallVec<[PreparedArg<'a>; 4]> = SmallVec::with_capacity(args.len());
    for (idx, arg) in args.iter().enumerate() {
        let spec = if schema.len() == 1 {
            &schema[0]
        } else if idx < schema.len() {
            &schema[idx]
        } else {
            // Attempt to find a repeating spec (e.g., variadic tail like CHOOSE, SUM, etc.)
            if let Some(rep_spec) = schema.iter().find(|s| s.repeating.is_some()) {
                rep_spec
            } else if options.warn_only {
                continue;
            } else {
                return Err(
                    ExcelError::new(ExcelErrorKind::Value).with_message("Too many arguments")
                );
            }
        };

        // By-ref argument: require a reference (AST literal or function-returned)
        if spec.by_ref {
            match arg.as_reference_or_eval() {
                Ok(r) => {
                    items.push(PreparedArg::Reference(r));
                    continue;
                }
                Err(e) => {
                    if options.warn_only {
                        continue;
                    } else {
                        return Err(e);
                    }
                }
            }
        }

        // Criteria policy: parse into predicate
        if matches!(spec.coercion, CoercionPolicy::Criteria) {
            let v = arg.value()?.into_literal();
            match parse_criteria_for(&v, arg.date_system()) {
                Ok(pred) => {
                    items.push(PreparedArg::Predicate(pred));
                    continue;
                }
                Err(e) => {
                    if options.warn_only {
                        continue;
                    } else {
                        return Err(e);
                    }
                }
            }
        }

        // Shape handling
        match spec.shape {
            ShapeKind::Scalar => {
                // Collapse to scalar if needed (top-left for arrays)
                match arg.value() {
                    Ok(cv) => {
                        let v: Cow<'_, LiteralValue> = match cv {
                            crate::traits::CalcValue::Scalar(LiteralValue::Array(arr)) => {
                                let tl = arr
                                    .first()
                                    .and_then(|row| row.first())
                                    .cloned()
                                    .unwrap_or(LiteralValue::Empty);
                                Cow::Owned(tl)
                            }
                            crate::traits::CalcValue::Range(rv) => Cow::Owned(rv.get_cell(0, 0)),
                            crate::traits::CalcValue::Scalar(s)
                            | crate::traits::CalcValue::AnnotatedScalar(s, _) => Cow::Owned(s),
                            crate::traits::CalcValue::Callable(_) => {
                                Cow::Owned(LiteralValue::Error(
                                    ExcelError::new(ExcelErrorKind::Calc)
                                        .with_message("LAMBDA value must be invoked"),
                                ))
                            }
                        };
                        // Apply coercion policy to Value shapes when applicable
                        let coerced = match spec.coercion {
                            CoercionPolicy::None => v,
                            CoercionPolicy::NumberStrict => {
                                match crate::coercion::to_number_strict(v.as_ref()) {
                                    Ok(n) => Cow::Owned(LiteralValue::Number(n)),
                                    Err(e) => {
                                        if options.warn_only {
                                            v
                                        } else {
                                            return Err(e);
                                        }
                                    }
                                }
                            }
                            CoercionPolicy::NumberLenientText => {
                                match crate::coercion::to_number_lenient(v.as_ref()) {
                                    Ok(n) => Cow::Owned(LiteralValue::Number(n)),
                                    Err(e) => {
                                        if options.warn_only {
                                            v
                                        } else {
                                            return Err(e);
                                        }
                                    }
                                }
                            }
                            CoercionPolicy::Logical => {
                                match crate::coercion::to_logical(v.as_ref()) {
                                    Ok(b) => Cow::Owned(LiteralValue::Boolean(b)),
                                    Err(e) => {
                                        if options.warn_only {
                                            v
                                        } else {
                                            return Err(e);
                                        }
                                    }
                                }
                            }
                            CoercionPolicy::Criteria => v, // handled per-function currently
                            CoercionPolicy::DateTimeSerial => {
                                // Validation has no workbook context, so the
                                // prepared serial is in the 1900 system; date
                                // builtins re-read the argument with the
                                // workbook's system.
                                match crate::coercion::to_serial_lenient(
                                    v.as_ref(),
                                    formualizer_common::DateSystem::Excel1900,
                                ) {
                                    Ok(n) => Cow::Owned(LiteralValue::Number(n)),
                                    Err(e) => {
                                        if options.warn_only {
                                            v
                                        } else {
                                            return Err(e);
                                        }
                                    }
                                }
                            }
                        };
                        items.push(PreparedArg::Value(coerced))
                    }
                    Err(e) => items.push(PreparedArg::Value(Cow::Owned(LiteralValue::Error(e)))),
                }
            }
            ShapeKind::Range | ShapeKind::Array => match arg.resolve_once() {
                Ok(crate::traits::ResolvedArgument::Range(range))
                | Ok(crate::traits::ResolvedArgument::Value(crate::traits::CalcValue::Range(
                    range,
                ))) => items.push(PreparedArg::Range(range)),
                Ok(crate::traits::ResolvedArgument::Value(value)) => {
                    // Excel-compatible: range-accepting functions also accept scalars.
                    items.push(PreparedArg::Value(Cow::Owned(value.into_literal())))
                }
                Ok(crate::traits::ResolvedArgument::ReferenceError(error)) => {
                    items.push(PreparedArg::Value(Cow::Owned(LiteralValue::Error(error))))
                }
                Err(error) => {
                    items.push(PreparedArg::Value(Cow::Owned(LiteralValue::Error(error))))
                }
            },
        }
    }

    Ok(InlinePreparedArgs { items })
}
