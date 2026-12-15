//! The builtin catalog against the registry and the evaluator. This runs in
//! its own process, so the registry holds the builtins and nothing else.

use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_eval::builtins::{BuiltinFunctionInfo, catalog, load_builtins};
use formualizer_eval::engine::{Engine, EvalConfig};
use formualizer_eval::function::FnCaps;
use formualizer_eval::function_registry;
use formualizer_eval::test_workbook::TestWorkbook;
use formualizer_parse::parser::parse;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Builtins whose required slots do not all come first: a last argument
/// follows optional or repeated ones.
const FIXED_LAST_ARGUMENT: &[&str] = &["LAMBDA", "LET", "MAP", "REDUCE", "SCAN"];

fn registered_builtins()
-> BTreeMap<String, std::sync::Arc<dyn formualizer_eval::function::Function>> {
    load_builtins();
    function_registry::snapshot_registered()
        .into_iter()
        .filter(|(namespace, _, _)| namespace.is_empty())
        .map(|(_, name, function)| (name, function))
        .collect()
}

#[test]
fn every_builtin_is_listed_once_in_name_order() {
    let names = catalog().iter().map(|f| f.name).collect::<Vec<_>>();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(names, sorted, "the catalog is sorted and has no duplicate");

    let registered = registered_builtins();
    assert_eq!(
        names.iter().copied().collect::<BTreeSet<_>>(),
        registered
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        "the catalog lists exactly the registered builtins; run cargo run -p xtask -- ref --apply"
    );
    assert_eq!(names.len(), 435);
}

#[test]
fn aliases_and_volatility_match_the_registry() {
    let registered = registered_builtins();
    let canonical = catalog().iter().map(|f| f.name).collect::<BTreeSet<_>>();
    for info in catalog() {
        let function = &registered[info.name];
        let mut expected = function
            .aliases()
            .iter()
            .map(|alias| alias.to_uppercase())
            .collect::<Vec<_>>();
        expected.sort_unstable();
        let mut listed = info.aliases.to_vec();
        listed.sort_unstable();
        assert_eq!(listed, expected, "{} aliases", info.name);
        assert_eq!(
            info.volatile,
            function.caps().contains(FnCaps::VOLATILE),
            "{} volatility",
            info.name
        );
        for alias in info.aliases {
            assert!(
                !canonical.contains(alias),
                "{alias} is both an alias and a name"
            );
            let resolved = function_registry::get("", alias)
                .unwrap_or_else(|| panic!("{alias} does not resolve"));
            assert_eq!(resolved.name(), info.name, "{alias} resolves elsewhere");
        }
    }
    let aliases = catalog().iter().flat_map(|f| f.aliases).count();
    assert_eq!(aliases, 27);
}

#[test]
fn entries_are_well_formed() {
    for info in catalog() {
        let name = info.name;
        assert_eq!(name, name.to_uppercase());
        assert!(!info.description.trim().is_empty(), "{name}: description");
        assert!(
            !info.description.contains('`'),
            "{name}: description is not plain text"
        );
        assert!(
            info.description.ends_with(['.', '!', '?'])
                && !info.description.ends_with("...")
                && !info.description.contains('…'),
            "{name}: description is not one complete sentence: {}",
            info.description
        );
        let page = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs-site/content/docs/reference/functions")
            .join(format!("{}.mdx", info.docs_path));
        assert!(page.is_file(), "{name}: no page at {}", page.display());
        assert!(
            !info.description.starts_with("Reference for the"),
            "{name}: placeholder description"
        );
        for arg in info.args {
            assert!(
                arg.name.starts_with(|c: char| c.is_ascii_lowercase())
                    && arg
                        .name
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
                "{name}: argument name {:?}",
                arg.name
            );
        }
        let required = info.args.iter().filter(|arg| arg.required).count();
        assert_eq!(required, info.min_args, "{name}: required slots");
        if !FIXED_LAST_ARGUMENT.contains(&name) {
            assert!(
                info.args.iter().skip(required).all(|arg| !arg.required),
                "{name}: required slots come first"
            );
        }
        match (info.max_args, info.repeat) {
            (Some(max), None) => assert_eq!(max, info.args.len(), "{name}: maximum"),
            (None, Some(repeat)) => {
                assert!(repeat.len > 0, "{name}: empty repeat");
                let slots = info
                    .args
                    .get(repeat.start..repeat.start + repeat.len)
                    .unwrap_or_else(|| panic!("{name}: repeat out of range"));
                assert!(
                    slots.iter().all(|arg| !arg.required),
                    "{name}: repeated slots are optional"
                );
                for (offset, slot) in slots.iter().enumerate() {
                    let (stem, number) = split_number(slot.name)
                        .unwrap_or_else(|| panic!("{name}: {} has no number", slot.name));
                    if number > 1 {
                        // The slot `len` places earlier has the previous
                        // number, or no number before a 2 (COUNTBLANK's
                        // `range, [range2], ...`).
                        let earlier = repeat.start + offset - repeat.len;
                        let previous = format!("{stem}{}", number - 1);
                        let expected = if number == 2 && BARE_FIRST_REPETITION.contains(&name) {
                            stem
                        } else {
                            previous.as_str()
                        };
                        assert_eq!(
                            info.args.get(earlier).map(|arg| arg.name),
                            Some(expected),
                            "{name}: the slot before {}",
                            slot.name
                        );
                    }
                }
            }
            other => panic!("{name}: maximum and repeat disagree: {other:?}"),
        }
    }
}

/// Builtins whose first slot of the repeated kind has no number, as in
/// Excel's names: `COUNTBLANK(range, [range2], ...)`.
const BARE_FIRST_REPETITION: &[&str] = &["COUNTBLANK"];

/// `criteria_range2` -> (`criteria_range`, 2).
fn split_number(name: &str) -> Option<(&str, usize)> {
    let stem = name.trim_end_matches(|c: char| c.is_ascii_digit());
    let number = name.get(stem.len()..)?.parse().ok()?;
    Some((stem, number))
}

fn evaluate(formulas: &[&str]) -> Vec<Option<LiteralValue>> {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    for (row, formula) in (1..).zip(formulas) {
        engine
            .set_cell_formula("S", row, 1, parse(formula).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    (1..=formulas.len() as u32)
        .map(|row| engine.get_cell_value("S", row, 1))
        .collect()
}

#[test]
fn slots_after_the_repeat_come_after_every_repetition() {
    let trailing = catalog()
        .iter()
        .filter_map(|info| {
            let repeat = info.repeat?;
            let after = info.args.get(repeat.start + repeat.len..)?;
            (!after.is_empty()).then(|| {
                let slots = after
                    .iter()
                    .map(|arg| (arg.name, arg.required))
                    .collect::<Vec<_>>();
                (info.name, slots)
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        trailing,
        [
            ("LAMBDA", vec![("calculation", true)]),
            ("LET", vec![("calculation", true)]),
            ("MAP", vec![("lambda", true)]),
            ("SWITCH", vec![("default", false)]),
        ]
    );

    // Each call has two repetitions, then the trailing slot.
    let values = evaluate(&[
        "=LET(a,1,b,2,a+b)",
        "=LAMBDA(x,y,x+y)(1,2)",
        "=SUM(MAP({1,2},{3,4},LAMBDA(x,y,x*y)))",
        "=SWITCH(2,1,\"a\",2,\"b\",\"z\")",
        "=SWITCH(9,1,\"a\",2,\"b\",\"z\")",
        "=SWITCH(9,1,\"a\",2,\"b\")",
    ]);
    assert_eq!(values[0], Some(LiteralValue::Number(3.0)));
    assert_eq!(values[1], Some(LiteralValue::Number(3.0)));
    assert_eq!(values[2], Some(LiteralValue::Number(11.0)));
    assert_eq!(values[3], Some(LiteralValue::Text("b".into())));
    assert_eq!(values[4], Some(LiteralValue::Text("z".into())));
    assert!(
        matches!(&values[5], Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Na),
        "{:?}",
        values[5]
    );
}

#[test]
fn volatile_is_the_seven_excel_volatile_builtins() {
    let volatile = catalog()
        .iter()
        .filter(|info| info.volatile)
        .map(|info| info.name)
        .collect::<Vec<_>>();
    assert_eq!(
        volatile,
        [
            "INDIRECT",
            "NOW",
            "OFFSET",
            "RAND",
            "RANDARRAY",
            "RANDBETWEEN",
            "TODAY"
        ]
    );
}

#[test]
fn a_few_signatures_read_as_documented() {
    let find =
        |name: &str| -> &BuiltinFunctionInfo { catalog().iter().find(|f| f.name == name).unwrap() };
    let arg_names = |name: &str| find(name).args.iter().map(|a| a.name).collect::<Vec<_>>();

    let if_fn = find("IF");
    assert_eq!((if_fn.min_args, if_fn.max_args), (2, Some(3)));
    assert_eq!(
        arg_names("IF"),
        ["logical_test", "value_if_true", "value_if_false"]
    );

    let countif = find("COUNTIF");
    assert_eq!((countif.min_args, countif.max_args), (2, Some(2)));

    let choose = find("CHOOSE");
    assert_eq!((choose.min_args, choose.max_args), (2, None));

    let sum = find("SUM");
    assert_eq!(sum.min_args, 1);
    let repeat = sum.repeat.unwrap();
    assert_eq!((repeat.start, repeat.len), (1, 1));

    let let_fn = find("LET");
    assert_eq!(
        arg_names("LET"),
        [
            "name1",
            "name_value1",
            "name2",
            "name_value2",
            "calculation"
        ]
    );
    let repeat = let_fn.repeat.unwrap();
    assert_eq!((repeat.start, repeat.len), (2, 2));

    let stdev = find("STDEV.S");
    assert_eq!(stdev.aliases, ["STDEV"]);
    assert_eq!(stdev.docs_path, "stats/stdev-s");
    // Excel's argument names.
    assert_eq!(arg_names("ISOWEEKNUM"), ["date"]);
    assert_eq!(arg_names("SUMXMY2"), ["array_x", "array_y"]);
    assert_eq!(arg_names("MAKEARRAY"), ["rows", "cols", "lambda"]);
    assert!(find("NOW").volatile);
    assert!(!find("SUM").volatile);
}

/// Builtins that evaluate a call with one argument fewer than the documented
/// minimum, which Excel refuses. The registry's `Function::min_args` is one
/// lower than documented: `SUM()` and `COUNT()` return 0, and `CEILING(x)`
/// and `FLOOR(x)` round to a significance of 1.
const ACCEPTS_ONE_FEWER: &[&str] = &["CEILING", "COUNT", "FLOOR", "SUM"];

/// Builtins that evaluate a call with one argument more than the documented
/// maximum, which Excel refuses. The engine does not check their maximum:
/// the registry marks them variadic, or gives one schema slot for several
/// arguments, and the implementation ignores the extra argument.
const ACCEPTS_ONE_MORE: &[&str] = &[
    "ABS",
    "BIN2DEC",
    "CHAR",
    "CLEAN",
    "CODE",
    "COLUMNS",
    "COUNTIF",
    "COVARIANCE.P",
    "DAY",
    "ERF.PRECISE",
    "ERFC",
    "EVEN",
    "EXACT",
    "EXP",
    "FACT",
    "FACTDOUBLE",
    "FALSE",
    "FISHERINV",
    "GAMMA",
    "GAMMALN",
    "GAMMALN.PRECISE",
    "GAUSS",
    "GROWTH",
    "HEX2DEC",
    "HOUR",
    "IMABS",
    "IMAGINARY",
    "IMARGUMENT",
    "IMCONJUGATE",
    "IMCOS",
    "IMEXP",
    "IMLN",
    "IMLOG10",
    "IMLOG2",
    "IMREAL",
    "IMSIN",
    "IMSQRT",
    "INT",
    "ISOWEEKNUM",
    "LARGE",
    "LEN",
    "LENB",
    "LN",
    "LOG10",
    "LOWER",
    "MINUTE",
    "MONTH",
    "NORMSDIST",
    "NOW",
    "OCT2DEC",
    "ODD",
    "PERCENTILE.INC",
    "PERCENTRANK.EXC",
    "PERCENTRANK.INC",
    "PHI",
    "PI",
    "PROPER",
    "QUARTILE.INC",
    "RAND",
    "RANK.AVG",
    "RANK.EQ",
    "ROWS",
    "SECOND",
    "SIGN",
    "SMALL",
    "SQRT",
    "SQRTPI",
    "TODAY",
    "TRANSPOSE",
    "TREND",
    "TRIM",
    "TRUE",
    "UNICHAR",
    "UNICODE",
    "UPPER",
    "VALUE",
    "YEAR",
];

/// Keep spilled summary tables in a single cell so they cannot overlap
/// the next case. The other calls use placeholder arguments.
fn call(name: &str, arity: usize) -> String {
    match (name, arity) {
        ("GROUPBY", 3) => r#"=ROWS(GROUPBY({1;1},{2;3},"SUM"))"#.into(),
        ("PIVOTBY", 4) => r#"=ROWS(PIVOTBY({1;1},{2;2},{3;4},"SUM"))"#.into(),
        _ => format!("={name}({})", vec!["1"; arity].join(",")),
    }
}

#[test]
// A registry smoke test with placeholder arguments. A domain error can
// still mean the name resolved. Typed examples below check actual results.
fn placeholder_calls_resolve_and_track_known_arity_exceptions() {
    let mut cases = Vec::new();
    for info in catalog() {
        let mut add =
            |name: &'static str, arity: usize, accepted: bool| cases.push((name, arity, accepted));
        if let Some(below) = info.min_args.checked_sub(1) {
            add(info.name, below, false);
        }
        add(info.name, info.min_args, true);
        // Every alias evaluates.
        for alias in info.aliases {
            add(alias, info.min_args, true);
        }
        match (info.max_args, info.repeat) {
            (Some(max), _) => {
                add(info.name, max, true);
                add(info.name, max + 1, false);
            }
            (None, Some(repeat)) => add(info.name, info.args.len() + repeat.len, true),
            (None, None) => unreachable!(),
        }
    }

    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    let mut failures = Vec::new();
    let mut rows = Vec::new();
    for (index, (name, arity, _)) in cases.iter().enumerate() {
        let row = u32::try_from(index + 1).unwrap();
        let formula = call(name, *arity);
        match parse(&formula).map_err(|e| e.to_string()).and_then(|ast| {
            engine
                .set_cell_formula("S", row, 1, ast)
                .map_err(|e| e.to_string())
        }) {
            Ok(()) => rows.push(Some(row)),
            Err(error) => {
                rows.push(None);
                failures.push(format!("{formula}: not accepted: {error}"));
            }
        }
    }
    engine.evaluate_all().unwrap();

    let mut exceptions = BTreeSet::new();
    for info in catalog() {
        if ACCEPTS_ONE_FEWER.contains(&info.name) {
            exceptions.insert((info.name, info.min_args - 1));
        }
        if ACCEPTS_ONE_MORE.contains(&info.name) {
            exceptions.insert((info.name, info.max_args.unwrap() + 1));
        }
    }
    for ((name, arity, accepted), row) in cases.iter().zip(rows) {
        let Some(row) = row else { continue };
        let formula = call(name, *arity);
        let value = engine.get_cell_value("S", row, 1);
        let is_error = matches!(value, Some(LiteralValue::Error(_)));
        let is_name_error =
            matches!(&value, Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Name);
        let expects_error = !accepted && !exceptions.contains(&(*name, *arity));
        if value.is_none() || is_name_error || (!accepted && is_error != expects_error) {
            failures.push(format!("{formula} -> {value:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn typed_calls_check_documented_boundaries_and_repeated_groups() {
    use formualizer_eval::interpreter::Interpreter;
    let engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    let interp = Interpreter::new(&engine, "S");
    let eval = |formula: &str| match interp.evaluate_ast(&parse(formula).unwrap()) {
        Ok(value) => value.into_literal(),
        Err(error) => LiteralValue::Error(error),
    };
    // These bounds, formulas and results are independent of the generated
    // signature table. Check both ends of a bounded optional argument and
    // whole repeats with and without a trailing calculation.
    use LiteralValue::{Int, Number, Text};
    for (name, min, max, repeat, formula, expected) in [
        ("ROUND", 2, Some(2), None, "=ROUND(2.55,1)", Number(2.6)),
        ("LEFT", 1, Some(2), None, "=LEFT(\"abc\")", Text("a".into())),
        (
            "LEFT",
            1,
            Some(2),
            None,
            "=LEFT(\"abc\",2)",
            Text("ab".into()),
        ),
        (
            "ISOWEEKNUM",
            1,
            Some(1),
            None,
            "=ISOWEEKNUM(DATE(2024,1,1))",
            Int(1),
        ),
        (
            "SUMX2MY2",
            2,
            Some(2),
            None,
            "=SUMX2MY2({3,4},{1,2})",
            Number(20.0),
        ),
        ("RRI", 3, Some(3), None, "=RRI(2,100,400)", Number(1.0)),
        (
            "ISPMT",
            4,
            Some(4),
            None,
            "=ISPMT(0.1,1,2,100)",
            Number(-5.0),
        ),
        (
            "LET",
            3,
            None,
            Some((2, 2)),
            "=LET(x,2,y,3,x*y)",
            Number(6.0),
        ),
        (
            "SUMIFS",
            3,
            None,
            Some((3, 2)),
            "=SUMIFS({1,2,3},{3,4,5},\">3\",{1,1,2},1)",
            Number(2.0),
        ),
    ] {
        let info = catalog().iter().find(|f| f.name == name).unwrap();
        assert_eq!((info.min_args, info.max_args), (min, max), "{name}");
        assert_eq!(info.repeat.map(|r| (r.start, r.len)), repeat, "{name}");
        assert_eq!(eval(formula), expected, "{formula}");
    }
    for (formula, reason) in [
        ("=ROUND(2.55)", "Too few arguments"),
        ("=ROUND(2.55,1,2)", "Too many arguments"),
        ("=LET(x,2,y,3)", "LET expects name/value pairs"),
        (
            "=SUMIFS({1,2,3},{3,4,5},\">3\",{1,1,2})",
            "Function expects criteria range and criterion pairs",
        ),
    ] {
        let LiteralValue::Error(error) = eval(formula) else {
            panic!("{formula} must fail for arity");
        };
        assert_eq!(error.kind, ExcelErrorKind::Value, "{formula}");
        assert!(
            error.message().is_some_and(|m| m.starts_with(reason)),
            "{formula}: {error:?}"
        );
    }
}
