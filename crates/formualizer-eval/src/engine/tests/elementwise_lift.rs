//! Scalar-parameter functions lift elementwise over multi-cell arguments.
//!
//! Excel evaluates `ABS(A1:A2)` inside `SUMPRODUCT` as `{ABS(A1);ABS(A2)}`.
//! Before lifting, the scalar parameter took the range's first cell (`LEN`)
//! or failed (`ABS`), so `SUMPRODUCT(--(LEN(A1:A3)<>0))` counted one cell.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

/// A1:A3 = 1, -2, "x"; B1:B2 = 3, 4; the formula in D1.
fn eval(formula: &str) -> LiteralValue {
    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    engine.add_sheet("Sheet1").ok();
    for (row, value) in [
        LiteralValue::Number(1.0),
        LiteralValue::Number(-2.0),
        LiteralValue::Text("x".into()),
    ]
    .into_iter()
    .enumerate()
    {
        engine
            .set_cell_value("Sheet1", row as u32 + 1, 1, value)
            .unwrap();
    }
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(3.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(4.0))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 4, parse(formula).unwrap())
        .unwrap();
    engine
        .evaluate_cell("Sheet1", 1, 4)
        .unwrap()
        .unwrap_or(LiteralValue::Empty)
}

fn number(formula: &str) -> f64 {
    match eval(formula) {
        LiteralValue::Number(n) => n,
        LiteralValue::Int(i) => i as f64,
        other => panic!("{formula}: expected a number, got {other:?}"),
    }
}

#[test]
fn numeric_function_lifts_over_a_range_inside_sumproduct() {
    assert_eq!(number("=SUMPRODUCT(ABS(A1:A2),B1:B2)"), 11.0);
    assert_eq!(number("=SUM(ABS(A1:A2))"), 3.0);
    assert_eq!(number("=SUMPRODUCT(ROUND(A1:A2*1.25,0))"), -2.0);
}

#[test]
fn text_function_lifts_over_every_cell_not_the_first() {
    assert_eq!(number("=SUMPRODUCT(--(LEN(A1:A3)<>0))"), 3.0);
    assert_eq!(number("=SUMPRODUCT(LEN(A1:A3))"), 4.0);
}

#[test]
fn lifted_result_has_the_shape_of_the_argument() {
    assert_eq!(number("=ROWS(ABS(A1:A2))"), 2.0);
    assert_eq!(number("=COLUMNS(LEN({\"a\",\"bb\",\"ccc\"}))"), 3.0);
    assert_eq!(number("=INDEX(LEN({\"a\",\"bb\",\"ccc\"}),1,3)"), 3.0);
}

#[test]
fn shapes_broadcast_and_a_short_argument_gives_na() {
    // One column against one row: every pairing.
    assert_eq!(number("=SUM(POWER({1;2},{1,2}))"), 8.0);
    // A shorter argument on a multi-cell axis: #N/A at the missing element.
    match eval("=INDEX(POWER({1,2,3},{1,2}),1,3)") {
        LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Na),
        other => panic!("expected #N/A, got {other:?}"),
    }
}

#[test]
fn errors_stay_per_element() {
    // ABS("x") is #VALUE!; the other elements are unaffected.
    assert_eq!(number("=SUMPRODUCT(IFERROR(ABS(A1:A3),0))"), 3.0);
}

#[test]
fn single_cell_arguments_are_not_lifted() {
    assert_eq!(number("=ABS(A2)"), 2.0);
    assert_eq!(number("=LEN(A1:A1)"), 1.0);
}

#[test]
fn trig_functions_lift_every_cell_of_a_range_in_linear_time() {
    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    engine.add_sheet("Sheet1").ok();
    let xs = [0.1_f64, 0.5, 1.0, 1.5, 2.0];
    let ys = [1.0_f64, 2.0, -1.0, 0.5, 3.0];
    for (i, (&x, &y)) in xs.iter().zip(ys.iter()).enumerate() {
        engine
            .set_cell_value("Sheet1", i as u32 + 1, 1, LiteralValue::Number(x))
            .unwrap();
        engine
            .set_cell_value("Sheet1", i as u32 + 1, 2, LiteralValue::Number(y))
            .unwrap();
    }

    let checks = [
        ("=SUM(SIN(A1:A5))", xs.iter().map(|x| x.sin()).sum::<f64>()),
        ("=SUM(COS(A1:A5))", xs.iter().map(|x| x.cos()).sum::<f64>()),
        ("=SUM(TAN(A1:A5))", xs.iter().map(|x| x.tan()).sum::<f64>()),
        (
            "=SUM(ATAN2(A1:A5,1))",
            xs.iter().map(|x| 1.0_f64.atan2(*x)).sum::<f64>(),
        ),
        (
            "=SUM(ATAN2(A1:A5,B1:B5))",
            xs.iter()
                .zip(ys.iter())
                .map(|(x, y)| y.atan2(*x))
                .sum::<f64>(),
        ),
    ];

    for (idx, (formula, expected)) in checks.into_iter().enumerate() {
        let row = idx as u32 + 1;
        engine
            .set_cell_formula("Sheet1", row, 4, parse(formula).unwrap())
            .unwrap();
        let got = match engine.evaluate_cell("Sheet1", row, 4).unwrap() {
            Some(LiteralValue::Number(n)) => n,
            other => panic!("{formula}: expected number, got {other:?}"),
        };
        assert!(
            (got - expected).abs() < 1e-12,
            "{formula}: got {got}, expected {expected}"
        );
    }

    // 2D range spill parity on SIN(A1:B2)
    engine
        .set_cell_formula("Sheet1", 1, 6, parse("=SIN(A1:B2)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    for (r, &x) in [xs[0], xs[1]].iter().enumerate() {
        let got = match engine.get_cell_value("Sheet1", r as u32 + 1, 6) {
            Some(LiteralValue::Number(n)) => n,
            other => panic!("F{}: got {other:?}", r + 1),
        };
        assert!((got - x.sin()).abs() < 1e-12);
    }
    for (r, &y) in [ys[0], ys[1]].iter().enumerate() {
        let got = match engine.get_cell_value("Sheet1", r as u32 + 1, 7) {
            Some(LiteralValue::Number(n)) => n,
            other => panic!("G{}: got {other:?}", r + 1),
        };
        assert!((got - y.sin()).abs() < 1e-12);
    }
}

#[test]
fn fixed_lifted_argument_honors_range_view_and_resolve_once() {
    use crate::args::ArgSchema;
    use crate::function::{FnCaps, Function};
    use crate::traits::{ArgumentHandle, CalcValue, FunctionContext, ResolvedArgument};
    use formualizer_common::ExcelError;
    use std::sync::Arc;

    struct ResolveOnceInspector;
    impl Function for ResolveOnceInspector {
        fn name(&self) -> &'static str {
            "_TEST_RESOLVE_ONCE_LIFT"
        }
        fn caps(&self) -> FnCaps {
            FnCaps::PURE | FnCaps::ELEMENTWISE
        }
        fn min_args(&self) -> usize {
            1
        }
        fn arg_schema(&self) -> &'static [ArgSchema] {
            &crate::builtins::utils::ARG_ANY_ONE[..]
        }
        fn eval<'a, 'b, 'c>(
            &self,
            args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            // A lifted scalar element must NOT fall back to the original range
            // AST when inspected through range_view(), resolve_once(), range(),
            // or lazy_values_owned().
            assert!(
                args[0].range_view().is_err(),
                "lifted scalar must not resolve back to the whole input RangeView"
            );
            assert!(
                args[0].range().is_err(),
                "lifted scalar must not resolve back to the whole input Range"
            );
            let resolved_scalar = match args[0].resolve_once()? {
                ResolvedArgument::Value(cv) => cv.into_literal(),
                ResolvedArgument::Range(_) => {
                    panic!("resolve_once returned Range for lifted scalar")
                }
                ResolvedArgument::ReferenceError(e) => return Err(e),
            };
            let lazy: Vec<LiteralValue> = args[0].lazy_values_owned()?.collect();
            assert_eq!(lazy, vec![resolved_scalar.clone()]);
            Ok(CalcValue::Scalar(resolved_scalar))
        }
    }

    let wb = TestWorkbook::default().with_function(Arc::new(ResolveOnceInspector));
    let mut engine = Engine::new(wb, EvalConfig::default());
    engine.add_sheet("Sheet1").ok();
    for (r, v) in [10.0, 20.0, 30.0].into_iter().enumerate() {
        engine
            .set_cell_value("Sheet1", r as u32 + 1, 1, LiteralValue::Number(v))
            .unwrap();
    }
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            3,
            parse("=SUM(_TEST_RESOLVE_ONCE_LIFT(A1:A3))").unwrap(),
        )
        .unwrap();
    let got = engine.evaluate_cell("Sheet1", 1, 3).unwrap();
    assert_eq!(got, Some(LiteralValue::Number(60.0)));
}

#[test]
fn whole_column_lifted_calls_preserve_uniform_tails_and_na_bounds() {
    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    engine.add_sheet("Sheet1").ok();
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(1.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(2.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(1.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(1.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 2, LiteralValue::Number(1.0))
        .unwrap();

    // Non-zero tail: COS(Empty) == COS(0) == 1.0 across the remaining 1,048,574 rows.
    engine
        .set_cell_formula("Sheet1", 1, 4, parse("=SUM(COS(A:A))").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 2, 4, parse("=SUM(SIN(A:A))").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 3, 4, parse("=SUM(ABS(A:A))").unwrap())
        .unwrap();
    // Mixed whole-column tailed A:A against shorter 3-row B1:B3:
    // rows 1..=3 evaluate ATAN2(A_r, B_r), row 4+ is #N/A.
    engine
        .set_cell_formula("Sheet1", 4, 4, parse("=INDEX(ATAN2(A:A,B1:B3),2)").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 5, 4, parse("=INDEX(ATAN2(A:A,B1:B3),4)").unwrap())
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            6,
            4,
            parse("=SUM(IFERROR(ATAN2(A:A,B1:B3),0))").unwrap(),
        )
        .unwrap();

    engine.evaluate_all().unwrap();

    let cos_expected = 1.0_f64.cos() + 2.0_f64.cos() + 1_048_574.0;
    let cos_got = match engine.get_cell_value("Sheet1", 1, 4) {
        Some(LiteralValue::Number(n)) => n,
        other => panic!("COS(A:A): got {other:?}"),
    };
    assert!(
        (cos_got - cos_expected).abs() < 1e-6,
        "COS(A:A): got {cos_got}, expected {cos_expected}"
    );

    let sin_expected = 1.0_f64.sin() + 2.0_f64.sin();
    let sin_got = match engine.get_cell_value("Sheet1", 2, 4) {
        Some(LiteralValue::Number(n)) => n,
        other => panic!("SIN(A:A): got {other:?}"),
    };
    assert!(
        (sin_got - sin_expected).abs() < 1e-12,
        "SIN(A:A): got {sin_got}, expected {sin_expected}"
    );

    assert_eq!(
        engine.get_cell_value("Sheet1", 3, 4),
        Some(LiteralValue::Number(3.0))
    );

    let atan2_r2 = match engine.get_cell_value("Sheet1", 4, 4) {
        Some(LiteralValue::Number(n)) => n,
        other => panic!("ATAN2 row 2: got {other:?}"),
    };
    assert!((atan2_r2 - 1.0_f64.atan2(2.0)).abs() < 1e-12);

    assert!(
        matches!(
            engine.get_cell_value("Sheet1", 5, 4),
            Some(LiteralValue::Error(ref e)) if e.kind == ExcelErrorKind::Na
        ),
        "ATAN2 row 4 past B1:B3 must be #N/A, got {:?}",
        engine.get_cell_value("Sheet1", 5, 4)
    );

    let atan2_sum_expected = 1.0_f64.atan2(1.0) + 1.0_f64.atan2(2.0) + 1.0_f64.atan2(0.0);
    let atan2_sum = match engine.get_cell_value("Sheet1", 6, 4) {
        Some(LiteralValue::Number(n)) => n,
        other => panic!("SUM(IFERROR(ATAN2)): got {other:?}"),
    };
    assert!(
        (atan2_sum - atan2_sum_expected).abs() < 1e-12,
        "SUM(IFERROR(ATAN2)): got {atan2_sum}, expected {atan2_sum_expected}"
    );
}

#[test]
fn non_pure_and_volatile_elementwise_functions_do_not_collapse_uniform_tail() {
    use crate::args::ArgSchema;
    use crate::function::{FnCaps, Function};
    use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
    use formualizer_common::ExcelError;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct CountingFn {
        name: &'static str,
        caps: FnCaps,
        calls: Arc<AtomicUsize>,
    }
    impl Function for CountingFn {
        fn name(&self) -> &'static str {
            self.name
        }
        fn caps(&self) -> FnCaps {
            self.caps
        }
        fn min_args(&self) -> usize {
            1
        }
        fn arg_schema(&self) -> &'static [ArgSchema] {
            &crate::builtins::utils::ARG_ANY_ONE[..]
        }
        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            let n = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(CalcValue::Scalar(LiteralValue::Number(n as f64)))
        }
    }

    // Test the PURE gate and VOLATILE gate independently.
    for (name, caps) in [
        ("_TEST_NON_PURE_COUNTER", FnCaps::ELEMENTWISE),
        (
            "_TEST_PURE_VOLATILE_COUNTER",
            FnCaps::ELEMENTWISE | FnCaps::PURE | FnCaps::VOLATILE,
        ),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let wb = TestWorkbook::default().with_function(Arc::new(CountingFn {
            name,
            caps,
            calls: calls.clone(),
        }));
        let mut engine = Engine::new(wb, EvalConfig::default());
        engine.add_sheet("Sheet1").ok();
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(1.0))
            .unwrap();
        let formula = format!("=SUM({name}(A1:A200))");
        engine
            .set_cell_formula("Sheet1", 1, 3, parse(&formula).unwrap())
            .unwrap();
        let got = engine.evaluate_cell("Sheet1", 1, 3).unwrap();
        assert_eq!(
            calls.load(Ordering::Relaxed),
            200,
            "{name} must not collapse uniform tail"
        );
        assert_eq!(got, Some(LiteralValue::Number((200 * 201 / 2) as f64)));
    }
}

#[test]
fn pure_elementwise_tail_path_bounds_dispatches_across_tail_shapes() {
    use crate::args::ArgSchema;
    use crate::function::{FnCaps, Function};
    use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
    use formualizer_common::ExcelError;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct PureCounter(Arc<AtomicUsize>);
    impl Function for PureCounter {
        fn name(&self) -> &'static str {
            "_TEST_PURE_TAIL_COUNTER"
        }
        fn caps(&self) -> FnCaps {
            FnCaps::PURE | FnCaps::ELEMENTWISE
        }
        fn min_args(&self) -> usize {
            1
        }
        fn arg_schema(&self) -> &'static [ArgSchema] {
            &crate::builtins::utils::ARG_ANY_ONE[..]
        }
        fn eval<'a, 'b, 'c>(
            &self,
            args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            let n = match args[0].value()?.into_literal() {
                LiteralValue::Number(v) => v,
                LiteralValue::Int(i) => i as f64,
                LiteralValue::Empty => 0.0,
                LiteralValue::Error(e) => return Err(e),
                _ => 0.0,
            };
            Ok(CalcValue::Scalar(LiteralValue::Number(n + 1.0)))
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let wb = TestWorkbook::default().with_function(Arc::new(PureCounter(calls.clone())));
    let mut engine = Engine::new(wb, EvalConfig::default());
    engine.add_sheet("Sheet1").ok();
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(2.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(3.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(5.0))
        .unwrap();

    // Bottom tail (whole column A:A): 1,048,576 rows -> active rows + 1 bottom tail cell.
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            4,
            parse("=SUM(_TEST_PURE_TAIL_COUNTER(A:A))").unwrap(),
        )
        .unwrap();
    let got_col = engine.evaluate_cell("Sheet1", 1, 4).unwrap();
    assert_eq!(got_col, Some(LiteralValue::Number(2.0 + 3.0 + 1_048_576.0)));
    assert!(
        calls.load(Ordering::Relaxed) <= 10,
        "bottom tail must not materialize A:A, saw {} calls",
        calls.load(Ordering::Relaxed)
    );

    // Right tail (whole row 2:2): 16,384 cols -> active cols + 1 right tail cell.
    calls.store(0, Ordering::Relaxed);
    engine
        .set_cell_formula(
            "Sheet1",
            3,
            4,
            parse("=SUM(_TEST_PURE_TAIL_COUNTER(2:2))").unwrap(),
        )
        .unwrap();
    let got_row2 = engine.evaluate_cell("Sheet1", 3, 4).unwrap();
    assert_eq!(got_row2, Some(LiteralValue::Number(3.0 + 16_384.0)));
    assert!(
        calls.load(Ordering::Relaxed) <= 10,
        "right tail must not materialize 2:2, saw {} calls",
        calls.load(Ordering::Relaxed)
    );

    // Corner + bottom tail (A:B, 2 x 1,048,576).
    calls.store(0, Ordering::Relaxed);
    engine
        .set_cell_formula(
            "Sheet1",
            4,
            4,
            parse("=SUM(_TEST_PURE_TAIL_COUNTER(A:B))").unwrap(),
        )
        .unwrap();
    let got_ab = engine.evaluate_cell("Sheet1", 4, 4).unwrap();
    assert_eq!(
        got_ab,
        Some(LiteralValue::Number(2.0 + 3.0 + 5.0 + 2.0 * 1_048_576.0))
    );
    assert!(
        calls.load(Ordering::Relaxed) <= 16,
        "A:B tail must stay compact, saw {} calls",
        calls.load(Ordering::Relaxed)
    );

    // Nested tailed input (`SIN(COS(A:A))`), intermediate operand (`ATAN2(A:A, B1:B10)`),
    // and error in tail (`SQRT(A:A - 1)`).
    engine
        .set_cell_formula("Sheet1", 5, 4, parse("=SUM(SIN(COS(A:A)))").unwrap())
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            6,
            4,
            parse("=INDEX(ATAN2(A:A,B1:B10),11)").unwrap(),
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 7, 4, parse("=INDEX(SQRT(A:A-1),100)").unwrap())
        .unwrap();

    let nested = match engine.evaluate_cell("Sheet1", 5, 4).unwrap() {
        Some(LiteralValue::Number(n)) => n,
        other => panic!("nested SIN(COS(A:A)): got {other:?}"),
    };
    let expected_nested =
        2.0_f64.cos().sin() + 3.0_f64.cos().sin() + 1_048_574.0 * 0.0_f64.cos().sin();
    assert!(
        (nested - expected_nested).abs() < 1e-6,
        "nested SIN(COS(A:A)): got {nested}, expected {expected_nested}"
    );
    assert!(matches!(
        engine.evaluate_cell("Sheet1", 6, 4).unwrap(),
        Some(LiteralValue::Error(ref e)) if e.kind == ExcelErrorKind::Na
    ));
    assert!(matches!(
        engine.evaluate_cell("Sheet1", 7, 4).unwrap(),
        Some(LiteralValue::Error(ref e)) if e.kind == ExcelErrorKind::Num
    ));
}

#[test]
fn non_lifted_argument_preserves_reference_and_range_accessors() {
    use crate::args::{ArgSchema, ShapeKind};
    use crate::function::{FnCaps, Function, FunctionResolution};
    use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
    use formualizer_common::{ArgKind, CoercionPolicy, ExcelError};
    use std::sync::{Arc, LazyLock};

    static MIXED_SCHEMA: LazyLock<[ArgSchema; 2]> = LazyLock::new(|| {
        [
            ArgSchema {
                kinds: smallvec::smallvec![ArgKind::Any],
                required: true,
                by_ref: false,
                shape: ShapeKind::Scalar,
                coercion: CoercionPolicy::None,
                max: None,
                repeating: None,
                default: None,
            },
            ArgSchema {
                kinds: smallvec::smallvec![ArgKind::Any],
                required: true,
                by_ref: false,
                shape: ShapeKind::Range,
                coercion: CoercionPolicy::None,
                max: None,
                repeating: None,
                default: None,
            },
        ]
    });

    struct MixedLiftFn;
    impl Function for MixedLiftFn {
        fn name(&self) -> &'static str {
            "_TEST_MIXED_LIFT_REF"
        }
        fn caps(&self) -> FnCaps {
            FnCaps::PURE | FnCaps::ELEMENTWISE
        }
        fn min_args(&self) -> usize {
            2
        }
        fn arg_schema(&self) -> &'static [ArgSchema] {
            &*MIXED_SCHEMA
        }
        fn eval<'a, 'b, 'c>(
            &self,
            args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            let lifted_val = match args[0].value()?.into_literal() {
                LiteralValue::Number(n) => n,
                LiteralValue::Int(i) => i as f64,
                _ => 0.0,
            };
            // Non-lifted range-shaped argument B1 must still resolve as a reference/range.
            let view = args[1].range_view()?;
            assert_eq!(view.dims(), (1, 1));
            let _ = args[1].range()?;
            assert!(matches!(
                args[1].resolve_reference_or_value()?,
                FunctionResolution::Reference(_)
            ));
            let base = match view.get_cell(0, 0) {
                LiteralValue::Number(n) => n,
                LiteralValue::Int(i) => i as f64,
                _ => 0.0,
            };
            Ok(CalcValue::Scalar(LiteralValue::Number(lifted_val + base)))
        }
    }

    let wb = TestWorkbook::default().with_function(Arc::new(MixedLiftFn));
    let mut engine = Engine::new(wb, EvalConfig::default());
    engine.add_sheet("Sheet1").ok();
    for (r, v) in [1.0, 2.0, 3.0].into_iter().enumerate() {
        engine
            .set_cell_value("Sheet1", r as u32 + 1, 1, LiteralValue::Number(v))
            .unwrap();
    }
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            4,
            parse("=SUM(_TEST_MIXED_LIFT_REF(A1:A3,B1))").unwrap(),
        )
        .unwrap();
    assert_eq!(
        engine.evaluate_cell("Sheet1", 1, 4).unwrap(),
        Some(LiteralValue::Number(36.0))
    );
}
