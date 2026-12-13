#[cfg(test)]
mod tests {
    use crate::test_workbook::TestWorkbook;
    use formualizer_common::error::{ExcelError, ExcelErrorKind};
    use formualizer_parse::LiteralValue;
    use formualizer_parse::parser::Parser;
    use std::sync::Arc;

    /// Helper function to parse and evaluate a formula.
    fn evaluate_formula(formula: &str, wb: &TestWorkbook) -> Result<LiteralValue, ExcelError> {
        let mut parser = Parser::new(formula).unwrap();
        let ast = parser
            .parse()
            .map_err(|e| ExcelError::new(ExcelErrorKind::Error).with_message(e.message.clone()))?;

        let interpreter = wb.interpreter();

        let cv = interpreter.evaluate_ast(&ast)?;
        if formula.contains('{') {
            Ok(match cv {
                crate::traits::CalcValue::Scalar(v)
                | crate::traits::CalcValue::AnnotatedScalar(v, _) => v,
                crate::traits::CalcValue::Range(rv) => {
                    let (rows, _cols) = rv.dims();
                    let mut data = Vec::with_capacity(rows);
                    let _ = rv.for_each_row(&mut |row| {
                        data.push(row.to_vec());
                        Ok(())
                    });
                    LiteralValue::Array(data)
                }
                crate::traits::CalcValue::Callable(_) => {
                    LiteralValue::Error(ExcelError::new(ExcelErrorKind::Calc))
                }
            })
        } else {
            Ok(cv.into_literal())
        }
    }

    fn create_workbook() -> TestWorkbook {
        use std::sync::Arc;
        TestWorkbook::new()
            .with_function(Arc::new(crate::builtins::math::SumFn))
            .with_function(Arc::new(crate::builtins::logical::IfFn))
            .with_function(Arc::new(crate::builtins::logical::AndFn))
            .with_function(Arc::new(crate::builtins::logical::TrueFn))
            .with_function(Arc::new(crate::builtins::logical::FalseFn))
    }

    #[test]
    fn range_duplicate_sum_is_correct() {
        // Prepare a small range and sum it twice; internal caching is an engine concern.
        let wb = TestWorkbook::new()
            .with_function(Arc::new(crate::builtins::math::SumFn))
            .with_cell("Sheet1", 1, 1, LiteralValue::Int(1))
            .with_cell("Sheet1", 1, 2, LiteralValue::Int(2))
            .with_cell("Sheet1", 2, 1, LiteralValue::Int(3))
            .with_cell("Sheet1", 2, 2, LiteralValue::Int(4));
        let mut parser = Parser::new("=SUM(A1:B2, A1:B2)").unwrap();
        let ast = parser.parse().unwrap();
        let interp = wb.interpreter();
        let res = interp.evaluate_ast(&ast).unwrap().into_literal();
        assert_eq!(res, LiteralValue::Number(20.0));
    }

    #[test]
    fn test_basic_arithmetic() {
        let wb = create_workbook();
        // Basic arithmetic
        assert_eq!(
            evaluate_formula("=1+2", &wb).unwrap(),
            LiteralValue::Number(3.0)
        );
        assert_eq!(
            evaluate_formula("=3-1", &wb).unwrap(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            evaluate_formula("=2*3", &wb).unwrap(),
            LiteralValue::Number(6.0)
        );
        assert_eq!(
            evaluate_formula("=6/2", &wb).unwrap(),
            LiteralValue::Number(3.0)
        );
        assert_eq!(
            evaluate_formula("=2^3", &wb).unwrap(),
            LiteralValue::Number(8.0)
        );

        // Order of operations
        assert_eq!(
            evaluate_formula("=1+2*3", &wb).unwrap(),
            LiteralValue::Number(7.0)
        );
        assert_eq!(
            evaluate_formula("=(1+2)*3", &wb).unwrap(),
            LiteralValue::Number(9.0)
        );
        assert_eq!(
            evaluate_formula("=2^3+1", &wb).unwrap(),
            LiteralValue::Number(9.0)
        );
        assert_eq!(
            evaluate_formula("=2^(3+1)", &wb).unwrap(),
            LiteralValue::Number(16.0)
        );
    }

    #[test]
    fn test_unary_operators() {
        let wb = create_workbook();
        // Unary operators
        assert_eq!(
            evaluate_formula("=-5", &wb).unwrap(),
            LiteralValue::Number(-5.0)
        );
        assert_eq!(
            evaluate_formula("=+5", &wb).unwrap(),
            LiteralValue::Number(5.0)
        );
        assert_eq!(
            evaluate_formula("=--5", &wb).unwrap(),
            LiteralValue::Number(5.0)
        );
        assert_eq!(
            evaluate_formula("=-(-5)", &wb).unwrap(),
            LiteralValue::Number(5.0)
        );

        // Percentage operator
        assert_eq!(
            evaluate_formula("=50%", &wb).unwrap(),
            LiteralValue::Number(0.5)
        );
        assert_eq!(
            evaluate_formula("=100%+20%", &wb).unwrap(),
            LiteralValue::Number(1.2)
        );
    }

    /// Unary `+` is a pass-through (identity) operator in Excel/LibreOffice,
    /// not a numeric coercion. The `=+A1` idiom is a Lotus 1-2-3 carry-over
    /// that is common in finance models, and must not turn text labels into
    /// `#VALUE!`. Unary `-` and `%` retain their numeric-coercion semantics.
    ///
    /// Ground truth was captured by writing the same formulas to an .xlsx,
    /// having LibreOffice recalculate them, and reading back cached values.
    #[test]
    fn test_unary_plus_is_passthrough_excel_parity() {
        let wb = create_workbook()
            .with_cell("Sheet1", 1, 1, LiteralValue::Text("2014F".to_string()))
            .with_cell("Sheet1", 2, 1, LiteralValue::Text("hello".to_string()))
            .with_cell("Sheet1", 3, 1, LiteralValue::Text("5".to_string()))
            .with_cell("Sheet1", 4, 1, LiteralValue::Number(42.0))
            .with_cell("Sheet1", 5, 1, LiteralValue::Number(-3.5))
            .with_cell("Sheet1", 6, 1, LiteralValue::Boolean(true))
            .with_cell("Sheet1", 7, 1, LiteralValue::Boolean(false))
            .with_cell("Sheet1", 8, 1, LiteralValue::Empty)
            .with_cell(
                "Sheet1",
                9,
                1,
                LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
            );

        // Reference operand: text passes through unchanged. Pre-fix this returned #VALUE!.
        assert_eq!(
            evaluate_formula("=+A1", &wb).unwrap(),
            LiteralValue::Text("2014F".to_string()),
        );
        assert_eq!(
            evaluate_formula("=+A2", &wb).unwrap(),
            LiteralValue::Text("hello".to_string()),
        );
        // Numeric-looking text stays text (Excel: `=+"5"` cached as "5", not 5).
        assert_eq!(
            evaluate_formula("=+A3", &wb).unwrap(),
            LiteralValue::Text("5".to_string()),
        );
        // Numbers pass through.
        assert_eq!(
            evaluate_formula("=+A4", &wb).unwrap(),
            LiteralValue::Number(42.0),
        );
        assert_eq!(
            evaluate_formula("=+A5", &wb).unwrap(),
            LiteralValue::Number(-3.5),
        );
        // Booleans stay booleans (LibreOffice cached value confirms this).
        assert_eq!(
            evaluate_formula("=+A6", &wb).unwrap(),
            LiteralValue::Boolean(true),
        );
        assert_eq!(
            evaluate_formula("=+A7", &wb).unwrap(),
            LiteralValue::Boolean(false),
        );
        // Empty operand: identity preserves Empty (matches `=A8`).
        assert_eq!(evaluate_formula("=+A8", &wb).unwrap(), LiteralValue::Empty);
        // Errors propagate unchanged.
        match evaluate_formula("=+A9", &wb).unwrap() {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Div),
            other => panic!("expected #DIV/0! got {other:?}"),
        }

        // String literals.
        assert_eq!(
            evaluate_formula("=+\"hello\"", &wb).unwrap(),
            LiteralValue::Text("hello".to_string()),
        );
        assert_eq!(
            evaluate_formula("=+\"5\"", &wb).unwrap(),
            LiteralValue::Text("5".to_string()),
        );

        // Numeric literals (regression guard: must remain numeric).
        assert_eq!(
            evaluate_formula("=+5", &wb).unwrap(),
            LiteralValue::Number(5.0),
        );
        assert_eq!(
            evaluate_formula("=+5.5", &wb).unwrap(),
            LiteralValue::Number(5.5),
        );
        // Double unary plus on a number stays numeric.
        assert_eq!(
            evaluate_formula("=++5", &wb).unwrap(),
            LiteralValue::Number(5.0),
        );
    }

    /// Unary `-` must continue to coerce. `=-A1` on a non-numeric string
    /// must still return #VALUE! to stay Excel-compatible. Guards against an
    /// overzealous fix that pass-throughs both `+` and `-`.
    #[test]
    fn test_unary_minus_still_coerces_strings() {
        let wb = create_workbook()
            .with_cell("Sheet1", 1, 1, LiteralValue::Text("2014F".to_string()))
            .with_cell("Sheet1", 2, 1, LiteralValue::Text("5".to_string()))
            .with_cell("Sheet1", 3, 1, LiteralValue::Boolean(true))
            .with_cell("Sheet1", 4, 1, LiteralValue::Empty);

        match evaluate_formula("=-A1", &wb).unwrap() {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Value),
            other => panic!("expected #VALUE! got {other:?}"),
        }
        assert_eq!(
            evaluate_formula("=-A2", &wb).unwrap(),
            LiteralValue::Number(-5.0),
        );
        assert_eq!(
            evaluate_formula("=-A3", &wb).unwrap(),
            LiteralValue::Number(-1.0),
        );
        assert_eq!(
            evaluate_formula("=-A4", &wb).unwrap(),
            LiteralValue::Number(0.0),
        );
        match evaluate_formula("=-\"hello\"", &wb).unwrap() {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Value),
            other => panic!("expected #VALUE! got {other:?}"),
        }
    }

    /// Percent operator must continue to coerce just like unary `-`.
    #[test]
    fn test_unary_percent_still_coerces_strings() {
        let wb = create_workbook()
            .with_cell("Sheet1", 1, 1, LiteralValue::Text("2014F".to_string()))
            .with_cell("Sheet1", 2, 1, LiteralValue::Text("50".to_string()));

        match evaluate_formula("=A1%", &wb).unwrap() {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Value),
            other => panic!("expected #VALUE! got {other:?}"),
        }
        assert_eq!(
            evaluate_formula("=A2%", &wb).unwrap(),
            LiteralValue::Number(0.5),
        );
    }

    /// Unary `+` inside a larger expression: the surrounding arithmetic
    /// still coerces its operands, so `=1++"hello"` and `=1++A_text` remain
    /// #VALUE!. Pass-through only changes the value produced by the `+` node
    /// itself. Matches Excel: `=1++"hello"` -> #VALUE!, `=1++"5"` -> 6.
    #[test]
    fn test_inner_unary_plus_on_text_still_errors_in_arithmetic() {
        let wb =
            create_workbook().with_cell("Sheet1", 1, 1, LiteralValue::Text("2014F".to_string()));

        match evaluate_formula("=1++\"hello\"", &wb).unwrap() {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Value),
            other => panic!("expected #VALUE! got {other:?}"),
        }
        match evaluate_formula("=1++A1", &wb).unwrap() {
            LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Value),
            other => panic!("expected #VALUE! got {other:?}"),
        }
        assert_eq!(
            evaluate_formula("=1++\"5\"", &wb).unwrap(),
            LiteralValue::Number(6.0),
        );
    }

    /// Unary `+` applied to an array operates element-wise as pass-through.
    /// `=+{"a","b","c"}` returns an array of text, not an error.
    #[test]
    fn test_unary_plus_array_passthrough() {
        let wb = create_workbook();

        match evaluate_formula("=+{\"a\",\"b\",\"c\"}", &wb).unwrap() {
            LiteralValue::Array(rows) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    rows[0],
                    vec![
                        LiteralValue::Text("a".to_string()),
                        LiteralValue::Text("b".to_string()),
                        LiteralValue::Text("c".to_string()),
                    ]
                );
            }
            other => panic!("expected array, got {other:?}"),
        }

        match evaluate_formula("=+{1,2,3}", &wb).unwrap() {
            LiteralValue::Array(rows) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    rows[0],
                    vec![
                        LiteralValue::Number(1.0),
                        LiteralValue::Number(2.0),
                        LiteralValue::Number(3.0),
                    ]
                );
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    /// Original bug-report scenario: leading `=+SheetRef!Cell` on a text
    /// label must pass through, not become #VALUE!.
    #[test]
    fn test_unary_plus_on_cross_sheet_text_reference() {
        let wb = TestWorkbook::new()
            .with_function(Arc::new(crate::builtins::math::SumFn))
            .with_cell("SheetA", 1, 1, LiteralValue::Text("2014F".to_string()));

        let mut parser = Parser::new("=+SheetA!A1").unwrap();
        let ast = parser.parse().unwrap();
        let interp = wb.interpreter();
        let v = interp.evaluate_ast(&ast).unwrap().into_literal();
        assert_eq!(v, LiteralValue::Text("2014F".to_string()));
    }

    #[test]
    fn test_value_coercion() {
        let wb = create_workbook();
        // Boolean to number coercion
        assert_eq!(
            evaluate_formula("=TRUE+1", &wb).unwrap(),
            LiteralValue::Number(2.0)
        );
        assert_eq!(
            evaluate_formula("=FALSE+1", &wb).unwrap(),
            LiteralValue::Number(1.0)
        );

        // Text to number coercion
        assert_eq!(
            evaluate_formula("=\"5\"+2", &wb).unwrap(),
            LiteralValue::Number(7.0)
        );

        // Number to boolean coercion in logical contexts
        assert_eq!(
            evaluate_formula("=IF(1, \"Yes\", \"No\")", &wb).unwrap(),
            LiteralValue::Text("Yes".to_string())
        );
        assert_eq!(
            evaluate_formula("=IF(0, \"Yes\", \"No\")", &wb).unwrap(),
            LiteralValue::Text("No".to_string())
        );
    }

    #[test]
    fn test_string_concatenation() {
        let wb = create_workbook();
        // String concatenation
        assert_eq!(
            evaluate_formula("=\"Hello\"&\" \"&\"World\"", &wb).unwrap(),
            LiteralValue::Text("Hello World".to_string())
        );

        // Number to string coercion in concatenation
        assert_eq!(
            evaluate_formula("=\"LiteralValue: \"&123", &wb).unwrap(),
            LiteralValue::Text("LiteralValue: 123".to_string())
        );

        // Boolean to string coercion in concatenation
        assert_eq!(
            evaluate_formula("=\"Is true: \"&TRUE", &wb).unwrap(),
            LiteralValue::Text("Is true: TRUE".to_string())
        );

        // Numbers are written with 15 significant digits, as in Excel
        assert_eq!(
            evaluate_formula("=\"Total: \"&(0.1+0.2)", &wb).unwrap(),
            LiteralValue::Text("Total: 0.3".to_string())
        );
        assert_eq!(
            evaluate_formula("=\"Avg \"&(10/3)", &wb).unwrap(),
            LiteralValue::Text("Avg 3.33333333333333".to_string())
        );
        assert_eq!(
            evaluate_formula("=TEXTJOIN(\",\",TRUE,0.1+0.2,1)", &wb).unwrap(),
            LiteralValue::Text("0.3,1".to_string())
        );
        assert_eq!(
            evaluate_formula("=LEN(0.1+0.2)", &wb).unwrap(),
            LiteralValue::Int(3)
        );
    }

    #[test]
    fn test_comparisons() {
        let wb = create_workbook();
        // Equal and not equal
        assert_eq!(
            evaluate_formula("=1=1", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=1<>1", &wb).unwrap(),
            LiteralValue::Boolean(false)
        );
        assert_eq!(
            evaluate_formula("=1=2", &wb).unwrap(),
            LiteralValue::Boolean(false)
        );
        assert_eq!(
            evaluate_formula("=1<>2", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );

        // Greater than, less than
        assert_eq!(
            evaluate_formula("=2>1", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=1<2", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=1>2", &wb).unwrap(),
            LiteralValue::Boolean(false)
        );
        assert_eq!(
            evaluate_formula("=2<1", &wb).unwrap(),
            LiteralValue::Boolean(false)
        );

        // Greater than or equal, less than or equal
        assert_eq!(
            evaluate_formula("=2>=1", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=1<=2", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=1>=1", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=1<=1", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );

        // Text comparisons
        assert_eq!(
            evaluate_formula("=\"a\"=\"a\"", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=\"a\"=\"A\"", &wb).unwrap(),
            LiteralValue::Boolean(true)
        ); // Case-insensitive
        assert_eq!(
            evaluate_formula("=\"a\"<\"b\"", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=\"b\">\"a\"", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );

        // Mixed type comparisons. Excel ranks types (number < text < boolean)
        // and never coerces across a rank boundary; see
        // relational_operators_rank_number_text_boolean_like_excel below.
        assert_eq!(
            evaluate_formula("=\"5\"=5", &wb).unwrap(),
            LiteralValue::Boolean(false)
        ); // text never equals a number
        assert_eq!(
            evaluate_formula("=TRUE=1", &wb).unwrap(),
            LiteralValue::Boolean(false)
        ); // boolean outranks number
    }

    /// The rank applies element by element when a comparison lifts over an
    /// array literal or a range. Expected values were measured in Excel for the
    /// web; D1:D3 hold the number 1, the text "1" and TRUE.
    #[test]
    fn relational_rank_applies_element_wise_over_arrays_and_ranges() {
        use crate::engine::{Engine, EvalConfig};

        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine
            .set_cell_value("Sheet1", 1, 4, LiteralValue::Number(1.0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, 4, LiteralValue::Text("1".to_string()))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 3, 4, LiteralValue::Boolean(true))
            .unwrap();
        let cases = [
            ("=SUMPRODUCT(--({1,\"1\",TRUE}=1))", 1.0),
            ("=SUMPRODUCT(--({1,\"1\",TRUE}=\"1\"))", 1.0),
            ("=SUMPRODUCT(--({1,\"1\",TRUE}=TRUE))", 1.0),
            ("=SUMPRODUCT(--(D1:D3=1))", 1.0),
            ("=SUMPRODUCT(--(D1:D3>0))", 3.0),
            ("=SUMPRODUCT(--(D1:D3<\"a\"))", 2.0),
        ];
        for (row, (formula, _)) in cases.iter().enumerate() {
            engine
                .set_cell_formula(
                    "Sheet1",
                    row as u32 + 1,
                    10,
                    formualizer_parse::parser::parse(formula).unwrap(),
                )
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (row, (formula, expected)) in cases.iter().enumerate() {
            let actual = match engine.get_cell_value("Sheet1", row as u32 + 1, 10) {
                Some(LiteralValue::Number(n)) => n,
                Some(LiteralValue::Int(i)) => i as f64,
                other => panic!("{formula}: expected a number, got {other:?}"),
            };
            assert_eq!(actual, *expected, "{formula}");
        }
    }

    /// Excel's relational type rank, `number < text < boolean`, applied
    /// identically by all six operators.
    ///
    /// Every row was measured in Microsoft Excel for Mac 16.105.3 (`en_US`).
    /// Rows on `$Z$1` reference a never-written cell, written explicitly as
    /// `LiteralValue::Empty` because `TestWorkbook` answers `#REF!` for an
    /// absent key; that is the value the engine's resolver hands `compare` for
    /// a blank in-bounds cell.
    #[test]
    fn relational_operators_rank_number_text_boolean_like_excel() {
        let wb = create_workbook()
            // Z1: blank. Column 26, row 1.
            .with_cell("Sheet1", 1, 26, LiteralValue::Empty);

        let cases: [(&str, bool); 33] = [
            ("=TRUE<=1", false),
            ("=TRUE>=1", true),
            ("=TRUE<>1", true),
            ("=TRUE=1", false),
            ("=1<TRUE", true),
            ("=1<=TRUE", true),
            ("=TRUE>FALSE", true),
            ("=FALSE>TRUE", false),
            ("=TRUE>=FALSE", true),
            ("=\"a\"<TRUE", true),
            ("=\"Z\"<FALSE", true),
            ("=TRUE>\"z\"", true),
            ("=\"TRUE\"=TRUE", false),
            ("=\"5\"=5", false),
            ("=\"5\">4", true),
            ("=\"5\"<4", false),
            ("=$Z$1=FALSE", true),
            ("=$Z$1<TRUE", true),
            ("=$Z$1=0", true),
            ("=$Z$1=\"\"", true),
            ("=FALSE=0", false),
            ("=0<>FALSE", true),
            ("=FALSE<\"a\"", false),
            ("=TRUE<=\"a\"", false),
            ("=FALSE>0", true),
            ("=TRUE>0", true),
            ("=FALSE>1", true),
            ("=TRUE>1", true),
            ("=FALSE<0", false),
            ("=TRUE<1", false),
            ("=TRUE<0", false),
            ("=\"a\">1", true),
            ("=FALSE>\"a\"", true),
        ];

        for (formula, expected) in cases {
            assert_eq!(
                evaluate_formula(formula, &wb).unwrap(),
                LiteralValue::Boolean(expected),
                "{formula}"
            );
        }
    }

    /// Corollaries of the measured rank and blank rule, not individually
    /// measured in Excel: blank against blank, blank adopting the other operand's
    /// type, and numeric text on the remaining operators.
    #[test]
    fn relational_rank_corollaries() {
        let wb = create_workbook()
            .with_cell("Sheet1", 1, 26, LiteralValue::Empty)
            .with_cell("Sheet1", 2, 26, LiteralValue::Empty);

        let cases: [(&str, bool); 10] = [
            // Blank versus blank: equal, on every operator.
            ("=$Z$1=$Z$2", true),
            ("=$Z$1<>$Z$2", false),
            ("=$Z$1<=$Z$2", true),
            ("=$Z$1>=$Z$2", true),
            ("=$Z$1<$Z$2", false),
            // Blank adopts the other operand's type, so it is not ranked.
            ("=$Z$1<\"a\"", true),
            ("=$Z$1>TRUE", false),
            // Numeric text stays text on the remaining operators.
            ("=\"5\"<>5", true),
            ("=\"5\">=4", true),
            // Int/Int still compares numerically (no fast-path arm covers it).
            ("=2>1", true),
        ];

        for (formula, expected) in cases {
            assert_eq!(
                evaluate_formula(formula, &wb).unwrap(),
                LiteralValue::Boolean(expected),
                "{formula}"
            );
        }
    }

    /// Dates and times sit in the number class of the rank: on a sheet a date
    /// cell is its serial. Derived from the rank, not measured in Excel.
    ///
    /// Both shapes pinned here reach `compare` as `LiteralValue::Number`:
    /// `DATE()`/`TIME()` return numbers, and `TestWorkbook` ingests the
    /// `Date`/`Time`/`DateTime`/`Duration` cells in A1:A4 through the Arrow
    /// ingest, which stores a serial. So this pins the number-versus-boolean and
    /// number-versus-text rank for date-like operands a user can produce; the
    /// temporal arm of `excel_type_rank` itself is not reached by a formula.
    #[test]
    fn relational_rank_places_dates_and_times_in_the_number_class() {
        crate::builtins::load_builtins();

        // Written as a user would: DATE()/TIME() yield plain numbers here.
        let wb = create_workbook();
        let formula_cases: [(&str, bool); 9] = [
            // Previously the opposite value, from coercing TRUE/FALSE to 1/0.
            ("=DATE(2003,1,1)<TRUE", true),
            ("=DATE(2003,1,1)<=TRUE", true),
            ("=DATE(2003,1,1)>TRUE", false),
            ("=TIME(12,0,0)<FALSE", true),
            // Unchanged; regression guards for the number class.
            ("=DATE(2003,1,1)=37622", true),
            ("=DATE(2003,1,1)<37623", true),
            ("=DATE(2003,1,1)>37621", true),
            ("=TIME(12,0,0)=0.5", true),
            // Derived temporal-versus-text: rank 0 < rank 1, so a date serial
            // is below any text on every operator.
            ("=DATE(2003,1,1)<\"a\"", true),
        ];
        for (formula, expected) in formula_cases {
            assert_eq!(
                evaluate_formula(formula, &wb).unwrap(),
                LiteralValue::Boolean(expected),
                "{formula}"
            );
        }

        // Genuine temporal `LiteralValue` variants, which is what
        // `excel_type_rank`'s `_ => 0` catch-all actually classifies.
        let wb_temporal = create_workbook()
            .with_cell(
                "Sheet1",
                1,
                1,
                LiteralValue::Date(chrono::NaiveDate::from_ymd_opt(2003, 1, 1).unwrap()),
            )
            .with_cell(
                "Sheet1",
                2,
                1,
                LiteralValue::Time(chrono::NaiveTime::from_hms_opt(12, 0, 0).unwrap()),
            )
            .with_cell(
                "Sheet1",
                3,
                1,
                LiteralValue::DateTime(
                    chrono::NaiveDate::from_ymd_opt(2003, 1, 1)
                        .unwrap()
                        .and_hms_opt(12, 0, 0)
                        .unwrap(),
                ),
            )
            .with_cell(
                "Sheet1",
                4,
                1,
                LiteralValue::Duration(chrono::Duration::hours(12)),
            );
        let cell_cases: [(&str, bool); 17] = [
            // A1 = Date, A2 = Time, A3 = DateTime, A4 = Duration.
            // Temporal versus boolean: rank 0 < rank 2.
            ("=A1<TRUE", true),
            ("=A1<=TRUE", true),
            ("=A1>TRUE", false),
            ("=A1=TRUE", false),
            ("=A2<FALSE", true),
            ("=A3<TRUE", true),
            ("=A4<TRUE", true),
            // Temporal versus text: rank 0 < rank 1.
            ("=A1<\"a\"", true),
            ("=A1>\"a\"", false),
            ("=A2<\"a\"", true),
            ("=A3<\"a\"", true),
            ("=A4<\"a\"", true),
            // Same rank as a number: compared on the serial, as before.
            ("=A1=37622", true),
            ("=A1<37623", true),
            ("=A1>37621", true),
            ("=A2=0.5", true),
            ("=A4=0.5", true),
        ];
        for (formula, expected) in cell_cases {
            assert_eq!(
                evaluate_formula(formula, &wb_temporal).unwrap(),
                LiteralValue::Boolean(expected),
                "{formula}"
            );
        }
    }

    /// Numeric text is never parsed by a relational operator. The measured
    /// anchors are `"5"=5` FALSE, `"5">4` TRUE and `"5"<4` FALSE in the table
    /// above; the other literal forms here (percent, exponent, signed, zero,
    /// padded and decimal text) follow from the rank and are not individually
    /// measured.
    ///
    /// A blank against numeric text adopts the text type and becomes `""`, so
    /// `blank="0"` is FALSE and `blank<"0"` is TRUE.
    #[test]
    fn relational_operators_never_parse_numeric_text() {
        let wb = create_workbook().with_cell("Sheet1", 1, 26, LiteralValue::Empty);

        let cases: [(&str, bool); 9] = [
            ("=\"90%\"=0.9", false),
            ("=\"90%\"<1", false),
            ("=\"1e3\"=1000", false),
            ("=\"-5\"<0", false),
            ("=\"0\"=0", false),
            ("=\" 5 \"=5", false),
            ("=\"1.5\"=1.5", false),
            // Blank versus numeric text: `Empty` becomes `""`, not `0`.
            ("=$Z$1=\"0\"", false),
            ("=$Z$1<\"0\"", true),
        ];

        for (formula, expected) in cases {
            assert_eq!(
                evaluate_formula(formula, &wb).unwrap(),
                LiteralValue::Boolean(expected),
                "{formula}"
            );
        }
    }

    #[test]
    fn test_function_calls() {
        let wb = create_workbook();
        assert_eq!(
            evaluate_formula("=SUM(1,2,3)", &wb).unwrap(),
            LiteralValue::Number(6.0)
        );

        // Function with array argument
        assert_eq!(
            evaluate_formula("=SUM({1,2,3;4,5,6})", &wb).unwrap(),
            LiteralValue::Number(21.0)
        );

        // Nested function calls
        assert_eq!(
            evaluate_formula("=IF(SUM(1,2)>0, \"Positive\", \"Negative\")", &wb).unwrap(),
            LiteralValue::Text("Positive".to_string())
        );

        // Function with boolean logic
        assert_eq!(
            evaluate_formula("=AND(TRUE, TRUE)", &wb).unwrap(),
            LiteralValue::Boolean(true)
        );
        assert_eq!(
            evaluate_formula("=AND(TRUE, FALSE)", &wb).unwrap(),
            LiteralValue::Boolean(false)
        );
    }

    #[test]
    fn test_cell_references() {
        let wb = create_workbook()
            .with_cell("Sheet1", 1, 1, LiteralValue::Number(5.0))
            .with_cell("Sheet1", 1, 2, LiteralValue::Number(10.0))
            .with_cell("Sheet1", 1, 3, LiteralValue::Text("Hello".to_string()));

        // Basic cell references
        assert_eq!(
            evaluate_formula("=A1", &wb).unwrap(),
            LiteralValue::Number(5.0)
        );
        assert_eq!(
            evaluate_formula("=A1+B1", &wb).unwrap(),
            LiteralValue::Number(15.0)
        );
        assert_eq!(
            evaluate_formula("=C1&\" World\"", &wb).unwrap(),
            LiteralValue::Text("Hello World".to_string())
        );

        // Reference in function
        assert_eq!(
            evaluate_formula("=SUM(A1,B1)", &wb).unwrap(),
            LiteralValue::Number(15.0)
        );
    }

    #[test]
    fn test_range_references() {
        let wb = create_workbook()
            .with_cell("Sheet1", 1, 1, LiteralValue::Number(1.0))
            .with_cell("Sheet1", 1, 2, LiteralValue::Number(2.0))
            .with_cell("Sheet1", 2, 1, LiteralValue::Number(3.0))
            .with_cell("Sheet1", 2, 2, LiteralValue::Number(4.0));

        // Sum of range
        assert_eq!(
            evaluate_formula("=SUM(A1:B2)", &wb).unwrap(),
            LiteralValue::Number(10.0)
        );
    }

    #[test]
    fn test_named_ranges() {
        let wb = create_workbook()
            .with_named_range(
                "MyRange",
                vec![
                    vec![LiteralValue::Number(10.0), LiteralValue::Number(20.0)],
                    vec![LiteralValue::Number(30.0), LiteralValue::Number(40.0)],
                ],
            )
            .with_cell("MyRange", 1, 1, LiteralValue::Number(100.0));

        // Use named range
        assert_eq!(
            evaluate_formula("=SUM(MyRange)", &wb).unwrap(),
            LiteralValue::Number(100.0)
        );
    }

    /// A defined name used as a `:` endpoint is not resolved to its bounds yet,
    /// so the range operator must report `#N/IMPL!` rather than a misleading
    /// `#REF!` (Excel computes the bounding range in these cases).
    #[test]
    fn defined_name_range_endpoints_are_not_implemented() {
        let wb = create_workbook()
            .with_named_range("Start", vec![vec![LiteralValue::Number(1.0)]])
            .with_named_range("Total", vec![vec![LiteralValue::Number(5.0)]])
            .with_cell("Sheet1", 1, 1, LiteralValue::Number(1.0))
            .with_cell("Sheet1", 2, 1, LiteralValue::Number(2.0));
        for formula in [
            "=SUM(A1:Total)",
            "=SUM(Start:A2)",
            "=SUM(Start:Total)",
            "=A1:Total",
            "=Start:Total",
        ] {
            let kind = match evaluate_formula(formula, &wb) {
                Ok(LiteralValue::Error(e)) | Err(e) => e.kind,
                Ok(other) => panic!("{formula}: expected #N/IMPL!, got {other:?}"),
            };
            assert_eq!(kind, ExcelErrorKind::NImpl, "{formula}");
        }
        // A deleted endpoint is still Excel's `#REF!`.
        let kind = match evaluate_formula("=SUM(A1:#REF!)", &wb) {
            Ok(LiteralValue::Error(e)) | Err(e) => e.kind,
            Ok(other) => panic!("expected #REF!, got {other:?}"),
        };
        assert_eq!(kind, ExcelErrorKind::Ref);
    }

    #[test]
    fn test_array_operations() {
        let wb = create_workbook();
        // Create an array
        let result = evaluate_formula("={1,2,3;4,5,6}", &wb).unwrap();
        if let LiteralValue::Array(arr) = result {
            assert_eq!(arr.len(), 2);
            assert_eq!(arr[0].len(), 3);
            assert_eq!(arr[0][0], LiteralValue::Number(1.0));
            assert_eq!(arr[1][2], LiteralValue::Number(6.0));
        } else {
            panic!("Expected array result");
        }

        // Array arithmetic
        let result = evaluate_formula("={1,2,3}+{4,5,6}", &wb).unwrap();
        if let LiteralValue::Array(arr) = result {
            assert_eq!(arr[0][0], LiteralValue::Number(5.0));
            assert_eq!(arr[0][1], LiteralValue::Number(7.0));
            assert_eq!(arr[0][2], LiteralValue::Number(9.0));
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_complex_formulas() {
        let wb = create_workbook()
            .with_cell_a1("Sheet1", "A1", LiteralValue::Number(10.0))
            .with_cell_a1("Sheet1", "B1", LiteralValue::Number(5.0))
            .with_cell_a1("Sheet1", "C1", LiteralValue::Boolean(true));
        // Complex formula with multiple operations and functions
        assert_eq!(
            evaluate_formula("=IF(A1>B1, SUM(A1, B1)/(A1-B1), \"A1 <= B1\")", &wb).unwrap(),
            LiteralValue::Number(3.0)
        );

        // Formula with nested IF and boolean logic
        assert_eq!(
            evaluate_formula(
                "=IF(AND(A1>0, B1>0, C1), \"All positive\", \"Not all positive\")",
                &wb
            )
            .unwrap(),
            LiteralValue::Text("All positive".to_string())
        );
    }

    #[test]
    fn test_array_mismatched_dimensions() {
        let wb = create_workbook();
        // {1,2} is a 1x2 array and {3} is a 1x1 array.
        // Expected: broadcasting {3} across both columns => [[1+3, 2+3]] = [[4, 5]]
        let result = evaluate_formula("={1,2}+{3}", &wb).unwrap();
        let expected = LiteralValue::Array(vec![vec![
            LiteralValue::Number(4.0),
            LiteralValue::Number(5.0),
        ]]);
        assert_eq!(result, expected);
    }

    #[test]
    fn interpreter_broadcasts_comparisons() {
        let wb = create_workbook();
        // {1,2} = {1;2} => 2x2 booleans
        match evaluate_formula("={1,2}={1;2}", &wb).unwrap() {
            LiteralValue::Array(rows) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0].len(), 2);
                assert_eq!(rows[0][0], LiteralValue::Boolean(true));
                assert_eq!(rows[0][1], LiteralValue::Boolean(false));
                assert_eq!(rows[1][0], LiteralValue::Boolean(false));
                assert_eq!(rows[1][1], LiteralValue::Boolean(true));
            }
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn interpreter_broadcasts_per_cell_errors() {
        let wb = create_workbook();
        // {1,0} ^ {-1;0.5} => per-cell #DIV/0! where 0^-1; others numeric
        match evaluate_formula("={1,0}^{-1;0.5}", &wb).unwrap() {
            LiteralValue::Array(rows) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0].len(), 2);
                // 1^-1 = 1; 0^-1 is treated as #NUM! by current semantics
                assert_eq!(rows[0][0], LiteralValue::Number(1.0));
                match &rows[0][1] {
                    LiteralValue::Error(e) => assert_eq!(e, "#NUM!"),
                    v => panic!("expected num error, got {v:?}"),
                }
                // 1^0.5 = 1; 0^0.5 = 0
                assert_eq!(rows[1][0], LiteralValue::Number(1.0));
                assert_eq!(rows[1][1], LiteralValue::Number(0.0));
            }
            v => panic!("unexpected {v:?}"),
        }
    }

    #[test]
    fn test_unary_operator_on_array() {
        let wb = create_workbook();
        let result = evaluate_formula("=-({1,-2,3})", &wb).unwrap();
        let expected = LiteralValue::Array(vec![vec![
            LiteralValue::Number(-1.0),
            LiteralValue::Number(2.0),
            LiteralValue::Number(-3.0),
        ]]);
        assert_eq!(result, expected);
    }

    #[test]
    fn test_percentage_operator_on_array() {
        let wb = create_workbook();
        let result = evaluate_formula("=({50,100}%)", &wb).unwrap();
        let expected = LiteralValue::Array(vec![vec![
            LiteralValue::Number(0.5),
            LiteralValue::Number(1.0),
        ]]);
        assert_eq!(result, expected);
    }

    #[test]
    fn test_exponentiation_error() {
        let wb = create_workbook();
        // Negative base with fractional exponent should yield a #NUM! error.
        if let LiteralValue::Error(ref e) = evaluate_formula("=(-4)^(0.5)", &wb).unwrap() {
            assert_eq!(e, "#NUM!");
        } else {
            panic!("Expected error result");
        }
    }

    #[test]
    fn test_zero_power_zero() {
        let wb = create_workbook();
        for formula in ["=0^0", "=POWER(0,0)"] {
            let result = evaluate_formula(formula, &wb).unwrap();
            assert!(
                matches!(result, LiteralValue::Error(e) if e == "#NUM!"),
                "{formula}"
            );
        }
    }

    #[test]
    fn test_division_array_scalar() {
        let wb = create_workbook();
        let result = evaluate_formula("={10,20}/10", &wb).unwrap();
        let expected = LiteralValue::Array(vec![vec![
            LiteralValue::Number(1.0),
            LiteralValue::Number(2.0),
        ]]);
        assert_eq!(result, expected);
    }

    #[test]
    fn test_division_scalar_array() {
        let wb = create_workbook();
        let result = evaluate_formula("=10/{2,0}", &wb).unwrap();
        if let LiteralValue::Array(arr) = result {
            assert_eq!(arr.len(), 1);
            assert_eq!(arr[0].len(), 2);
            assert_eq!(arr[0][0], LiteralValue::Number(5.0));
            if let LiteralValue::Error(ref e) = arr[0][1] {
                assert_eq!(e, "#DIV/0!");
            } else {
                panic!("Expected #DIV/0! error");
            }
        } else {
            panic!("Expected an array result");
        }
    }

    #[test]
    fn test_error_propagation_in_array() {
        let wb = create_workbook();
        let result = evaluate_formula("={\"abc\",5}+1", &wb).unwrap();
        if let LiteralValue::Array(arr) = result {
            assert_eq!(arr.len(), 1);
            assert_eq!(arr[0].len(), 2);
            if let LiteralValue::Error(ref e) = arr[0][0] {
                assert_eq!(e, "#VALUE!");
            } else {
                panic!("Expected error for non-coercible text");
            }
            assert_eq!(arr[0][1], LiteralValue::Number(6.0));
        } else {
            panic!("Expected an array result");
        }
    }

    #[test]
    fn test_invalid_reference() {
        let wb = create_workbook();
        let result = evaluate_formula("=Z999", &wb).unwrap();
        if let LiteralValue::Error(ref e) = result {
            assert_eq!(e, "#REF!");
        } else {
            panic!("Expected error for invalid cell reference");
        }
    }

    #[test]
    fn test_sum_function_argument_count() {
        let wb = create_workbook();
        // SUM() with no arguments returns 0 (Excel behavior)
        let result = evaluate_formula("=SUM()", &wb).unwrap();
        assert_eq!(result, LiteralValue::Number(0.0));
    }

    #[test]
    fn test_if_function_argument_count() {
        let wb = create_workbook();
        // IF expects at most 3 arguments.
        let result = evaluate_formula("=IF(TRUE,1,2,3,4)", &wb).unwrap();
        if let LiteralValue::Error(ref e) = result {
            // expected should mention "at most 3"
            assert!(
                e.message()
                    .unwrap()
                    .contains("expects 2 or 3 arguments, got 5")
            );
        } else {
            panic!("Expected wrong argument count error for IF");
        }
    }

    #[test]
    #[ignore]
    fn test_named_range_not_found() {
        let wb = create_workbook();
        let result = evaluate_formula("=SUM(NonExistentNamedRange)", &wb).unwrap();
        if let LiteralValue::Error(ref e) = result {
            assert_eq!(e, "#NAME?");
        } else {
            panic!("Expected error for non-existent named range");
        }
    }

    #[test]
    fn test_incompatible_types() {
        let wb = create_workbook();
        // Subtracting a number from a text string (not using concatenation) should yield #VALUE!
        let result = evaluate_formula("=\"text\"-1", &wb).unwrap();
        if let LiteralValue::Error(ref e) = result {
            assert_eq!(e, "#VALUE!");
        } else {
            panic!("Expected #VALUE! error for incompatible types");
        }
    }

    #[test]
    fn test_mixed_precedence_concatenation() {
        let wb = create_workbook();
        // Concatenation (&) has lower precedence than addition.
        // So "=\"A\"&1+2" should evaluate as "A" & (1+2) => "A3"
        let result = evaluate_formula("=\"A\"&1+2", &wb).unwrap();
        assert_eq!(result, LiteralValue::Text("A3".to_string()));
    }

    #[test]
    fn test_binary_ops_with_int_and_number() {
        fn unwrap_1x1(value: LiteralValue) -> LiteralValue {
            match value {
                LiteralValue::Array(arr) => {
                    if arr.len() == 1 && arr[0].len() == 1 {
                        arr[0][0].clone()
                    } else {
                        panic!("Expected 1x1 array result");
                    }
                }
                other => other,
            }
        }

        let wb = create_workbook();

        let v = unwrap_1x1(evaluate_formula("={1}+{2.5}", &wb).unwrap());
        assert_eq!(v, LiteralValue::Number(3.5));

        // Test Number + Int
        let v = unwrap_1x1(evaluate_formula("={2.5}+{1}", &wb).unwrap());
        assert_eq!(v, LiteralValue::Number(3.5));

        // Test Int - Number
        let v = unwrap_1x1(evaluate_formula("={5}-{2.5}", &wb).unwrap());
        assert_eq!(v, LiteralValue::Number(2.5));

        // Test Int * Number
        let v = unwrap_1x1(evaluate_formula("={3}*{1.5}", &wb).unwrap());
        assert_eq!(v, LiteralValue::Number(4.5));

        // Test Int / Number
        let v = unwrap_1x1(evaluate_formula("={6}/{2.5}", &wb).unwrap());
        assert_eq!(v, LiteralValue::Number(2.4));

        // Test Int ^ Number
        let v = unwrap_1x1(evaluate_formula("={2}^{2.5}", &wb).unwrap());
        if let LiteralValue::Number(n) = v {
            // Due to floating point precision issues, we compare with an epsilon
            assert!((n - 5.65685424949238).abs() < 0.000000001);
        } else {
            panic!("Expected numeric result");
        }
    }

    /// Binary operators take the left operand's error first, even when the
    /// right operand fails to evaluate (an undefined name), while preserving
    /// the original `Err` channel when the left operand succeeds.
    #[test]
    fn binary_operator_left_error_precedes_right_evaluation_failure() {
        let wb = create_workbook();
        for (formula, expected) in [
            ("=#N/A=Undefined", ExcelErrorKind::Na),
            ("=#DIV/0!+Undefined", ExcelErrorKind::Div),
            ("=#VALUE!&Undefined", ExcelErrorKind::Value),
            ("=1/0*Undefined", ExcelErrorKind::Div),
            ("=#N/A=#DIV/0!", ExcelErrorKind::Na),
        ] {
            match evaluate_formula(formula, &wb) {
                Ok(LiteralValue::Error(e)) => assert_eq!(e.kind, expected, "{formula}"),
                other => panic!("expected Ok(Error({expected:?})) for {formula}, got {other:?}"),
            }
        }
        // Controls: when the left operand fails, or when the left succeeds and
        // the right fails, the interpreter preserves the `Err` channel.
        for (formula, expected) in [
            ("=Undefined=#N/A", ExcelErrorKind::Name),
            ("=1+Undefined", ExcelErrorKind::Name),
        ] {
            match evaluate_formula(formula, &wb) {
                Err(e) => assert_eq!(e.kind, expected, "{formula}"),
                other => panic!("expected Err({expected:?}) for {formula}, got {other:?}"),
            }
        }
    }

    #[test]
    fn binary_operator_does_not_swallow_right_cancellation_fault() {
        #[derive(Debug)]
        struct CancelFn;
        impl crate::function::Function for CancelFn {
            fn caps(&self) -> crate::function::FnCaps {
                crate::function::FnCaps::PURE
            }
            fn name(&self) -> &'static str {
                "TEST_CANCEL_FAULT"
            }
            fn eval<'a, 'b, 'c>(
                &self,
                _args: &'c [crate::traits::ArgumentHandle<'a, 'b>],
                _ctx: &dyn crate::traits::FunctionContext<'b>,
            ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
                Err(ExcelError::new(ExcelErrorKind::Cancelled))
            }
        }

        let wb = create_workbook().with_function(std::sync::Arc::new(CancelFn));
        match evaluate_formula("=#N/A=TEST_CANCEL_FAULT()", &wb) {
            Err(e) => assert_eq!(e.kind, ExcelErrorKind::Cancelled),
            other => panic!("expected Err(Cancelled), got {other:?}"),
        }
    }
}
