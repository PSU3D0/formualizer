use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;

use crate::engine::{Engine, EvalConfig, FormulaPlaneMode};
use crate::test_workbook::TestWorkbook;

#[test]
fn integer_powers_match_excel_after_edits() {
    for mode in [
        FormulaPlaneMode::Off,
        FormulaPlaneMode::AuthoritativeExperimental,
    ] {
        let mut e = Engine::new(
            TestWorkbook::default(),
            EvalConfig::default().with_formula_plane_mode(mode),
        );
        let formulas = [(3, "=A1^B1"), (4, "=POWER(A1,B1)")];
        for (col, formula) in formulas {
            e.set_cell_formula("Sheet1", 1, col, parse(formula).unwrap())
                .unwrap();
        }
        // Raw binary64 results from Excel for Mac 16.105.3. A tolerance
        // would hide the rounding differences these cases exercise.
        for (base, n, bits) in [
            (1.03, 4, 0x3ff2_0215_86a4_f542),
            (1.03, 10, 0x3ff5_80ae_761d_77bd),
            (1.03, -4, 0x3fec_6e7c_63b6_f582),
            (-1.03, 13, 0xbff7_7f1d_3505_9102),
            (0.97, -1025, 0x42c0_78cb_9971_75df),
            (1.00000001, 4_294_967_294, 0x43cf_321e_f40f_89ed),
        ] {
            e.set_cell_value("Sheet1", 1, 1, LiteralValue::Number(base))
                .unwrap();
            e.set_cell_value("Sheet1", 1, 2, LiteralValue::Int(n))
                .unwrap();
            e.evaluate_all().unwrap();
            for (col, formula) in formulas {
                let got = e.get_cell_value("Sheet1", 1, col);
                let Some(LiteralValue::Number(value)) = got else {
                    panic!("{formula}, base={base}, n={n}, {mode:?}: {got:?}");
                };
                assert_eq!(
                    value.to_bits(),
                    bits,
                    "{formula}, base={base}, n={n}, {mode:?}"
                );
            }
        }
    }
}
