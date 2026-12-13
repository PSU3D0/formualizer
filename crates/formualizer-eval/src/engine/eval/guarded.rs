//! Scalar members of an immutable layer may share their guard plan and input
//! classifications even when OFFSET in another branch requires per-cell reads.
use super::*;
use crate::engine::arena::{AstNodeData, AstNodeId, CompactRefType, DataStore, SheetKey, ValueRef};
use crate::engine::graph::FormulaView;
use crate::engine::live_edges::ReadRect;
use crate::interpreter::{ResolvedFunctions, shift_axis_for_offset};
use formualizer_parse::BinaryOperator;

#[derive(Clone, Copy)]
struct EmptyTest {
    sheet: Option<SheetId>,
    row: u32,
    col: u32,
    row_abs: bool,
    col_abs: bool,
    equal: bool,
}

struct Plan {
    tests: smallvec::SmallVec<[EmptyTest; 3]>,
    is_or: bool,
    selected_literals: [Option<ValueRef>; 2],
}

impl Plan {
    fn new(store: &DataStore, root: AstNodeId, functions: &ResolvedFunctions) -> Option<Self> {
        let builtin = |id| {
            let AstNodeData::Function { name_id, .. } = store.get_node(id)? else {
                return None;
            };
            functions.get_for_optimized_call(*name_id, true)?;
            Some(store.resolve_ast_string(*name_id))
        };
        if builtin(root)? != "IF" {
            return None;
        }
        let [condition, yes, no] = store.get_args(root)? else {
            return None;
        };
        let literal = |id| match store.get_node(id)? {
            AstNodeData::Literal(v)
                if matches!(
                    v.value_type(),
                    crate::engine::arena::ValueType::String
                        | crate::engine::arena::ValueType::Number
                        | crate::engine::arena::ValueType::SmallInt
                        | crate::engine::arena::ValueType::LargeInt
                        | crate::engine::arena::ValueType::Boolean
                ) =>
            {
                Some(*v)
            }
            _ => None,
        };
        let selected_literals = [literal(*no), literal(*yes)];
        if selected_literals == [None, None] {
            return None;
        }
        // A single comparison is a conjunction of one. SmallVec's inline
        // capacity is only a storage choice, not a limit on AND/OR arity.
        let (is_or, args) = match store.get_node(*condition)? {
            AstNodeData::BinaryOp { .. } => (false, std::slice::from_ref(condition)),
            AstNodeData::Function { .. } => {
                let is_or = match builtin(*condition)? {
                    "OR" => true,
                    "AND" => false,
                    _ => return None,
                };
                (is_or, store.get_args(*condition)?)
            }
            _ => return None,
        };
        if args.is_empty() {
            return None;
        }
        let mut tests = smallvec::SmallVec::new();
        for &id in args {
            let AstNodeData::BinaryOp {
                operator: op @ (BinaryOperator::Equal | BinaryOperator::NotEqual),
                left_id,
                right_id,
            } = store.get_node(id)?
            else {
                return None;
            };
            let (ref_type, literal) = match (store.get_node(*left_id)?, store.get_node(*right_id)?)
            {
                (AstNodeData::Reference { ref_type, .. }, AstNodeData::Literal(v))
                | (AstNodeData::Literal(v), AstNodeData::Reference { ref_type, .. }) => {
                    (ref_type, v)
                }
                _ => return None,
            };
            if !matches!(store.retrieve_value(*literal), LiteralValue::Text(s) if s.is_empty()) {
                return None;
            }
            let CompactRefType::Cell {
                sheet,
                row,
                col,
                row_abs,
                col_abs,
            } = *store.compact_ref(*ref_type)
            else {
                return None;
            };
            let sheet = match sheet {
                None => None,
                Some(SheetKey::Id(id)) => Some(id),
                _ => return None,
            };
            if row == 0 || col == 0 {
                return None;
            }
            tests.push(EmptyTest {
                sheet,
                row,
                col,
                row_abs,
                col_abs,
                equal: *op == BinaryOperator::Equal,
            });
        }
        Some(Self {
            tests,
            is_or,
            selected_literals,
        })
    }
}

/// ASTs and provider resolution are immutable throughout an evaluation request.
/// A bounded cache keeps horizontally copied dynamic formulas reusable across
/// layers without retaining one entry per vertex in an unshared workbook.
#[derive(Default)]
pub(in crate::engine) struct GuardPlans(
    std::sync::RwLock<rustc_hash::FxHashMap<AstNodeId, Option<std::sync::Arc<Plan>>>>,
);

impl GuardPlans {
    fn lookup(
        &self,
        ds: &DataStore,
        root: AstNodeId,
        functions: &ResolvedFunctions,
    ) -> Option<std::sync::Arc<Plan>> {
        const MAX_PLANS: usize = 4096;
        let plans = self.0.read().unwrap();
        if let Some(plan) = plans.get(&root) {
            return plan.clone();
        }
        let admit = plans.len() < MAX_PLANS;
        drop(plans);
        let plan = Plan::new(ds, root, functions).map(std::sync::Arc::new);
        if admit {
            let mut plans = self.0.write().unwrap();
            if plans.len() < MAX_PLANS {
                plans.insert(root, plan.clone());
            }
        }
        plan
    }
}

type Point = (SheetId, u32, u32);

#[derive(Default)]
pub(super) struct GuardBatch {
    last: Option<(AstNodeId, Option<std::sync::Arc<Plan>>)>,
    points: [Option<(Point, bool)>; 8],
}

impl GuardBatch {
    /// The batch belongs to one worker's chunk of an immutable parallel phase.
    /// No classification survives a commit or a new recalculation request.
    pub(super) fn evaluate<R: EvaluationContext>(
        &mut self,
        engine: &Engine<R>,
        view: FormulaView,
        current_sheet: SheetId,
    ) -> Option<(LiteralValue, Vec<ReadRect>)> {
        let ds = engine.graph.data_store();
        if self
            .last
            .as_ref()
            .is_none_or(|(root, _)| *root != view.template)
        {
            self.last = Some((
                view.template,
                engine
                    .freshness
                    .guard_plans
                    .lookup(ds, view.template, &engine.resolved_functions),
            ));
        }
        let plan = self.last.as_ref()?.1.as_ref()?;
        let mut truth = !plan.is_or;
        let mut reads = Vec::with_capacity(plan.tests.len());
        for test in &plan.tests {
            let row = shift_axis_for_offset(test.row, view.row_delta, test.row_abs).ok()?;
            let col = shift_axis_for_offset(test.col, view.col_delta, test.col_abs).ok()?;
            let sheet = test.sheet.unwrap_or(current_sheet);
            let key = (sheet, row, col);
            let slot = &mut self.points[(row ^ col ^ u32::from(sheet)) as usize % 8];
            let empty = match *slot {
                Some((point, empty)) if point == key => empty,
                _ => {
                    let empty = match engine.read_bound_cell_literal(sheet, row, col)? {
                        LiteralValue::Empty => true,
                        LiteralValue::Text(text) => crate::text_collation::equal(&text, ""),
                        LiteralValue::Error(_) | LiteralValue::Array(_) | LiteralValue::Pending => {
                            return None;
                        }
                        _ => false,
                    };
                    *slot = Some((key, empty));
                    empty
                }
            };
            // AND and OR read every argument, including after a decisive value.
            reads.push((sheet, row - 1, col - 1, row - 1, col - 1));
            if (empty == test.equal) == plan.is_or {
                truth = plan.is_or
            }
        }
        let selected = plan.selected_literals[usize::from(truth)]?;
        Some((ds.retrieve_value(selected), reads))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::parse;

    #[test]
    fn guards_accept_either_operand_order_and_variadic_logical_tests() {
        crate::builtins::load_builtins();
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine
            .set_cell_value("Sheet1", 1, 2, LiteralValue::Int(0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 1, 3, LiteralValue::Text(String::new()))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 1, 4, LiteralValue::Boolean(false))
            .unwrap();
        let cases = [
            (r#"=IF(""=A1,"yes","no")"#, "yes", 1),
            (r#"=IF(B1="","yes","no")"#, "no", 1),
            (
                r#"=IF(AND(A1="",""<>B1,C1="",D1<>""),"yes","no")"#,
                "yes",
                4,
            ),
            (r#"=IF(OR(B1="",D1="",C1<>"",""=A1),"yes","no")"#, "yes", 4),
        ];
        for (i, (source, _, _)) in cases.iter().enumerate() {
            engine
                .set_cell_formula("Sheet1", 2, i as u32 + 1, parse(source).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        let sheet = engine.sheet_id("Sheet1").unwrap();
        let mut batch = GuardBatch::default();
        for (i, (source, expected, count)) in cases.iter().enumerate() {
            let col = i as u32 + 1;
            let cell = engine.graph.make_cell_ref("Sheet1", 2, col);
            let id = engine.graph.get_vertex_id_for_address(&cell).unwrap();
            let view = engine.graph.formula_view(id).unwrap();
            let (value, reads) = batch.evaluate(&engine, view, sheet).unwrap();
            assert_eq!(value, LiteralValue::Text((*expected).into()), "{source}");
            assert_eq!(reads.len(), *count, "{source}");
            assert_eq!(engine.get_cell_value("Sheet1", 2, col), Some(value));
        }
    }

    #[test]
    fn copied_guards_keep_all_points_and_defer_active_or_erroneous_branches() {
        crate::builtins::load_builtins();
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        let source = r#"=IF(OR($A1="",B$1=""),"missing",OFFSET(F1,0,0))"#;
        engine
            .set_cell_formula("Sheet1", 1, 4, parse(source).unwrap())
            .unwrap();
        engine
            .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(3.))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 2, 1, LiteralValue::Text("x".into()))
            .unwrap();
        engine.evaluate_all().unwrap();
        let sheet = engine.sheet_id("Sheet1").unwrap();
        let cell = engine.graph.make_cell_ref("Sheet1", 1, 4);
        let id = engine.graph.get_vertex_id_for_address(&cell).unwrap();
        let view = engine.graph.formula_view(id).unwrap();
        let mut batch = GuardBatch::default();
        let (value, reads) = batch.evaluate(&engine, view, sheet).unwrap();
        assert_eq!(value, LiteralValue::Text("missing".into()));
        assert_eq!(reads, [(sheet, 0, 0, 0, 0), (sheet, 0, 1, 0, 1)]);
        assert!(
            batch
                .evaluate(
                    &engine,
                    FormulaView {
                        row_delta: 1,
                        ..view
                    },
                    sheet
                )
                .is_none()
        );
        let (value, reads) = batch
            .evaluate(
                &engine,
                FormulaView {
                    row_delta: 1,
                    col_delta: 1,
                    ..view
                },
                sheet,
            )
            .unwrap();
        assert_eq!(value, LiteralValue::Text("missing".into()));
        assert_eq!(reads, [(sheet, 1, 0, 1, 0), (sheet, 0, 2, 0, 2)]);
        engine
            .set_cell_value("Sheet1", 1, 2, LiteralValue::Error(ExcelError::new_ref()))
            .unwrap();
        assert!(
            GuardBatch::default()
                .evaluate(&engine, view, sheet)
                .is_none()
        );
    }
}
