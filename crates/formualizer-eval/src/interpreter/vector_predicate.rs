//! Exact elementwise verdicts shared by rank selection and SUMPRODUCT.
use super::*;
use crate::builtins::lookup::lookup_utils::PreparedLookupMatcher;
use crate::engine::{lookup_index_cache::LookupAxis, range_view::RangeView};
use arrow_array::BooleanArray;
use arrow_buffer::BooleanBufferBuilder;
use std::ops::ControlFlow;
use std::sync::Arc;

#[derive(Clone, Copy)]
pub(crate) enum VectorPredicate<'p> {
    Compare(BinaryOperator, &'p LiteralValue),
    Member(&'p [String]),
}

impl<'a> Interpreter<'a> {
    /// An open axis can be trimmed to the used extent by the range resolver.
    /// That extent cannot prove shape parity with an array expression.
    pub(super) fn finite_vector_view(
        &self,
        ds: &DataStore,
        id: AstNodeId,
    ) -> Option<RangeView<'a>> {
        let AstNodeData::Reference { ref_type, .. } = ds.get_node(id)? else {
            return None;
        };
        let CompactRefType::Range {
            start_row,
            end_row,
            start_col,
            end_col,
            ..
        } = ds.compact_ref(*ref_type)
        else {
            return None;
        };
        if *start_row == 0 || *start_col == 0 || *end_row == u32::MAX || *end_col == u32::MAX {
            return None;
        }
        self.resolve_arena_argument_range(id, ds)?.ok()
    }

    /// Predicates can be inspected before another operand causes fallback.
    /// Only evaluate a scalar leaf or a pure, eager builtin of scalar leaves,
    /// so the ordinary walk may safely evaluate it again.
    pub(super) fn vector_comparison_operand(
        &self,
        ds: &DataStore,
        reg: &SheetRegistry,
        id: AstNodeId,
    ) -> Option<Result<LiteralValue, ExcelError>> {
        use crate::args::ShapeKind;
        use crate::function::FnCaps;
        use crate::traits::CalcValue;

        // A comparison against e.g. (B1 * 12 - 1) is still scalar. Validate
        // the expression before evaluating it so a fallback cannot replay
        // volatile calls, arrays, user code or reference-producing operators.
        fn scalar_operand(ds: &DataStore, id: AstNodeId, depth: usize) -> bool {
            if depth == 0 {
                return false;
            }
            use BinaryOperator::*;
            match ds.get_node(id) {
                Some(AstNodeData::Literal(_)) => true,
                Some(AstNodeData::Reference { ref_type, .. }) => {
                    matches!(ds.compact_ref(*ref_type), CompactRefType::Cell { .. })
                }
                Some(AstNodeData::UnaryOp {
                    operator: UnaryOperator::Minus,
                    expr_id,
                }) => scalar_operand(ds, *expr_id, depth - 1),
                Some(AstNodeData::BinaryOp {
                    operator: Add | Subtract | Multiply | Divide | Power,
                    left_id,
                    right_id,
                }) => {
                    scalar_operand(ds, *left_id, depth - 1)
                        && scalar_operand(ds, *right_id, depth - 1)
                }
                _ => false,
            }
        }
        if let AstNodeData::Function { name_id, .. } = ds.get_node(id)? {
            // A fallback must not charge the call's work budget twice.
            if self.context.cancellation_token().is_some() {
                return None;
            }
            let functions = self.resolved_functions?;
            let caps = functions.pure_builtin_capabilities(*name_id)?;
            if caps.intersects(
                FnCaps::VOLATILE
                    | FnCaps::DYNAMIC_DEPENDENCY
                    | FnCaps::LOCAL_ENVIRONMENT
                    | FnCaps::RETURNS_REFERENCE
                    | FnCaps::MAY_SPILL
                    | FnCaps::SHORT_CIRCUIT,
            ) {
                return None;
            }
            let function = functions.get(*name_id)?;
            let args = ds.get_args(id)?;
            let schema = function.arg_schema();
            if args.is_empty()
                || !(function.min_args()..=schema.len()).contains(&args.len())
                || !args.iter().zip(schema).all(|(&arg, spec)| {
                    spec.shape == ShapeKind::Scalar && !spec.by_ref && scalar_operand(ds, arg, 8)
                })
            {
                return None;
            }
        } else if !scalar_operand(ds, id, 8) {
            return None;
        }
        let value = match self.evaluate_arena_ast_inner(id, ds, reg) {
            Ok(CalcValue::Scalar(v) | CalcValue::AnnotatedScalar(v, _)) => v,
            Err(e) => return Some(Err(e)),
            _ => return None,
        };
        match value {
            LiteralValue::Array(_) | LiteralValue::Pending => None,
            _ => Some(Ok(value)),
        }
    }

    pub(super) fn vector_mask(
        &self,
        view: &RangeView<'_>,
        axis: LookupAxis,
        predicate: VectorPredicate<'_>,
    ) -> Option<Arc<BooleanArray>> {
        let token = self.context.cancellation_token();
        let date_system = self.context.date_system();
        let mut build = || {
            let (rows, cols) = view.dims();
            let len = match axis {
                LookupAxis::ColumnInView(_) => rows,
                LookupAxis::RowInView(_) => cols,
            };
            let mut mask = BooleanBufferBuilder::new(len);
            view.visit_axis_values(axis, &mut |pos, cell| {
                if matches!(
                    cell,
                    LiteralValue::Error(_) | LiteralValue::Array(_) | LiteralValue::Pending
                ) || (pos % 256 == 0 && token.as_ref().is_some_and(|t| t.is_cancelled()))
                {
                    return ControlFlow::Break(());
                }
                let verdict = match predicate {
                    VectorPredicate::Compare(op, rhs) => self.compare_scalar(op, &cell, rhs),
                    VectorPredicate::Member(candidates) => match cell {
                        LiteralValue::Text(_) => {
                            let matcher = PreparedLookupMatcher::new(&cell, true, date_system);
                            candidates
                                .iter()
                                .any(|text| matcher.matches_folded_text(text))
                        }
                        LiteralValue::Empty | LiteralValue::Number(_) | LiteralValue::Int(_) => {
                            false
                        }
                        _ => return ControlFlow::Break(()),
                    },
                };
                mask.append(verdict);
                ControlFlow::Continue(())
            })
            .ok()?;
            (mask.len() == len).then(|| Arc::new(BooleanArray::new(mask.finish(), None)))
        };
        if axis == LookupAxis::ColumnInView(0) && token.is_none() {
            self.arena_cells?
                .cached_vector_mask(view, predicate, &mut build)
        } else {
            build()
        }
    }
}
