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

impl Interpreter<'_> {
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
