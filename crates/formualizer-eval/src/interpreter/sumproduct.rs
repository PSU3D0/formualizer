//! Multiply aligned vectors directly, including numeric comparison and exact
//! membership masks. Only the running products need intermediate storage.
use super::*;
use crate::builtins::utils;
use crate::engine::{lookup_index_cache::LookupAxis, range_view::RangeView};
use std::ops::ControlFlow;

enum Factor {
    Numeric,
    Compare(BinaryOperator, LiteralValue),
    Member(Vec<String>),
}

impl<'a> Interpreter<'a> {
    fn product_scalar(&self, ds: &DataStore, id: AstNodeId) -> bool {
        match ds.get_node(id) {
            Some(AstNodeData::Literal(_)) => true,
            Some(AstNodeData::UnaryOp {
                operator: UnaryOperator::Minus,
                expr_id,
            }) => {
                matches!(ds.get_node(*expr_id), Some(AstNodeData::Literal(_)))
            }
            Some(AstNodeData::Reference { ref_type, .. }) => {
                matches!(ds.compact_ref(*ref_type), CompactRefType::Cell { .. })
            }
            _ => false,
        }
    }

    fn product_view(&self, ds: &DataStore, id: AstNodeId) -> Option<RangeView<'a>> {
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

    fn product_factor(
        &self,
        ds: &DataStore,
        reg: &SheetRegistry,
        id: AstNodeId,
    ) -> Option<(RangeView<'a>, Factor)> {
        if let Some(view) = self.product_view(ds, id) {
            return Some((view, Factor::Numeric));
        }
        let minus_arg = |id| match ds.get_node(id)? {
            AstNodeData::UnaryOp {
                operator: UnaryOperator::Minus,
                expr_id,
            } => Some(*expr_id),
            _ => None,
        };
        let mask = minus_arg(minus_arg(id)?)?;
        if let Some(AstNodeData::BinaryOp {
            operator,
            left_id,
            right_id,
        }) = ds.get_node(mask)
        {
            if !matches!(
                operator,
                BinaryOperator::Equal
                    | BinaryOperator::NotEqual
                    | BinaryOperator::Less
                    | BinaryOperator::LessEqual
                    | BinaryOperator::Greater
                    | BinaryOperator::GreaterEqual
            ) {
                return None;
            }
            // Restrict speculative evaluation to side-effect-free scalar syntax.
            if !self.product_scalar(ds, *right_id)
                && !["MONTH", "YEAR", "EOMONTH"].iter().any(|name| {
                    self.builtin_args(ds, *right_id, name).is_some_and(|args| {
                        args.len() == (if *name == "EOMONTH" { 2 } else { 1 })
                            && args.iter().all(|arg| self.product_scalar(ds, *arg))
                    })
                })
            {
                return None;
            }
            let view = self.product_view(ds, *left_id)?;
            let value = self
                .evaluate_arena_ast_inner(*right_id, ds, reg)
                .ok()?
                .into_literal();
            if matches!(value, LiteralValue::Array(_) | LiteralValue::Error(_)) {
                return None;
            }
            return Some((view, Factor::Compare(*operator, value)));
        }
        let [lookup] = self.builtin_args(ds, mask, "ISNUMBER")? else {
            return None;
        };
        let [needles, table, mode] = self.builtin_args(ds, *lookup, "MATCH")? else {
            return None;
        };
        if !matches!(
            self.arena_literal(ds, *mode)?,
            LiteralValue::Int(0) | LiteralValue::Number(0.0)
        ) {
            return None;
        }
        let (rows, cols, elems) = ds.get_array_elems(*table)?;
        if (rows != 1 && cols != 1)
            || !(1..=16).contains(&elems.len())
            || utils::materialized_shape_too_large(
                (rows as usize, cols as usize),
                self.context.materialized_array_cells(),
            )
            .is_some()
        {
            return None;
        }
        let mut candidates = Vec::with_capacity(elems.len());
        for &elem in elems {
            let value = self.arena_literal(ds, elem)?;
            // Literal text survives conversion to an Arrow lookup table unchanged.
            let LiteralValue::Text(text) = value else {
                return None;
            };
            candidates.push(crate::text_collation::narrow_key(&text));
        }
        Some((self.product_view(ds, *needles)?, Factor::Member(candidates)))
    }

    pub(super) fn vector_sumproduct(
        &self,
        args: &[AstNodeId],
        ds: &DataStore,
        reg: &SheetRegistry,
    ) -> Option<LiteralValue> {
        self.arena_cells?;
        if self.diagnostics.is_some()
            || self.parameter_bindings.is_some()
            || !self.local_env.is_empty()
            || self.context.cancellation_token().is_some()
            || !args
                .iter()
                .any(|id| matches!(ds.get_node(*id), Some(AstNodeData::UnaryOp { .. })))
        {
            return None;
        }
        let mut factors = Vec::with_capacity(args.len());
        for &id in args {
            factors.push(self.product_factor(ds, reg, id)?);
        }
        let dims = factors.first()?.0.dims();
        let axis = match dims {
            (_, 1) => LookupAxis::ColumnInView(0),
            (1, _) => LookupAxis::RowInView(0),
            _ => return None,
        };
        let len = dims.0.max(dims.1);
        if !(32..=32_768).contains(&len)
            || utils::materialized_shape_too_large(dims, self.context.materialized_array_cells())
                .is_some()
            || factors.iter().any(|(view, _)| view.dims() != dims)
            // A lifted exact MATCH produces one result per input. Without a
            // dense factor, SUMPRODUCT folds its uniform tail by multiplicity.
            || !factors.iter().any(|(view, factor)| {
                matches!(factor, Factor::Member(_)) || !view.has_uniform_tail()
            })
        {
            return None;
        }
        let mut products = vec![1.0; len];
        for (view, factor) in factors {
            if let Factor::Member(candidates) = &factor {
                let mask = self.vector_mask(&view, axis, VectorPredicate::Member(candidates))?;
                for (product, pass) in products.iter_mut().zip(mask.values().iter()) {
                    *product *= f64::from(pass);
                }
                continue;
            }
            // Let the ordinary row-major evaluation select the first error.
            let mut failed = false;
            view.visit_axis_values(axis, &mut |pos, cell| {
                if matches!(
                    cell,
                    LiteralValue::Error(_) | LiteralValue::Array(_) | LiteralValue::Pending
                ) {
                    failed = true;
                    return ControlFlow::Break(());
                }
                products[pos] *= match &factor {
                    Factor::Numeric => match cell {
                        LiteralValue::Text(_) | LiteralValue::Boolean(_) => 0.0,
                        _ => utils::coerce_num(&cell).unwrap_or(0.0),
                    },
                    Factor::Compare(op, rhs) => f64::from(self.compare_scalar(*op, &cell, rhs)),
                    Factor::Member(_) => unreachable!("handled with the membership mask"),
                };
                ControlFlow::Continue(())
            })
            .ok()?;
            if failed {
                return None;
            }
        }
        Some(utils::aggregate_result(
            products.into_iter().fold(0.0, |sum, v| sum + v),
        ))
    }
}
