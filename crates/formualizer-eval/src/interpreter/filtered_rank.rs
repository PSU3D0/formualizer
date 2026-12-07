//! A filtered coordinate vector is monotone. SMALL/LARGE can select its rank
//! in source order without materializing the predicate, position and IF arrays.
use super::*;

struct Coordinates {
    first: i64,
    length: usize,
    horizontal: bool,
}

struct RankPredicate<'a> {
    view: crate::engine::range_view::RangeView<'a>,
    operator: BinaryOperator,
    operand: LiteralValue,
}

impl<'a> Interpreter<'a> {
    fn rank_reference(
        &self,
        ds: &DataStore,
        reg: &SheetRegistry,
        id: AstNodeId,
    ) -> Option<ReferenceType> {
        let AstNodeData::Reference { ref_type, .. } = ds.get_node(id)? else {
            return None;
        };
        if !matches!(
            ds.compact_ref(*ref_type),
            CompactRefType::Cell { .. } | CompactRefType::Range { .. }
        ) {
            return None;
        }
        ArgumentHandle::new_arena(id, self, ds, reg)
            .as_reference()
            .ok()
            .cloned()
    }

    fn rank_coordinates(
        &self,
        ds: &DataStore,
        reg: &SheetRegistry,
        id: AstNodeId,
    ) -> Option<Coordinates> {
        let scalar = |first| {
            Some(Coordinates {
                first,
                length: 1,
                horizontal: false,
            })
        };
        if let Some(value) = self.arena_literal(ds, id) {
            return match value {
                LiteralValue::Int(i) if i.unsigned_abs() <= u32::MAX as u64 => scalar(i),
                LiteralValue::Number(n) if n.fract() == 0.0 && n.abs() <= u32::MAX as f64 => {
                    scalar(n as i64)
                }
                _ => None,
            };
        }
        if let AstNodeData::BinaryOp {
            operator,
            left_id,
            right_id,
        } = ds.get_node(id)?
        {
            let mut left = self.rank_coordinates(ds, reg, *left_id)?;
            let right = self.rank_coordinates(ds, reg, *right_id)?;
            if right.length != 1 {
                return None;
            }
            left.first = match operator {
                BinaryOperator::Add => left.first.checked_add(right.first)?,
                BinaryOperator::Subtract => left.first.checked_sub(right.first)?,
                _ => return None,
            };
            // All admitted integer arithmetic is exact in binary64.
            if left.first.unsigned_abs() > (1 << 50) {
                return None;
            }
            return Some(left);
        }
        let (horizontal, args) = if let Some(args) = self.builtin_args(ds, id, "ROW") {
            (false, args)
        } else {
            (true, self.builtin_args(ds, id, "COLUMN")?)
        };
        let [arg] = args else { return None };
        let reference = self.rank_reference(ds, reg, *arg)?;
        let (first, last) = match reference {
            ReferenceType::Cell { row, col, .. } => {
                return scalar(i64::from(if horizontal { col } else { row }));
            }
            ReferenceType::Range {
                start_row: Some(sr),
                end_row: Some(er),
                start_col: Some(sc),
                end_col: Some(ec),
                ..
            } => {
                if horizontal {
                    (sc, ec)
                } else {
                    (sr, er)
                }
            }
            _ => return None,
        };
        Some(Coordinates {
            first: i64::from(first.min(last)),
            length: first.abs_diff(last) as usize + 1,
            horizontal,
        })
    }

    /// Array multiplication of comparison results is an elementwise
    /// conjunction. Admit only equally shaped, read-only comparison leaves.
    fn rank_predicates(
        &self,
        ds: &DataStore,
        id: AstNodeId,
        expected: (usize, usize),
        depth: usize,
        predicates: &mut smallvec::SmallVec<[RankPredicate<'a>; 4]>,
    ) -> Option<()> {
        if depth > 8 || predicates.len() == 8 {
            return None;
        }
        let AstNodeData::BinaryOp {
            operator,
            left_id,
            right_id,
        } = ds.get_node(id)?
        else {
            return None;
        };
        if *operator == BinaryOperator::Multiply {
            self.rank_predicates(ds, *left_id, expected, depth + 1, predicates)?;
            return self.rank_predicates(ds, *right_id, expected, depth + 1, predicates);
        }
        if !matches!(
            operator,
            BinaryOperator::Equal
                | BinaryOperator::NotEqual
                | BinaryOperator::Greater
                | BinaryOperator::GreaterEqual
                | BinaryOperator::Less
                | BinaryOperator::LessEqual
        ) {
            return None;
        }
        let operand = self.arena_literal(ds, *right_id)?;
        if !matches!(
            operand,
            LiteralValue::Text(_)
                | LiteralValue::Number(_)
                | LiteralValue::Int(_)
                | LiteralValue::Boolean(_)
        ) {
            return None;
        }
        let view = self.resolve_arena_argument_range(*left_id, ds)?.ok()?;
        if view.dims() != expected {
            return None;
        }
        predicates.push(RankPredicate {
            view,
            operator: *operator,
            operand,
        });
        Some(())
    }

    pub(super) fn filtered_coordinate_rank(
        &self,
        name: &str,
        args: &[AstNodeId],
        ds: &DataStore,
        reg: &SheetRegistry,
    ) -> Option<LiteralValue> {
        let [data, rank] = args else { return None };
        // Recording contexts and parameterized or lexical evaluations retain their ordinary walk.
        self.arena_cells?;
        if self.diagnostics.is_some()
            || self.parameter_bindings.is_some()
            || !self.local_env.is_empty()
            || !self.context.is_fixed_array_formula(self.current_cell()?)
        {
            return None;
        }
        let [condition, selected] = self.builtin_args(ds, *data, "IF")? else {
            return None;
        };
        let sequence = self.rank_coordinates(ds, reg, *selected)?;
        if sequence.length < 32 {
            return None;
        }
        let expected = if sequence.horizontal {
            (1, sequence.length)
        } else {
            (sequence.length, 1)
        };
        if crate::builtins::utils::materialized_shape_too_large(
            expected,
            self.context.materialized_array_cells(),
        )
        .is_some()
        {
            return None;
        }
        let mut predicates = smallvec::SmallVec::new();
        self.rank_predicates(ds, *condition, expected, 0, &mut predicates)?;
        // Only a literal or the shape of an explicit, finite reference can be probed before the data.
        if self.arena_literal(ds, *rank).is_none() {
            let shape = self
                .builtin_args(ds, *rank, "ROWS")
                .or_else(|| self.builtin_args(ds, *rank, "COLUMNS"))?;
            let [arg] = shape else { return None };
            if !matches!(
                self.rank_reference(ds, reg, *arg)?,
                ReferenceType::Range {
                    start_row: Some(_),
                    end_row: Some(_),
                    start_col: Some(_),
                    end_col: Some(_),
                    ..
                } | ReferenceType::Cell { .. }
            ) {
                return None;
            }
        }
        let rank = self
            .evaluate_arena_ast_inner(*rank, ds, reg)
            .ok()?
            .into_literal();
        let k = crate::builtins::utils::coerce_num(&rank).ok()? as i64;
        if k <= 0 {
            return None;
        }
        use crate::engine::lookup_index_cache::LookupAxis;

        let axis = if sequence.horizontal {
            LookupAxis::RowInView(0)
        } else {
            LookupAxis::ColumnInView(0)
        };
        let mut matches: Option<arrow_buffer::BooleanBuffer> = None;
        for predicate in predicates {
            let mask = self.vector_mask(
                &predicate.view,
                axis,
                VectorPredicate::Compare(predicate.operator, &predicate.operand),
            )?;
            matches = Some(match matches {
                None => mask.values().clone(),
                Some(prior) => &prior & mask.values(),
            });
        }
        let matches = matches?;
        let k = usize::try_from(k - 1).ok()?;
        let k = if name == "LARGE" {
            matches
                .count_set_bits()
                .checked_sub(1)
                .and_then(|last| last.checked_sub(k))
        } else {
            Some(k)
        };
        let pos = k.and_then(|k| matches.set_indices().nth(k));
        Some(pos.map_or_else(
            || LiteralValue::Error(ExcelError::new_num()),
            |pos| LiteralValue::Number((sequence.first + pos as i64) as f64),
        ))
    }
}
