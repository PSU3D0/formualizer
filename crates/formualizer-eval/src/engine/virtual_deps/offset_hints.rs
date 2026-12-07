//! Extra first-plan ordering hints from numeric fixed-array selectors in
//! imported workbooks. Only scalar OFFSET calls are inspected, independently
//! of an enclosing condition. No other expression is evaluated here.
use super::*;
use crate::engine::arena::{SheetKey, StringId};
use crate::engine::graph::authority_host::relocate_compact_ref;
use formualizer_parse::parser::{BinaryOperator, UnaryOperator};

#[derive(Clone, Copy)]
struct Displacement {
    cell: Option<CompactRefType>,
    add: f64,
}

struct Offset {
    function: StringId,
    base: CompactRefType,
    rows: Displacement,
    cols: Displacement,
}

#[derive(Default)]
pub(super) struct OffsetHints(FxHashMap<AstNodeId, Vec<Offset>>);

fn cell(store: &DataStore, node: AstNodeId) -> Option<CompactRefType> {
    let AstNodeData::Reference { ref_type, .. } = store.get_node(node)? else {
        return None;
    };
    let reference = *store.compact_ref(*ref_type);
    matches!(reference, CompactRefType::Cell { .. }).then_some(reference)
}

fn literal(store: &DataStore, node: AstNodeId) -> Option<f64> {
    let AstNodeData::Literal(v) = store.get_node(node)? else {
        return None;
    };
    match store.retrieve_value(*v) {
        LiteralValue::Number(n) if n.is_finite() => Some(n),
        LiteralValue::Int(n) => Some(n as f64),
        _ => None,
    }
}

fn displacement(store: &DataStore, id: AstNodeId) -> Option<Displacement> {
    if let Some(n) = literal(store, id) {
        return Some(Displacement { cell: None, add: n });
    }
    let (input, add) = match store.get_node(id)? {
        AstNodeData::BinaryOp {
            operator,
            left_id,
            right_id,
        } => {
            let n = literal(store, *right_id)?;
            (
                *left_id,
                match operator {
                    BinaryOperator::Add => n,
                    BinaryOperator::Subtract => -n,
                    _ => return None,
                },
            )
        }
        _ => (id, 0.0),
    };
    Some(Displacement {
        cell: Some(cell(store, input)?),
        add,
    })
}

impl OffsetHints {
    pub(super) fn build<R: EvaluationContext>(
        engine: &Engine<R>,
        candidates: &[VertexId],
        functions: &ResolvedFunctions,
    ) -> Self {
        let graph = &engine.graph;
        let store = graph.data_store();
        let mut templates = FxHashSet::default();
        let mut offsets = FxHashMap::default();
        let mut seen = FxHashSet::default();
        let mut stack = Vec::new();
        for &reader in candidates {
            if !graph.is_dynamic(reader) || graph.authority_host().observed(reader).is_some() {
                continue;
            }
            let Some(view) = graph.formula_view(reader) else {
                continue;
            };
            if !templates.insert(view.template) {
                continue;
            }
            seen.clear();
            stack.push(view.template);
            while let Some(node) = stack.pop() {
                if !seen.insert(node) {
                    continue;
                }
                match store.get_node(node) {
                    Some(AstNodeData::Function { name_id, .. }) => {
                        if functions.pure_builtin_capabilities(*name_id).is_none() {
                            continue;
                        }
                        let Some(args) = store.get_args(node) else {
                            continue;
                        };
                        stack.extend_from_slice(args);
                        if store
                            .resolve_ast_string(*name_id)
                            .eq_ignore_ascii_case("OFFSET")
                            && let &[base, rows, cols] = args
                            && let Some(base) = cell(store, base)
                            && let Some(rows) = displacement(store, rows)
                            && let Some(cols) = displacement(store, cols)
                            && (rows.cell.is_some() || cols.cell.is_some())
                        {
                            offsets
                                .entry(view.template)
                                .or_insert_with(Vec::new)
                                .push(Offset {
                                    function: *name_id,
                                    base,
                                    rows,
                                    cols,
                                });
                        }
                    }
                    Some(AstNodeData::UnaryOp { operator, expr_id })
                        if *operator != UnaryOperator::Spill =>
                    {
                        stack.push(*expr_id)
                    }
                    Some(AstNodeData::BinaryOp {
                        left_id, right_id, ..
                    }) => stack.extend([*left_id, *right_id]),
                    _ => {}
                }
            }
        }
        Self(offsets)
    }

    pub(super) fn extra<R: EvaluationContext>(
        &self,
        engine: &Engine<R>,
        reader: VertexId,
        functions: &ResolvedFunctions,
        baseline: &[VertexId],
    ) -> Vec<VertexId> {
        if self.0.is_empty() {
            return Vec::new();
        }
        let graph = &engine.graph;
        let Some(view) = graph.formula_view(reader) else {
            return Vec::new();
        };
        let Some(offsets) = self.0.get(&view.template) else {
            return Vec::new();
        };
        let locate = |r: &CompactRefType| -> Option<(crate::SheetId, u32, u32)> {
            let CompactRefType::Cell {
                sheet, row, col, ..
            } = relocate_compact_ref(r, view.row_delta, view.col_delta)?
            else {
                return None;
            };
            let sheet = match sheet {
                None => graph.get_vertex_sheet_id(reader),
                Some(SheetKey::Id(s)) => s,
                Some(SheetKey::Name(s)) => {
                    graph.sheet_id(graph.data_store().resolve_ast_string(s))?
                }
            };
            Some((sheet, row, col))
        };
        let shift = |d: Displacement| -> Option<f64> {
            let Some(reference) = d.cell else {
                return Some(d.add.trunc());
            };
            let address = locate(&reference)?;
            let &saved = engine.source_probe_hints.get(&address)?;
            let (sheet, row, col) = address;
            let cell =
                graph.make_cell_ref_internal(sheet, row.checked_sub(1)?, col.checked_sub(1)?);
            let v = graph.get_vertex_id_for_address(&cell)?;
            if !graph.is_dirty(v) || !graph.fixed_single_arrays.contains(&v) {
                return None;
            }
            Some((saved + d.add).trunc())
        };
        let mut extra = Vec::new();
        for offset in offsets {
            if functions
                .pure_builtin_capabilities(offset.function)
                .is_none()
            {
                continue;
            }
            let (Some(dr), Some(dc)) = (shift(offset.rows), shift(offset.cols)) else {
                continue;
            };
            let Some((sheet, r, c)) = locate(&offset.base) else {
                continue;
            };
            let (r, c) = (r as f64 + dr, c as f64 + dc);
            if !(1.0..=1_048_576.).contains(&r) || !(1.0..=16_384.).contains(&c) {
                continue;
            }
            let target = graph.make_cell_ref_internal(sheet, r as u32 - 1, c as u32 - 1);
            if let Some(v) = graph.get_vertex_id_for_address(&target)
                && v != reader
                && graph.vertex_has_formula(v)
                && graph.is_dirty(v)
                && baseline.binary_search(&v).is_err()
            {
                extra.push(v);
            }
        }
        extra.sort_unstable();
        extra.dedup();
        extra
    }
}
