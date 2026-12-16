//! Phantom-cycle topological sweep restructuring, primitives, and test-only rollback oracle.
//!
//! Write audit for an eligible cell-formula SCC member evaluation (Step 1):
//! - `evaluate_vertex_recorded`:
//!   - `Interpreter::evaluate_formula_view`: task-local live edges in `LiveEdgeCollector`;
//!     physical caches only (`lookup_index_cache` for views disjoint from SCC members,
//!     epoch-keyed `criteria_mask_cache` and `ColumnChunk::merged`, immutable-metadata
//!     `row_visibility_mask_cache`). `record_cell_derived_format` on `EvaluationContext`
//!     has no interpreter/builtin callers.
//!   - `record_derived_format_at(cell_ref, format)`: semantic write to `Engine::derived_formats`
//!     before returning `Ok(value)` (must be saved/restored as an evaluated entry even when
//!     the commit is refused).
//!   - `materialize_formula_result` and `fit_formula_error`: pure `&self` computations (no
//!     semantic writes; `RANGE_MATERIALIZED_CELLS` is a test-only thread-local counter).
//! - Scalar commit of an eligible member:
//!   - `DependencyGraph::update_vertex_value_ref`: updates `vertex_values` (when value cache is
//!     enabled) and withdraws current-value attestation (already withdrawn during pass 1).
//!   - `Overlay::replace_point` + `Engine::adjust_computed_overlay_bytes`: replaces existing
//!     computed-overlay point and format in place (never inserts or folds; may allocate an
//!     empty-after-undo `format_points` map, dropped via `Overlay::drop_format_map_if_empty`).
//!   - Task state: `out_edges`, `last_value`, `pos`, `changed`, `cached_analysis`,
//!     `edges_changed`, `passes`.

use super::{Engine, unwrap_single_cell_array};
use crate::SheetId;
use crate::engine::arena::ast::{
    AstNodeData, CALL_NODE_NAME, CompactRefType, SheetKey, XLSX_DATA_TABLE_DISPLAY_NAME,
    XLSX_DATA_TABLE_NODE_NAME,
};
use crate::engine::arena::{AstNodeId, DataStore};
use crate::engine::live_edges::{LiveEdgeCollector, SccRecordingContext};
use crate::engine::live_graph::{LiveGraphAnalysis, analyze_live_graph};
use crate::engine::named_range::NamedDefinition;
use crate::engine::{VertexId, VertexKind};
use crate::format::FormatId;
use crate::function::FnCaps;
use crate::reference::CellRef;
use crate::traits::EvaluationContext;
use formualizer_common::{ExcelError, LiteralValue};
use formualizer_parse::UnaryOperator;
use rustc_hash::{FxHashMap, FxHashSet};
use std::sync::atomic::AtomicBool;

#[cfg(test)]
use crate::arrow_store::OverlayRawSnapshot;
#[cfg(test)]
use crate::engine::authority::host::ObservedRect;

pub(super) struct SccMember {
    pub(super) vertex: VertexId,
    pub(super) cell: Option<CellRef>,
    pub(super) formula: Option<crate::engine::graph::FormulaView>,
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct MemberOutcome {
    pub(super) edges_changed: bool,
    pub(super) spill_identity_changed: bool,
}

pub(super) struct SccTask {
    pub(super) members: Vec<SccMember>,
    pub(super) recordable: usize,
    pub(super) circ_error: LiteralValue,
    pub(super) snapshot: Vec<LiteralValue>,
    pub(super) excluded: Vec<bool>,
    pub(super) last_value: Vec<LiteralValue>,
    pub(super) stamped: usize,
    pub(super) collector: LiveEdgeCollector,
    pub(super) out_edges: Vec<Vec<u32>>,
    pub(super) edges_buf: Vec<(u32, u32)>,
    pub(super) cached_analysis: Option<LiveGraphAnalysis>,
    pub(super) edges_changed: bool,
    pub(super) pos: Vec<i64>,
    pub(super) changed: Vec<bool>,
    pub(super) passes: usize,
    #[cfg(any(test, feature = "benchmark_internal"))]
    pub(super) member_evaluations: usize,
}

impl SccTask {
    /// Re-run Tarjan only on Pass 1 or when at least one member's live out-edge
    /// set changed (or a member was excluded). Stable-edge iteration passes reuse
    /// the previous classification in O(1).
    pub(super) fn classify_if_needed(&mut self) {
        if self.edges_changed || self.cached_analysis.is_none() {
            let n = self.members.len();
            self.edges_buf.clear();
            for (i, outs) in self.out_edges.iter().enumerate() {
                if self.excluded[i] {
                    continue;
                }
                for &t in outs {
                    self.edges_buf.push((i as u32, t));
                }
            }
            debug_assert!(
                self.edges_buf.windows(2).all(|w| w[0] < w[1]),
                "live edges must be strictly sorted and deduplicated"
            );
            self.cached_analysis = Some(analyze_live_graph(n, &self.edges_buf));
            self.edges_changed = false;
        }
    }

    /// Evaluate-and-commit one member on the standard frontier path; records its
    /// live out-edges and returns whether its edge set and spill identity changed.
    pub(super) fn run_member<R: EvaluationContext>(
        &mut self,
        engine: &mut Engine<R>,
        i: usize,
    ) -> Result<MemberOutcome, ExcelError> {
        let m = &self.members[i];
        if i < self.recordable {
            self.collector.begin_member(i as u32);
        } else {
            self.collector.clear_current();
        }
        #[cfg(any(test, feature = "benchmark_internal"))]
        {
            self.member_evaluations += 1;
        }
        let value = {
            let ctx = SccRecordingContext::new(&*engine, &self.collector);
            match engine.evaluate_vertex_recorded(
                m.vertex,
                m.cell,
                m.formula,
                &ctx,
                &self.collector,
            ) {
                Ok(v) => v,
                Err(e) => LiteralValue::Error(e),
            }
        };
        let is_cell_formula = m.cell.is_some();
        // A 1×1 array result occupies only its own cell (does not spill
        // into neighbours), so it must not take the would-spill `#CIRC!`
        // verdict here. Preserve its 1-cell spill identity below so
        // cold and warm evaluation agree for downstream `#` references.
        let (value, is_single_cell_array) = match (m.cell, &value) {
            (Some(anchor), LiteralValue::Array(rows)) if rows.len() == 1 && rows[0].len() == 1 => {
                // Apply the same size and table checks as plan_array_effects.
                // A blocked anchor is a local error, not a failed recalc.
                if engine.config.spill.max_spill_cells == 0 {
                    (Engine::<R>::spill_error_value("SpillTooLarge", 1, 1), false)
                } else if engine.graph.table_intersects_spill(
                    anchor,
                    anchor.coord.row(),
                    anchor.coord.col(),
                ) {
                    (
                        Engine::<R>::spill_error_value("Spill blocked by table", 1, 1),
                        false,
                    )
                } else {
                    (unwrap_single_cell_array(value), true)
                }
            }
            _ => (value, false),
        };
        let mut member_edges_changed = false;
        let mut spill_identity_changed = false;
        if is_cell_formula && matches!(value, LiteralValue::Array(_)) {
            // A member that *would* spill inside an SCC gets the
            // conservative §7.9 verdict. A prior multi-cell spill
            // was pre-stamped above; any other prior projection
            // (at most the anchor itself) is torn down by the stamp.
            if i < self.recordable {
                self.collector.discard_current_edges();
            }
            if !self.out_edges[i].is_empty() {
                self.out_edges[i].clear();
                member_edges_changed = true;
            }
            engine.stamp_cycle_error(m.vertex, &self.circ_error, None);
            self.excluded[i] = true;
            self.stamped += 1;
            self.changed[i] = self.last_value[i] != self.circ_error;
            self.last_value[i] = self.circ_error.clone();
        } else {
            if i < self.recordable && self.collector.finish_member_targets(&mut self.out_edges[i]) {
                member_edges_changed = true;
            }
            // Members commit write-through, so a value computed by a
            // function the deadline or the work budget stopped must be
            // refused here, before it becomes visible. (An explicit
            // cancellation keeps its pinned contract: it is honoured
            // at the pass boundaries and completed passes stand.)
            if let Some(error) = engine.function_limit_error() {
                return Err(error);
            }
            let had_spill = is_cell_formula
                && engine
                    .graph
                    .spill_cells_for_anchor(m.vertex)
                    .is_some_and(|c| !c.is_empty());
            if is_single_cell_array && let Some(anchor) = m.cell {
                engine.graph.set_kind(m.vertex, VertexKind::FormulaArray);
                engine.commit_spill_and_mirror(
                    m.vertex,
                    &[anchor],
                    vec![vec![value.clone()]],
                    None,
                )?;
            } else if had_spill {
                // Transitioning from a prior 1×1 array result to a
                // scalar clears the stale spill registration, matching
                // `plan_scalar_effects`.
                engine.apply_spill_clear(m.vertex, None, None, None)?;
            }
            engine.graph.update_vertex_value_ref(m.vertex, &value);
            engine.mirror_vertex_value_to_overlay(m.vertex, &value);
            // §7.14 invariant (G2): a formula member must never be
            // shadowed by a user/delta overlay entry, or iteration
            // reads would silently diverge from committed values.
            #[cfg(debug_assertions)]
            if let Some(cell) = m.cell {
                let sheet_name = engine.graph.sheet_name(cell.sheet_id).to_string();
                debug_assert!(
                    engine
                        .read_delta_overlay_cell(
                            &sheet_name,
                            cell.coord.row() + 1,
                            cell.coord.col() + 1
                        )
                        .is_none(),
                    "user overlay must never shadow a formula SCC member ({sheet_name}!r{}c{})",
                    cell.coord.row() + 1,
                    cell.coord.col() + 1
                );
            }
            spill_identity_changed = is_cell_formula && had_spill != is_single_cell_array;
            self.changed[i] = self.last_value[i] != value || spill_identity_changed;
            self.last_value[i] = value;
        }
        Ok(MemberOutcome {
            edges_changed: member_edges_changed,
            spill_identity_changed,
        })
    }
}

#[allow(dead_code)]
pub(super) struct TouchedChunkInfo {
    pub(super) sheet_id: SheetId,
    pub(super) col0: usize,
    pub(super) chunk_idx: usize,
    pub(super) had_format_map: bool,
    pub(super) fold_count_before: u64,
}

#[allow(dead_code)]
#[derive(Clone, Copy)]
pub(super) struct MemberOverlayLoc {
    pub(super) sheet_id: SheetId,
    pub(super) col0: usize,
    pub(super) chunk_idx: usize,
    pub(super) in_off: usize,
}

#[allow(dead_code)]
pub(super) struct TopoGatePlan {
    pub(super) mirroring_active: bool,
    pub(super) member_locs: Vec<Option<MemberOverlayLoc>>,
    pub(super) touched_chunks: Vec<TouchedChunkInfo>,
    pub(super) post_pass1_formats: Vec<Option<FormatId>>,
    pub(super) any_stale_after_pass1: bool,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TopoBypassReason {
    ForcedFrontier,
    CancelToken,
    DeadlineOrWorkLimit,
    Resumable,
    DiagnosticsCollector,
    OverlayMemoryCap,
    Pass1Cyclic,
    StampedOrExcluded,
    NonCellMembers,
    MemberProps,
    RangeViewsMaterialized,
    OverlayNotInPlace,
    FormatOnlyStale,
    AstMissing,
    AstDisallowedNode,
    AstNonLiteralArray,
    AstRefUnresolvedSheet,
    AstRefOpenRange,
    AstRefExternal,
    AstRefTable,
    AstRef3D,
    AstSpillOp,
    AstFunctionDisallowed,
    AstRefNamedSourceBacked,
    AstRefNamedUnresolved,
    AstRefNamedCallerRelative,
    AstRefNamedArrayLiteral,
    AstRefNamedCrossSheet,
    AstRefNamedFormula,
    AstRefNamedNoGridSheet,
}

impl TopoBypassReason {
    #[allow(dead_code)]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::ForcedFrontier => "forced_frontier",
            Self::CancelToken => "cancel_token",
            Self::DeadlineOrWorkLimit => "deadline_or_work_limit",
            Self::Resumable => "resumable",
            Self::DiagnosticsCollector => "diagnostics_collector",
            Self::OverlayMemoryCap => "overlay_memory_cap",
            Self::Pass1Cyclic => "pass1_cyclic",
            Self::StampedOrExcluded => "stamped_or_excluded",
            Self::NonCellMembers => "non_cell_members",
            Self::MemberProps => "member_props",
            Self::RangeViewsMaterialized => "range_views_materialized",
            Self::OverlayNotInPlace => "overlay_not_in_place",
            Self::FormatOnlyStale => "format_only_stale",
            Self::AstMissing => "ast_missing",
            Self::AstDisallowedNode => "ast_disallowed_node",
            Self::AstNonLiteralArray => "ast_non_literal_array",
            Self::AstRefUnresolvedSheet => "ast_ref_unresolved_sheet",
            Self::AstRefOpenRange => "ast_ref_open_range",
            Self::AstRefExternal => "ast_ref_external",
            Self::AstRefTable => "ast_ref_table",
            Self::AstRef3D => "ast_ref_3d",
            Self::AstSpillOp => "ast_spill_op",
            Self::AstFunctionDisallowed => "ast_function_disallowed",
            Self::AstRefNamedSourceBacked => "ast_ref_named_source_backed",
            Self::AstRefNamedUnresolved => "ast_ref_named_unresolved",
            Self::AstRefNamedCallerRelative => "ast_ref_named_caller_relative",
            Self::AstRefNamedArrayLiteral => "ast_ref_named_array_literal",
            Self::AstRefNamedCrossSheet => "ast_ref_named_cross_sheet",
            Self::AstRefNamedFormula => "ast_ref_named_formula",
            Self::AstRefNamedNoGridSheet => "ast_ref_named_no_grid_sheet",
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TopoFallbackReason {
    LiveCycleMidSweep,
    ArrayResult,
    FormatOnlyChange,
    OverlayPointMissing,
    EvalBudget,
    VisitBudget,
    UndoBudget,
    SweepCap,
    EndCheckFailed,
    ForcedHandback,
}

impl TopoFallbackReason {
    #[allow(dead_code)]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::LiveCycleMidSweep => "live_cycle_mid_sweep",
            Self::ArrayResult => "array_result",
            Self::FormatOnlyChange => "format_only_change",
            Self::OverlayPointMissing => "overlay_point_missing",
            Self::EvalBudget => "eval_budget",
            Self::VisitBudget => "visit_budget",
            Self::UndoBudget => "undo_budget",
            Self::SweepCap => "sweep_cap",
            Self::EndCheckFailed => "end_check_failed",
            Self::ForcedHandback => "forced_handback",
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Default)]
pub(crate) struct TopoSccRecord {
    pub(crate) members: usize,
    pub(crate) request_bypassed: bool,
    pub(crate) format_snapshot_taken: bool,
    pub(crate) gate_ran: bool,
    pub(crate) eligible: bool,
    pub(crate) bypass_reason: Option<TopoBypassReason>,
    pub(crate) already_settled: bool,
    pub(crate) sweep_attempted: bool,
    pub(crate) sweep_succeeded: bool,
    pub(crate) fallback_reason: Option<TopoFallbackReason>,
    pub(crate) pass1_evals: usize,
    pub(crate) sweeps: usize,
    pub(crate) sweep_evals: usize,
    pub(crate) sweep_visits: usize,
    pub(crate) peak_undo_bytes: usize,
    pub(crate) reclassifications: usize,
    pub(crate) committed_writes_undone: usize,
    pub(crate) evaluated_entries_undone: usize,
    pub(crate) folds_during_sweep: u64,
    pub(crate) folds_during_undo: u64,
    pub(crate) stale_remaining: usize,
    pub(crate) rollback_oracle_checked: bool,
    pub(crate) rollback_oracle_diff: Option<String>,
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct TopoTestHooks {
    pub(crate) force_frontier: bool,
    pub(crate) force_handback_after: Option<usize>,
    pub(crate) verify_rollback_oracle: bool,
    pub(crate) eval_budget_override: Option<usize>,
    pub(crate) visit_budget_override: Option<usize>,
    pub(crate) undo_budget_override: Option<usize>,
    pub(crate) sweep_cap_override: Option<usize>,
    pub(crate) inject_missing_point_before_write_idx: Option<usize>,
    pub(crate) inject_refuse_undo_write_idx: Option<usize>,
    pub(crate) inject_real_staleness_before_end_check: bool,
    pub(crate) on_gate_boundary: Option<std::sync::Arc<dyn Fn(bool) + Send + Sync>>,
    pub(crate) on_after_member_commit: Option<std::sync::Arc<dyn Fn(usize) + Send + Sync>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TopoSweepOutcome {
    #[allow(dead_code)]
    Settled,
    HandedBack,
}

impl<R: EvaluationContext> Engine<R> {
    /// Request-level eligibility check (D2). Runs out-of-line before any gate
    /// work or pre-pass-1 format snapshot so bypassed requests do today's work
    /// only.
    #[inline(never)]
    pub(super) fn scc_topo_request_eligible(
        &self,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<(), TopoBypassReason> {
        #[cfg(test)]
        if self.topo_test_hooks.force_frontier {
            return Err(TopoBypassReason::ForcedFrontier);
        }
        if cancel_flag.is_some() || self.active_cancel_flag.is_some() {
            return Err(TopoBypassReason::CancelToken);
        }
        if self.active_evaluation_deadline.is_some()
            || self.config.max_eval_time.is_some()
            || self
                .active_resource_ledger
                .as_ref()
                .is_some_and(|ledger| ledger.limits_time_or_work())
            || self
                .evaluation_resource_budgets
                .deadline
                .max_elapsed
                .is_some()
            || self
                .evaluation_resource_budgets
                .work
                .max_work_units
                .is_some()
        {
            return Err(TopoBypassReason::DeadlineOrWorkLimit);
        }
        if self.resumable_call || self.resumable.is_some() {
            return Err(TopoBypassReason::Resumable);
        }
        if self.operation_diagnostic_collector.is_some() {
            return Err(TopoBypassReason::DiagnosticsCollector);
        }
        if self.config.max_overlay_memory_bytes.is_some() {
            return Err(TopoBypassReason::OverlayMemoryCap);
        }
        Ok(())
    }

    /// Snapshot effective formats for every cell member before pass 1. Called
    /// only when [`Self::scc_topo_request_eligible`] succeeded.
    #[inline(never)]
    pub(super) fn scc_topo_snapshot_effective_formats(
        &self,
        members: &[SccMember],
    ) -> Vec<Option<FormatId>> {
        members
            .iter()
            .map(|m| {
                let cell = m.cell?;
                let sheet_name = self.graph.sheet_name(cell.sheet_id);
                self.effective_format_id(sheet_name, cell.coord.row() + 1, cell.coord.col() + 1)
            })
            .collect()
    }

    /// D4 graph-local scoped name check. Uses graph lookups only (never calls
    /// `named_binding_presence` or the host resolver).
    fn scc_topo_admit_name(
        &self,
        text: &str,
        member_sheet: SheetId,
    ) -> Result<(), TopoBypassReason> {
        if self.graph.resolve_source_scalar_entry(text).is_some()
            || self.graph.resolve_source_table_entry(text).is_some()
        {
            return Err(TopoBypassReason::AstRefNamedSourceBacked);
        }
        let entry = self
            .graph
            .resolve_name_entry(text, member_sheet)
            .ok_or(TopoBypassReason::AstRefNamedUnresolved)?;
        if self.graph.is_caller_relative_name(entry.vertex) {
            return Err(TopoBypassReason::AstRefNamedCallerRelative);
        }
        match &entry.definition {
            NamedDefinition::Literal(LiteralValue::Array(_)) => {
                Err(TopoBypassReason::AstRefNamedArrayLiteral)
            }
            NamedDefinition::Literal(_) => Ok(()),
            NamedDefinition::Cell(c) => {
                if self.arrow_sheet_by_id(c.sheet_id).is_some() {
                    Ok(())
                } else {
                    Err(TopoBypassReason::AstRefNamedNoGridSheet)
                }
            }
            NamedDefinition::Range(r) => {
                if r.start.sheet_id != r.end.sheet_id {
                    Err(TopoBypassReason::AstRefNamedCrossSheet)
                } else if self.arrow_sheet_by_id(r.start.sheet_id).is_some() {
                    Ok(())
                } else {
                    Err(TopoBypassReason::AstRefNamedNoGridSheet)
                }
            }
            NamedDefinition::Formula { .. } => Err(TopoBypassReason::AstRefNamedFormula),
        }
    }

    /// Fail-closed arena AST replay walk (part 2), memoized per `(AstNodeId, SheetId)`.
    fn scc_topo_walk_ast(
        &self,
        node: AstNodeId,
        member_sheet: SheetId,
        store: &DataStore,
        memo: &mut FxHashMap<(AstNodeId, SheetId), Result<(), TopoBypassReason>>,
    ) -> Result<(), TopoBypassReason> {
        let key = (node, member_sheet);
        if let Some(&res) = memo.get(&key) {
            return res;
        }
        let res = match store.get_node(node) {
            Some(AstNodeData::Literal(_) | AstNodeData::Omitted) => Ok(()),
            Some(AstNodeData::Array { .. }) => {
                let Some((_, _, elems)) = store.get_array_elems(node) else {
                    return Err(TopoBypassReason::AstNonLiteralArray);
                };
                if elems
                    .iter()
                    .all(|&id| matches!(store.get_node(id), Some(AstNodeData::Literal(_))))
                {
                    Ok(())
                } else {
                    Err(TopoBypassReason::AstNonLiteralArray)
                }
            }
            Some(AstNodeData::Reference { ref_type, .. }) => match store.compact_ref(*ref_type) {
                CompactRefType::Cell { sheet, .. } => match sheet {
                    None | Some(SheetKey::Id(_)) => Ok(()),
                    Some(SheetKey::Name(_)) => Err(TopoBypassReason::AstRefUnresolvedSheet),
                },
                CompactRefType::Range {
                    sheet,
                    start_row,
                    start_col,
                    end_row,
                    end_col,
                    ..
                } => {
                    if matches!(sheet, Some(SheetKey::Name(_))) {
                        Err(TopoBypassReason::AstRefUnresolvedSheet)
                    } else if *start_row == 0
                        || *start_col == 0
                        || *end_row == u32::MAX
                        || *end_col == u32::MAX
                    {
                        Err(TopoBypassReason::AstRefOpenRange)
                    } else {
                        Ok(())
                    }
                }
                CompactRefType::NamedRange(name_id) => {
                    let text = store.resolve_ast_string(*name_id);
                    self.scc_topo_admit_name(text, member_sheet)
                }
                CompactRefType::External { .. } => Err(TopoBypassReason::AstRefExternal),
                CompactRefType::Table { .. } => Err(TopoBypassReason::AstRefTable),
                CompactRefType::Cell3D { .. } | CompactRefType::Range3D { .. } => {
                    Err(TopoBypassReason::AstRef3D)
                }
            },
            Some(AstNodeData::UnaryOp { operator, expr_id }) => {
                if *operator == UnaryOperator::Spill {
                    Err(TopoBypassReason::AstSpillOp)
                } else {
                    self.scc_topo_walk_ast(*expr_id, member_sheet, store, memo)
                }
            }
            Some(AstNodeData::BinaryOp {
                left_id, right_id, ..
            }) => {
                self.scc_topo_walk_ast(*left_id, member_sheet, store, memo)?;
                self.scc_topo_walk_ast(*right_id, member_sheet, store, memo)
            }
            Some(AstNodeData::Function { name_id, .. }) => {
                let raw_name = store.resolve_ast_string(*name_id);
                if raw_name == CALL_NODE_NAME
                    || raw_name == XLSX_DATA_TABLE_NODE_NAME
                    || raw_name.eq_ignore_ascii_case(XLSX_DATA_TABLE_DISPLAY_NAME)
                {
                    Err(TopoBypassReason::AstFunctionDisallowed)
                } else {
                    let allowed_fn = self
                        .resolved_functions
                        .pure_builtin_capabilities(*name_id)
                        .is_some_and(|caps| {
                            !caps.intersects(
                                FnCaps::VOLATILE
                                    | FnCaps::DYNAMIC_DEPENDENCY
                                    | FnCaps::LOCAL_ENVIRONMENT,
                            )
                        });
                    if !allowed_fn {
                        Err(TopoBypassReason::AstFunctionDisallowed)
                    } else if let Some(args) = store.get_args(node) {
                        let mut arg_res = Ok(());
                        for &arg_id in args {
                            if let Err(err) =
                                self.scc_topo_walk_ast(arg_id, member_sheet, store, memo)
                            {
                                arg_res = Err(err);
                                break;
                            }
                        }
                        arg_res
                    } else {
                        Err(TopoBypassReason::AstDisallowedNode)
                    }
                }
            }
            None => Err(TopoBypassReason::AstMissing),
        };
        memo.insert(key, res);
        res
    }

    /// Group-level eligibility gate (part 2): checks post-pass-1 group
    /// conditions, the replay walk with D4 name admission, in-place overlay
    /// readiness, and post-pass-1 format-only staleness.
    #[inline(never)]
    pub(super) fn scc_topo_group_eligible(
        &self,
        task: &SccTask,
        pre_pass1_formats: Option<&[Option<FormatId>]>,
    ) -> Result<TopoGatePlan, TopoBypassReason> {
        #[cfg(test)]
        struct GateBoundaryGuard(Option<std::sync::Arc<dyn Fn(bool) + Send + Sync>>);
        #[cfg(test)]
        impl Drop for GateBoundaryGuard {
            fn drop(&mut self) {
                if let Some(cb) = &self.0 {
                    cb(false);
                }
            }
        }
        #[cfg(test)]
        let _boundary_guard = {
            let cb = self.topo_test_hooks.on_gate_boundary.clone();
            if let Some(cb_ref) = &cb {
                cb_ref(true);
            }
            GateBoundaryGuard(cb)
        };

        // 1. Nothing stamped or excluded by pre-scan or pass 1.
        if task.stamped > 0 || task.excluded.iter().any(|&ex| ex) {
            return Err(TopoBypassReason::StampedOrExcluded);
        }

        // 2. Range views must not be force-materialized (otherwise named
        //    cell/range reads materialize as non-sheet-backed owned rows).
        if self.force_materialize_range_views {
            return Err(TopoBypassReason::RangeViewsMaterialized);
        }

        // 3. Every member must be a non-volatile, non-dynamic scalar cell formula
        //    with no registered spill.
        for m in &task.members {
            if m.cell.is_none() {
                return Err(TopoBypassReason::NonCellMembers);
            }
        }
        for m in &task.members {
            if self.graph.get_vertex_kind(m.vertex) != VertexKind::FormulaScalar
                || self
                    .graph
                    .spill_cells_for_anchor(m.vertex)
                    .is_some_and(|cells| !cells.is_empty())
                || self.graph.is_volatile(m.vertex)
                || self.graph.is_dynamic(m.vertex)
            {
                return Err(TopoBypassReason::MemberProps);
            }
        }

        // 4. Replay walk + D4 name rule over every member's arena AST, memoized
        //    per `(AstNodeId, SheetId)`.
        let store = self.graph.data_store();
        let mut ast_memo: FxHashMap<(AstNodeId, SheetId), Result<(), TopoBypassReason>> =
            FxHashMap::default();
        for m in &task.members {
            let cell = m.cell.expect("cell checked above");
            let Some(view) = m.formula else {
                return Err(TopoBypassReason::AstMissing);
            };
            self.scc_topo_walk_ast(view.template, cell.sheet_id, store, &mut ast_memo)?;
        }

        // 5. In-place overlay writes: when mirroring is active, every member
        //    must hold a computed-overlay point after pass 1 and no touched
        //    chunk may be at its fold threshold.
        let mirroring_active = self.config.arrow_storage_enabled
            && self.config.delta_overlay_enabled
            && self.config.write_formula_overlay_enabled
            && !self.computed_overlay_mirroring_disabled;
        let n = task.members.len();
        let mut member_locs = Vec::with_capacity(if mirroring_active { n } else { 0 });
        let mut touched_chunks = Vec::new();
        if mirroring_active {
            let mut seen_chunks: FxHashSet<(SheetId, usize, usize)> = FxHashSet::default();
            for m in &task.members {
                let cell = m.cell.expect("cell checked above");
                let row0 = cell.coord.row() as usize;
                let col0 = cell.coord.col() as usize;
                let Some(asheet) = self.arrow_sheet_by_id(cell.sheet_id) else {
                    return Err(TopoBypassReason::OverlayNotInPlace);
                };
                let Some((chunk_idx, in_off)) = asheet.chunk_of_row(row0) else {
                    return Err(TopoBypassReason::OverlayNotInPlace);
                };
                let Some(chunk) = asheet.columns.get(col0).and_then(|c| c.chunk(chunk_idx)) else {
                    return Err(TopoBypassReason::OverlayNotInPlace);
                };
                if !chunk.computed_overlay.has_point(in_off) || chunk.computed_overlay.fold_due() {
                    return Err(TopoBypassReason::OverlayNotInPlace);
                }
                member_locs.push(Some(MemberOverlayLoc {
                    sheet_id: cell.sheet_id,
                    col0,
                    chunk_idx,
                    in_off,
                }));
                let key = (cell.sheet_id, col0, chunk_idx);
                if seen_chunks.insert(key) {
                    touched_chunks.push(TouchedChunkInfo {
                        sheet_id: cell.sheet_id,
                        col0,
                        chunk_idx,
                        had_format_map: chunk.computed_overlay.has_format_map(),
                        fold_count_before: chunk.computed_overlay.fold_count(),
                    });
                }
            }
            touched_chunks.sort_unstable_by_key(|c| (c.sheet_id, c.col0, c.chunk_idx));
        }

        // 6. Post-pass-1 effective formats and format-only staleness check (part 3).
        let post_pass1_formats = self.scc_topo_snapshot_effective_formats(&task.members);
        if let Some(pre_fmts) = pre_pass1_formats {
            debug_assert_eq!(pre_fmts.len(), n);
            let mut fmt_only_changed = vec![false; n];
            let mut any_fmt_only = false;
            for i in 0..n {
                if !task.changed[i] && post_pass1_formats[i] != pre_fmts[i] {
                    fmt_only_changed[i] = true;
                    any_fmt_only = true;
                }
            }
            if any_fmt_only {
                for i in 0..n {
                    if task.out_edges[i].iter().any(|&t| {
                        let t = t as usize;
                        fmt_only_changed[t]
                            && (task.pos[i] < 0 || (task.pos[t] >= 0 && task.pos[i] < task.pos[t]))
                    }) {
                        return Err(TopoBypassReason::FormatOnlyStale);
                    }
                }
            }
        }

        // 7. Determine whether any member is value-stale after pass 1 under
        //    today's exact seeding rule.
        let any_stale_after_pass1 = (0..n).any(|i| {
            task.out_edges[i].iter().any(|&t| {
                let t = t as usize;
                task.changed[t]
                    && (task.pos[i] < 0 || (task.pos[t] >= 0 && task.pos[i] < task.pos[t]))
            })
        });

        Ok(TopoGatePlan {
            mirroring_active,
            member_locs,
            touched_chunks,
            post_pass1_formats,
            any_stale_after_pass1,
        })
    }

    /// Topological sweep and checked-write hand-back (parts 3–4). Out-of-line
    /// stub in step 4 (implemented in step 5).
    #[inline(never)]
    pub(super) fn scc_topo_try_sweep(
        &mut self,
        _task: &mut SccTask,
        _plan: TopoGatePlan,
    ) -> TopoSweepOutcome {
        TopoSweepOutcome::HandedBack
    }
}

/// Bit-exact representation of `LiteralValue` for the independent test oracle
/// (preserving `-0.0` vs `+0.0`, NaN payloads, and full `ExcelError` context
/// and extra data).
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RawLiteralValue {
    Int(i64),
    Number(u64),
    Text(String),
    Boolean(bool),
    Array(Vec<Vec<RawLiteralValue>>),
    Date(chrono::NaiveDate),
    DateTime(chrono::NaiveDateTime),
    Time(chrono::NaiveTime),
    Duration(chrono::Duration),
    Empty,
    Pending,
    Error(ExcelError),
}

#[cfg(test)]
impl RawLiteralValue {
    pub(crate) fn from_literal(value: &LiteralValue) -> Self {
        match value {
            LiteralValue::Int(i) => Self::Int(*i),
            LiteralValue::Number(n) => Self::Number(n.to_bits()),
            LiteralValue::Text(s) => Self::Text(s.clone()),
            LiteralValue::Boolean(b) => Self::Boolean(*b),
            LiteralValue::Array(rows) => Self::Array(
                rows.iter()
                    .map(|row| row.iter().map(Self::from_literal).collect())
                    .collect(),
            ),
            LiteralValue::Date(d) => Self::Date(*d),
            LiteralValue::DateTime(dt) => Self::DateTime(*dt),
            LiteralValue::Time(t) => Self::Time(*t),
            LiteralValue::Duration(d) => Self::Duration(*d),
            LiteralValue::Empty => Self::Empty,
            LiteralValue::Pending => Self::Pending,
            LiteralValue::Error(err) => Self::Error(err.clone()),
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PostPass1MemberDump {
    pub(crate) vertex: VertexId,
    pub(crate) kind: VertexKind,
    pub(crate) graph_value: Option<RawLiteralValue>,
    pub(crate) derived_format: Option<FormatId>,
    pub(crate) committed_observed: Option<Vec<ObservedRect>>,
    pub(crate) observed: Option<Vec<ObservedRect>>,
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PostPass1AnalysisDump {
    pub(crate) cycle_count: usize,
    pub(crate) in_cycle: Vec<bool>,
    pub(crate) topo: Vec<u32>,
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PostPass1TaskDump {
    pub(crate) out_edges: Vec<Vec<u32>>,
    pub(crate) last_value: Vec<RawLiteralValue>,
    pub(crate) pos: Vec<i64>,
    pub(crate) changed: Vec<bool>,
    pub(crate) excluded: Vec<bool>,
    pub(crate) stamped: usize,
    pub(crate) passes: usize,
    pub(crate) edges_changed: bool,
    pub(crate) cached_analysis: Option<PostPass1AnalysisDump>,
}

/// Independent test-only post-pass-1 oracle (part 4).
///
/// Shares nothing with the undo log or the gate: enumerates every computed
/// overlay chunk of every sheet holding a member directly from the sheet store,
/// captures full fragment encodings, engine overlay byte estimates, graph
/// values with full error metadata, derived formats, attestation, spill
/// registrations, and SCC task state.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PostPass1OracleSnapshot {
    /// `(sheet_id, col_idx, chunk_idx, raw_snapshot)` for every dense and sparse
    /// chunk on every sheet that holds at least one member.
    pub(crate) overlay_chunks: Vec<(SheetId, usize, usize, OverlayRawSnapshot)>,
    pub(crate) computed_overlay_bytes_estimate: usize,
    pub(crate) computed_overlay_mirroring_disabled: bool,
    pub(crate) overlay_compactions: u64,
    pub(crate) members: Vec<PostPass1MemberDump>,
    pub(crate) observed_value_revision: u64,
    pub(crate) spill_registrations: Vec<(SheetId, u32, u32, Vec<(u32, u32)>)>,
    pub(crate) task: PostPass1TaskDump,
}

#[cfg(test)]
impl PostPass1OracleSnapshot {
    pub(crate) fn capture<R: EvaluationContext>(engine: &Engine<R>, task: &SccTask) -> Self {
        let mut sheet_ids: Vec<SheetId> = task
            .members
            .iter()
            .filter_map(|m| m.cell.map(|c| c.sheet_id))
            .collect();
        sheet_ids.sort_unstable();
        sheet_ids.dedup();

        let mut overlay_chunks = Vec::new();
        for sheet_id in sheet_ids {
            let Some(asheet) = engine.arrow_sheet_by_id(sheet_id) else {
                continue;
            };
            for (col_idx, col) in asheet.columns.iter().enumerate() {
                for (chunk_idx, chunk) in col.chunks.iter().enumerate() {
                    overlay_chunks.push((
                        sheet_id,
                        col_idx,
                        chunk_idx,
                        chunk.computed_overlay.raw_snapshot(),
                    ));
                }
                if !col.sparse_chunks.is_empty() {
                    let mut sparse_indices: Vec<usize> =
                        col.sparse_chunks.keys().copied().collect();
                    sparse_indices.sort_unstable();
                    for chunk_idx in sparse_indices {
                        if let Some(chunk) = col.sparse_chunks.get(&chunk_idx) {
                            overlay_chunks.push((
                                sheet_id,
                                col_idx,
                                chunk_idx,
                                chunk.computed_overlay.raw_snapshot(),
                            ));
                        }
                    }
                }
            }
        }

        let host = engine.graph.authority_host();
        let members = task
            .members
            .iter()
            .map(|m| PostPass1MemberDump {
                vertex: m.vertex,
                kind: engine.graph.get_vertex_kind(m.vertex),
                graph_value: engine
                    .graph
                    .raw_vertex_value_for_oracle(m.vertex)
                    .map(|v| RawLiteralValue::from_literal(&v)),
                derived_format: m.cell.and_then(|c| engine.derived_formats.get(&c)),
                committed_observed: host.committed_observed(m.vertex).map(|s| s.to_vec()),
                observed: host.observed(m.vertex).map(|s| s.to_vec()),
            })
            .collect();

        let task_dump = PostPass1TaskDump {
            out_edges: task.out_edges.clone(),
            last_value: task
                .last_value
                .iter()
                .map(RawLiteralValue::from_literal)
                .collect(),
            pos: task.pos.clone(),
            changed: task.changed.clone(),
            excluded: task.excluded.clone(),
            stamped: task.stamped,
            passes: task.passes,
            edges_changed: task.edges_changed,
            cached_analysis: task
                .cached_analysis
                .as_ref()
                .map(|a| PostPass1AnalysisDump {
                    cycle_count: a.cycle_count,
                    in_cycle: a.in_cycle.clone(),
                    topo: a.topo.clone(),
                }),
        };

        Self {
            overlay_chunks,
            computed_overlay_bytes_estimate: engine.computed_overlay_bytes_estimate,
            computed_overlay_mirroring_disabled: engine.computed_overlay_mirroring_disabled,
            overlay_compactions: engine.overlay_compactions,
            members,
            observed_value_revision: host.observed_value_revision(),
            spill_registrations: engine.graph.spill_registrations_snapshot(),
            task: task_dump,
        }
    }

    pub(crate) fn diff(&self, after: &Self) -> Option<String> {
        if self == after {
            return None;
        }
        let mut diffs = Vec::new();
        if self.computed_overlay_bytes_estimate != after.computed_overlay_bytes_estimate {
            diffs.push(format!(
                "computed_overlay_bytes_estimate: before={} after={}",
                self.computed_overlay_bytes_estimate, after.computed_overlay_bytes_estimate
            ));
        }
        if self.computed_overlay_mirroring_disabled != after.computed_overlay_mirroring_disabled {
            diffs.push(format!(
                "computed_overlay_mirroring_disabled: before={} after={}",
                self.computed_overlay_mirroring_disabled, after.computed_overlay_mirroring_disabled
            ));
        }
        if self.overlay_compactions != after.overlay_compactions {
            diffs.push(format!(
                "overlay_compactions: before={} after={}",
                self.overlay_compactions, after.overlay_compactions
            ));
        }
        if self.observed_value_revision != after.observed_value_revision {
            diffs.push(format!(
                "observed_value_revision: before={} after={}",
                self.observed_value_revision, after.observed_value_revision
            ));
        }
        if self.spill_registrations != after.spill_registrations {
            diffs.push(format!(
                "spill_registrations differ: before_len={} after_len={}",
                self.spill_registrations.len(),
                after.spill_registrations.len()
            ));
        }
        if self.overlay_chunks.len() != after.overlay_chunks.len() {
            diffs.push(format!(
                "overlay_chunks count: before={} after={}",
                self.overlay_chunks.len(),
                after.overlay_chunks.len()
            ));
        } else {
            for (b, a) in self.overlay_chunks.iter().zip(&after.overlay_chunks) {
                if b != a {
                    diffs.push(format!(
                        "overlay_chunk mismatch at sheet={} col={} chunk={} (before_key={:?}, after_key={:?})",
                        b.0,
                        b.1,
                        b.2,
                        (b.0, b.1, b.2),
                        (a.0, a.1, a.2)
                    ));
                    if b.3.points != a.3.points {
                        diffs.push(format!(
                            "  points differ (before_len={} after_len={})",
                            b.3.points.len(),
                            a.3.points.len()
                        ));
                    }
                    if b.3.format_map_allocated != a.3.format_map_allocated {
                        diffs.push(format!(
                            "  format_map_allocated: before={} after={}",
                            b.3.format_map_allocated, a.3.format_map_allocated
                        ));
                    }
                    if b.3.format_points != a.3.format_points {
                        diffs.push(format!(
                            "  format_points: before={:?} after={:?}",
                            b.3.format_points, a.3.format_points
                        ));
                    }
                    if b.3.fragments != a.3.fragments {
                        diffs.push(format!(
                            "  fragments differ (before_len={} after_len={})",
                            b.3.fragments.len(),
                            a.3.fragments.len()
                        ));
                    }
                    if b.3.shadowed != a.3.shadowed
                        || b.3.fragment_coverage != a.3.fragment_coverage
                        || b.3.estimated_bytes != a.3.estimated_bytes
                        || b.3.fold_count != a.3.fold_count
                    {
                        diffs.push(format!(
                            "  metadata: shadowed {}->{}, cov {}->{}, bytes {}->{}, folds {}->{}",
                            b.3.shadowed,
                            a.3.shadowed,
                            b.3.fragment_coverage,
                            a.3.fragment_coverage,
                            b.3.estimated_bytes,
                            a.3.estimated_bytes,
                            b.3.fold_count,
                            a.3.fold_count
                        ));
                    }
                    break;
                }
            }
        }
        if self.members != after.members {
            for (idx, (b, a)) in self.members.iter().zip(&after.members).enumerate() {
                if b != a {
                    diffs.push(format!(
                        "member[{idx}] {:?} mismatch: before={b:?} after={a:?}",
                        b.vertex
                    ));
                    break;
                }
            }
        }
        if self.task != after.task {
            if self.task.out_edges != after.task.out_edges {
                diffs.push("task.out_edges differ".to_string());
            }
            if self.task.last_value != after.task.last_value {
                diffs.push("task.last_value differ".to_string());
            }
            if self.task.pos != after.task.pos {
                diffs.push("task.pos differ".to_string());
            }
            if self.task.changed != after.task.changed {
                diffs.push("task.changed differ".to_string());
            }
            if self.task.excluded != after.task.excluded {
                diffs.push("task.excluded differ".to_string());
            }
            if self.task.stamped != after.task.stamped {
                diffs.push(format!(
                    "task.stamped: before={} after={}",
                    self.task.stamped, after.task.stamped
                ));
            }
            if self.task.passes != after.task.passes {
                diffs.push(format!(
                    "task.passes: before={} after={}",
                    self.task.passes, after.task.passes
                ));
            }
            if self.task.edges_changed != after.task.edges_changed {
                diffs.push(format!(
                    "task.edges_changed: before={} after={}",
                    self.task.edges_changed, after.task.edges_changed
                ));
            }
            if self.task.cached_analysis != after.task.cached_analysis {
                diffs.push("task.cached_analysis differ".to_string());
            }
        }
        Some(diffs.join("\n"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EvalConfig;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::parse;

    #[test]
    fn post_pass1_oracle_captures_and_diffs_cleanly() {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine
            .set_cell_formula("Sheet1", 1, 1, parse("=10").unwrap())
            .unwrap();
        engine.evaluate_all().unwrap();
        let sheet_id = engine.graph.sheet_id("Sheet1").unwrap();
        let cell = CellRef::new_absolute(sheet_id, 0, 0);
        let vertex = engine.graph.get_vertex_id_for_address(&cell).unwrap();
        let task = SccTask {
            members: vec![SccMember {
                vertex,
                cell: Some(cell),
                formula: engine.graph.formula_view(vertex),
            }],
            recordable: 1,
            circ_error: LiteralValue::Error(ExcelError::new(
                formualizer_common::ExcelErrorKind::Circ,
            )),
            snapshot: vec![LiteralValue::Number(10.0)],
            excluded: vec![false],
            last_value: vec![LiteralValue::Number(10.0)],
            stamped: 0,
            collector: LiveEdgeCollector::new(&[cell]),
            out_edges: vec![Vec::new()],
            edges_buf: Vec::new(),
            cached_analysis: None,
            edges_changed: false,
            pos: vec![0],
            changed: vec![false],
            passes: 1,
            member_evaluations: 1,
        };
        let snap1 = PostPass1OracleSnapshot::capture(&engine, &task);
        let snap2 = PostPass1OracleSnapshot::capture(&engine, &task);
        assert_eq!(snap1.diff(&snap2), None);
        assert!(!snap1.overlay_chunks.is_empty());
    }
}
