//! Phantom-cycle topological sweep restructuring, primitives, and test-only rollback oracle.
//!
//! Write audit for an eligible cell-formula SCC member evaluation (Step 1):
//! - `evaluate_vertex_recorded`:
//!   - `Interpreter::evaluate_formula_view`: task-local live edges in `LiveEdgeCollector`;
//!     physical caches only (`lookup_index_cache` for sheet-backed views disjoint from SCC members,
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
use crate::arrow_store::{NotReplaceable, Overlay, OverlayValue};
use crate::engine::arena::ast::{
    AstNodeData, CALL_NODE_NAME, CompactRefType, SheetKey, XLSX_DATA_TABLE_DISPLAY_NAME,
    XLSX_DATA_TABLE_NODE_NAME,
};
use crate::engine::arena::{AstNodeId, DataStore, ValueRef};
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
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(test)]
use crate::arrow_store::OverlayRawSnapshot;
#[cfg(test)]
use crate::engine::authority::host::ObservedRect;

/// Hidden debug switch for controlling the SCC topological sweep in tests and
/// differential verification runs (requires `test-support`, off by default).
#[cfg(feature = "test-support")]
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TopoSweepDebugSettings {
    /// Bypass the topological sweep and force the legacy frontier settle loop.
    pub force_frontier: bool,
    /// When `Some(k)`, force a hand-back to the frontier once `sweep_evals >= k`.
    pub force_handback_after: Option<usize>,
}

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
    /// Per member: whether its effective format changed across its own
    /// evaluation and commit. Tracked only during pass 1 of a request-eligible
    /// group (empty otherwise); the group gate reads it to detect format-only
    /// changes left after pass 1, without a group-wide pre-pass-1 snapshot.
    pub(super) pass1_effective_format_changed: Vec<bool>,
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

    /// Whether any member is value-stale after pass 1 under the frontier's
    /// exact seeding rule: it read a member that changed later in the pass
    /// (or did not run). When none is, the group is already settled.
    pub(super) fn any_stale_after_pass1(&self) -> bool {
        self.any_reader_stale_on(|t| self.changed[t])
    }

    /// Whether a member whose value did not change in pass 1 but whose effective
    /// format did (`fmt_changed`, from pass-1 tracking) was read by a member
    /// that ran before it, under the same seeding rule.
    pub(super) fn any_format_only_stale_after_pass1(&self, fmt_changed: &[bool]) -> bool {
        debug_assert_eq!(fmt_changed.len(), self.members.len());
        fmt_changed
            .iter()
            .zip(&self.changed)
            .any(|(&fmt, &value)| fmt && !value)
            && self.any_reader_stale_on(|t| fmt_changed[t] && !self.changed[t])
    }

    fn any_reader_stale_on(&self, changed: impl Fn(usize) -> bool) -> bool {
        (0..self.members.len()).any(|i| {
            self.out_edges[i].iter().any(|&t| {
                let t = t as usize;
                changed(t) && (self.pos[i] < 0 || (self.pos[t] >= 0 && self.pos[i] < self.pos[t]))
            })
        })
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
        let effective_format_before = match m.cell {
            Some(cell) if i < self.pass1_effective_format_changed.len() => {
                Some(engine.scc_topo_effective_format(cell))
            }
            _ => None,
        };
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
            // Debug-only acyclicity invariant check (compiled out in release builds;
            // excluded from production visit budgets).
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
            // Compare what readers see, not the derived map: a stored point
            // can disagree with it (a cancelled unit records a derived format
            // before its overlay write is refused), and an explicit format
            // masks a derived change.
            if let (Some(before), Some(cell)) = (effective_format_before, m.cell)
                && engine.scc_topo_effective_format(cell) != before
            {
                self.pass1_effective_format_changed[i] = true;
            }
        }
        Ok(MemberOutcome {
            edges_changed: member_edges_changed,
            spill_identity_changed,
        })
    }
}

pub(super) struct TouchedChunkInfo {
    pub(super) sheet_id: SheetId,
    pub(super) col0: usize,
    pub(super) chunk_idx: usize,
    pub(super) had_format_map: bool,
    pub(super) fold_count_before: u64,
}

#[derive(Clone, Copy)]
pub(super) struct MemberOverlayLoc {
    pub(super) sheet_id: SheetId,
    pub(super) col0: usize,
    pub(super) chunk_idx: usize,
    pub(super) in_off: usize,
}

pub(super) struct TopoGatePlan {
    pub(super) mirroring_active: bool,
    pub(super) member_locs: Vec<Option<MemberOverlayLoc>>,
    pub(super) touched_chunks: Vec<TouchedChunkInfo>,
    pub(super) post_pass1_formats: Vec<Option<FormatId>>,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TopoBypassReason {
    #[cfg(any(test, feature = "test-support"))]
    ForcedFrontier,
    /// The request's cancel token had already tripped (an untripped token is
    /// admitted and polled during the sweep).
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
            #[cfg(any(test, feature = "test-support"))]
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
    #[cfg(any(test, feature = "test-support"))]
    ForcedHandback,
    /// The request's cancel token tripped during a sweep member evaluation.
    Cancelled,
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
            #[cfg(any(test, feature = "test-support"))]
            Self::ForcedHandback => "forced_handback",
            Self::Cancelled => "cancelled",
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Default)]
pub(crate) struct TopoSccRecord {
    pub(crate) members: usize,
    pub(crate) request_bypassed: bool,
    /// The gate took the post-pass-1 effective-format snapshot (only groups
    /// stale after pass 1 that pass the gate's earlier checks take it).
    pub(crate) format_snapshot_taken: bool,
    pub(crate) gate_ran: bool,
    pub(crate) eligible: bool,
    pub(crate) bypass_reason: Option<TopoBypassReason>,
    pub(crate) already_settled: bool,
    pub(crate) sweep_attempted: bool,
    pub(crate) sweep_succeeded: bool,
    pub(crate) fallback_reason: Option<TopoFallbackReason>,
    pub(crate) pass1_evals: usize,
    pub(crate) pass1_edges: usize,
    pub(crate) setup_scan_ran: bool,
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
    pub(crate) sweep_lookup_cache_hits: usize,
    pub(crate) sweep_criteria_cache_hits: usize,
    pub(crate) post_handback_lookup_cache_hits: usize,
    pub(crate) post_handback_criteria_cache_hits: usize,
    pub(crate) rollback_oracle_checked: bool,
    pub(crate) rollback_oracle_diff: Option<String>,
    pub(crate) rollback_oracle_before: Option<PostPass1OracleSnapshot>,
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
    /// Remove the overlay point of committed-undo entry `idx` (in undo order)
    /// right before its undo write, so the real `replace_point` refuses it.
    pub(crate) inject_refuse_undo_write_idx: Option<usize>,
    pub(crate) inject_real_staleness_before_end_check: bool,
    /// `(commit_write_idx, non_member_offset)`: after commit write `commit_write_idx`,
    /// insert a shadowed non-member scalar via `Overlay::set_scalar` on that write's
    /// chunk to force a real fold while leaving all logged member points replaceable.
    pub(crate) inject_fold_non_member_after_write: Option<(usize, usize)>,
    /// Decrement the first touched chunk's `fold_count` right before the hand-back guard.
    pub(crate) inject_decrease_fold_count_before_handback: bool,
    /// Remove the first touched chunk right before the hand-back guard.
    pub(crate) inject_remove_touched_chunk_before_handback: bool,
    /// `(member_idx, error)`: seed a rich post-pass-1 `ExcelError` (non-default message,
    /// context, extra) onto `task.last_value[member_idx]` and `graph.vertex_values` right
    /// before capturing the post-pass-1 oracle, to test metadata restoration on hand-back.
    pub(crate) inject_post_pass1_member_error: Option<(usize, ExcelError)>,
    pub(crate) on_gate_boundary: Option<std::sync::Arc<dyn Fn(bool) + Send + Sync>>,
    pub(crate) on_after_member_commit: Option<std::sync::Arc<dyn Fn(usize) + Send + Sync>>,
    /// Called with the sweep evaluation count right after each sweep member
    /// evaluation, before the cancellation poll (for example to trip a token).
    pub(crate) on_sweep_member_evaluated: Option<std::sync::Arc<dyn Fn(usize) + Send + Sync>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TopoSweepOutcome {
    Settled,
    HandedBack,
    /// Handed back with the request's cancel token tripped, either source,
    /// whether the trip caused the hand-back or arrived after the last member
    /// poll (the sweep then handed back for another reason, such as a live
    /// cycle). The caller must fail the request at once, with the
    /// post-pass-1 state standing, before any frontier pass.
    Cancelled,
}

const SWEEP_EVAL_BUDGET_FACTOR: usize = 4;
const SWEEP_VISIT_BUDGET_FACTOR: usize = 32;
const SWEEP_UNDO_BUDGET_BYTES: usize = 64 * 1024 * 1024;
const UNDO_ENTRY_FIXED_BYTES: usize = 64;

/// Charges `cost` visits against `budget`: adds it to `*spent` and returns
/// `true` when the total stays within the budget; returns `false`, leaving
/// `*spent` unchanged, when it would exceed the budget or overflow `usize`
/// (a `usize::MAX` budget cannot wrap). Every sweep visit charge uses it.
#[inline]
#[must_use]
fn charge_visits(spent: &mut usize, budget: usize, cost: usize) -> bool {
    match spent.checked_add(cost) {
        Some(total) if total <= budget => {
            *spent = total;
            true
        }
        _ => false,
    }
}

#[inline]
fn estimate_literal_bytes(value: &LiteralValue) -> usize {
    match value {
        LiteralValue::Text(s) => s.len(),
        LiteralValue::Error(e) => e.message().map_or(0, str::len),
        _ => 0,
    }
}

struct EvaluatedUndoEntry {
    member_idx: usize,
    cell: CellRef,
    derived_format: Option<FormatId>,
    out_edges: Vec<u32>,
    last_value: LiteralValue,
    pos: i64,
    changed: bool,
}

struct CommittedUndoEntry {
    vertex: VertexId,
    graph_value: Option<ValueRef>,
    overlay_loc: Option<MemberOverlayLoc>,
    overlay_value: Option<OverlayValue>,
    overlay_format: Option<FormatId>,
}

impl<R: EvaluationContext> Engine<R> {
    /// Whether the request's caller token has tripped: the SCC task's own flag
    /// (what the frontier's pass-boundary checks read) or the request's
    /// active token (what [`Engine::live_cancellation_after_work`] reads).
    pub(super) fn scc_topo_cancel_requested(&self, cancel_flag: Option<&AtomicBool>) -> bool {
        cancel_flag.is_some_and(|flag| flag.load(Ordering::Relaxed))
            || self
                .active_cancel_flag
                .as_ref()
                .is_some_and(|cancel| cancel.is_cancelled())
    }

    /// Request-level eligibility check (D2). Runs out-of-line before any gate
    /// work or pass-1 format tracking so bypassed requests do today's work
    /// only.
    ///
    /// A cancel token that has not tripped does not by itself keep a request
    /// out of the sweep: the sweep polls it after every member evaluation and
    /// hands back on a trip. Its presence can still change the result where a
    /// built-in refuses a step only when a token is present (`REGEXEXTRACT`
    /// refuses an oversized search under a caller token's per-search bound):
    /// the sweep then hands back and the frontier's result stands, where a
    /// request without a token could stay on the sweep. Deadlines and work
    /// limits still bypass, because a hand-back would discard finished work,
    /// which a deadline must not do (see
    /// [`Engine::live_cancellation_after_work`]).
    #[inline(never)]
    pub(super) fn scc_topo_request_eligible(
        &self,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<(), TopoBypassReason> {
        #[cfg(feature = "test-support")]
        if self.topo_sweep_debug.force_frontier {
            return Err(TopoBypassReason::ForcedFrontier);
        }
        #[cfg(test)]
        if self.topo_test_hooks.force_frontier {
            return Err(TopoBypassReason::ForcedFrontier);
        }
        if self.scc_topo_cancel_requested(cancel_flag) {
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

    /// [`Engine::effective_format_id`] for a cell, through the indexed
    /// `SheetId` lookup instead of a by-name scan of the sheets.
    fn scc_topo_effective_format(&self, cell: CellRef) -> Option<FormatId> {
        self.arrow_sheet_by_id(cell.sheet_id)
            .and_then(|arrow| arrow.format_id(cell.coord.row() as usize, cell.coord.col() as usize))
            .or_else(|| self.derived_formats.get(&cell))
    }

    /// Snapshot effective formats for every cell member after pass 1. Taken
    /// only by the group gate, for groups that are stale after pass 1.
    fn scc_topo_snapshot_effective_formats(&self, members: &[SccMember]) -> Vec<Option<FormatId>> {
        members
            .iter()
            .map(|m| self.scc_topo_effective_format(m.cell?))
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
    /// readiness, and post-pass-1 format-only staleness. Called only for an
    /// acyclic group with a member value-stale or format-only-stale after
    /// pass 1; an already-settled group skips it.
    ///
    /// `pass1_format_changed` holds, per member, whether its effective format
    /// changed during pass 1 (`None` when pass 1 did not track it).
    #[inline(never)]
    pub(super) fn scc_topo_group_eligible(
        &self,
        task: &SccTask,
        pass1_format_changed: Option<&[bool]>,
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

        // 6. Format-only staleness check (part 3): a member whose value did not
        //    change in pass 1 but whose effective format did, read by a member
        //    that ran before it, bypasses.
        if pass1_format_changed.is_some_and(|fmt| task.any_format_only_stale_after_pass1(fmt)) {
            return Err(TopoBypassReason::FormatOnlyStale);
        }

        // 7. Post-pass-1 effective formats, the sweep's baseline for detecting
        //    format-only changes during the sweep.
        let post_pass1_formats = self.scc_topo_snapshot_effective_formats(&task.members);

        Ok(TopoGatePlan {
            mirroring_active,
            member_locs,
            touched_chunks,
            post_pass1_formats,
        })
    }

    /// Topological sweep and checked-write hand-back (parts 3–4).
    ///
    /// Runs stale members in live-topological order using checked replace-only
    /// overlay writes, pre-charged budgets, early cutoff, release end checks
    /// with per-overlay fold counters, and exact two-tier rollback (poisoning
    /// the engine if an undo write is ever refused).
    #[inline(never)]
    pub(super) fn scc_topo_try_sweep(
        &mut self,
        task: &mut SccTask,
        plan: TopoGatePlan,
        cancel_flag: Option<&AtomicBool>,
    ) -> TopoSweepOutcome {
        let n = task.members.len();
        debug_assert!(task.any_stale_after_pass1());

        #[cfg(test)]
        let pass1_evals = task.member_evaluations;
        #[cfg(test)]
        let lookup_hits_before_sweep = self.lookup_index_cache.report().hits;
        #[cfg(test)]
        let criteria_hits_before_sweep = self.criteria_mask_cache.hits();

        #[cfg(test)]
        if let Some((idx, ref err)) = self.topo_test_hooks.inject_post_pass1_member_error
            && idx < n
        {
            let val = LiteralValue::Error(err.clone());
            task.last_value[idx] = val.clone();
            self.graph
                .update_vertex_value_ref(task.members[idx].vertex, &val);
        }

        #[cfg(test)]
        let mut oracle_before = self
            .topo_test_hooks
            .verify_rollback_oracle
            .then(|| PostPass1OracleSnapshot::capture(self, task));

        // The request's function-limit latch before any speculative work.
        // With a caller token, a built-in may latch a trip by itself even
        // though the token never trips (`REGEXEXTRACT` refuses an oversized
        // search). Every hand-back restores this state, so a trip caused only
        // by a call the sweep made and then discarded cannot fail the request;
        // if the frontier makes the same call, it trips again on its own.
        let trip_state_before = self
            .request_limits
            .as_ref()
            .map(|limits| limits.trip_state());

        let pass1_analysis = task
            .cached_analysis
            .take()
            .expect("pass-1 live graph analysis initialized");
        // Pass 1 already populated `task.edges_buf` in `classify_if_needed()` with
        // zero excluded members; take `E_1` in O(1) with no pre-budget scan.
        let pass1_edges: usize = task.edges_buf.len();
        let mut current_edges = pass1_edges;

        #[cfg(test)]
        let eval_budget = self
            .topo_test_hooks
            .eval_budget_override
            .unwrap_or_else(|| n.saturating_mul(SWEEP_EVAL_BUDGET_FACTOR));
        #[cfg(not(test))]
        let eval_budget = n.saturating_mul(SWEEP_EVAL_BUDGET_FACTOR);

        #[cfg(test)]
        let visit_budget = self
            .topo_test_hooks
            .visit_budget_override
            .unwrap_or_else(|| {
                n.saturating_add(pass1_edges)
                    .saturating_mul(SWEEP_VISIT_BUDGET_FACTOR)
            });
        #[cfg(not(test))]
        let visit_budget = n
            .saturating_add(pass1_edges)
            .saturating_mul(SWEEP_VISIT_BUDGET_FACTOR);

        #[cfg(test)]
        let undo_budget = self
            .topo_test_hooks
            .undo_budget_override
            .unwrap_or(SWEEP_UNDO_BUDGET_BYTES);
        #[cfg(not(test))]
        let undo_budget = SWEEP_UNDO_BUDGET_BYTES;

        #[cfg(test)]
        let sweep_cap = self
            .topo_test_hooks
            .sweep_cap_override
            .unwrap_or_else(|| n.saturating_add(2));
        #[cfg(not(test))]
        let sweep_cap = n.saturating_add(2);

        #[cfg(test)]
        let force_handback_after = self.topo_test_hooks.force_handback_after;
        #[cfg(all(test, feature = "test-support"))]
        let force_handback_after =
            force_handback_after.or(self.topo_sweep_debug.force_handback_after);
        #[cfg(all(not(test), feature = "test-support"))]
        let force_handback_after = self.topo_sweep_debug.force_handback_after;

        // Per-member sweep buffers stay empty until the setup pre-charge passes on
        // entry to `'sweep_loop`, so no O(n) scan or zero-fill runs before charging.
        let mut ran_at: Vec<u64> = Vec::new();
        let mut changed_at: Vec<u64> = Vec::new();
        let mut setup_seeded = false;
        let mut step: u64 = (n as u64) + 1;

        let mut current_eff_formats = plan.post_pass1_formats;
        let mut rank: Vec<usize> = Vec::new();
        let mut current_analysis: Option<LiveGraphAnalysis> = None;

        let mut evaluated_saved: Vec<bool> = Vec::new();
        let mut committed_saved: Vec<bool> = Vec::new();
        let mut evaluated_undo: Vec<EvaluatedUndoEntry> = Vec::new();
        let mut committed_undo: Vec<CommittedUndoEntry> = Vec::new();

        let mut sweep_evals = 0usize;
        let mut sweep_visits = 0usize;
        let mut undo_bytes = 0usize;
        let mut sweeps = 0usize;
        #[cfg(test)]
        let mut reclassifications = 0usize;
        let mut commit_write_count = 0usize;
        #[cfg(test)]
        let mut last_stale_remaining = 0usize;
        #[cfg(test)]
        let mut last_folds_during_sweep = 0u64;

        let reason: TopoFallbackReason = 'sweep_loop: loop {
            if !setup_seeded {
                // Pre-charge the single-pass setup scan (`n` visits) before allocating
                // per-member buffers or seeding staleness timestamps from pass 1's exact
                // frontier rule `changed[t] && (pos[i] < 0 || (pos[t] >= 0 && pos[i] < pos[t]))`.
                // (`E_1` was read in O(1) from pass 1's `task.edges_buf.len()`.)
                if !charge_visits(&mut sweep_visits, visit_budget, n) {
                    break 'sweep_loop TopoFallbackReason::VisitBudget;
                }
                ran_at.reserve_exact(n);
                changed_at.reserve_exact(n);
                for (&p, &ch) in task.pos.iter().zip(&task.changed) {
                    let r = if p >= 0 { (p as u64) + 1 } else { 0 };
                    ran_at.push(r);
                    changed_at.push(if ch { r } else { 0 });
                }
                rank.resize(n, 0);
                evaluated_saved.resize(n, false);
                committed_saved.resize(n, false);
                setup_seeded = true;
            }

            if sweeps >= sweep_cap {
                break 'sweep_loop TopoFallbackReason::SweepCap;
            }

            // Pre-charge rank building (n visits) before touching `rank`.
            if !charge_visits(&mut sweep_visits, visit_budget, n) {
                break 'sweep_loop TopoFallbackReason::VisitBudget;
            }

            let topo: &[u32] = current_analysis
                .as_ref()
                .map_or(pass1_analysis.topo.as_slice(), |a| a.topo.as_slice());
            for (r, &member) in topo.iter().enumerate() {
                rank[member as usize] = r;
            }
            sweeps += 1;

            let mut back_edge_found = false;
            for idx_in_topo in 0..n {
                let i = current_analysis
                    .as_ref()
                    .map_or(pass1_analysis.topo[idx_in_topo], |a| a.topo[idx_in_topo])
                    as usize;

                // Pre-charge member visit (1) + staleness scan (out_edges[i].len()).
                let scan_cost = 1usize.saturating_add(task.out_edges[i].len());
                if !charge_visits(&mut sweep_visits, visit_budget, scan_cost) {
                    break 'sweep_loop TopoFallbackReason::VisitBudget;
                }

                let is_stale = task.out_edges[i]
                    .iter()
                    .any(|&t| changed_at[t as usize] > ran_at[i]);
                if !is_stale {
                    continue;
                }

                // Pre-charge evaluation budget before running member `i`.
                if sweep_evals >= eval_budget {
                    break 'sweep_loop TopoFallbackReason::EvalBudget;
                }

                let cell = task.members[i]
                    .cell
                    .expect("eligible sweep member is a cell formula");
                let vertex = task.members[i].vertex;
                let formula = task.members[i].formula;

                // Pre-charge evaluated undo entry from borrowed data before cloning or evaluating.
                if !evaluated_saved[i] {
                    let est = UNDO_ENTRY_FIXED_BYTES
                        .saturating_add(task.out_edges[i].len().saturating_mul(4))
                        .saturating_add(estimate_literal_bytes(&task.last_value[i]));
                    if undo_bytes.saturating_add(est) > undo_budget {
                        break 'sweep_loop TopoFallbackReason::UndoBudget;
                    }
                    undo_bytes += est;
                    let old_derived_format = self.derived_formats.get(&cell);
                    evaluated_undo.push(EvaluatedUndoEntry {
                        member_idx: i,
                        cell,
                        derived_format: old_derived_format,
                        out_edges: task.out_edges[i].clone(),
                        last_value: task.last_value[i].clone(),
                        pos: task.pos[i],
                        changed: task.changed[i],
                    });
                    evaluated_saved[i] = true;
                }

                // Evaluate member `i` without committing yet. Its raw (not yet
                // deduplicated) edge records are capped at the remaining visit
                // budget, so a member that reads the same members many times
                // cannot build an unbounded buffer before it is charged.
                task.collector.begin_member_with_raw_limit(
                    i as u32,
                    visit_budget.saturating_sub(sweep_visits),
                );
                sweep_evals += 1;
                #[cfg(any(test, feature = "benchmark_internal"))]
                {
                    task.member_evaluations += 1;
                }
                let value = {
                    let ctx = SccRecordingContext::new(&*self, &task.collector);
                    match self.evaluate_vertex_recorded(
                        vertex,
                        Some(cell),
                        formula,
                        &ctx,
                        &task.collector,
                    ) {
                        Ok(v) => v,
                        Err(e) => LiteralValue::Error(e),
                    }
                };

                #[cfg(test)]
                if let Some(cb) = &self.topo_test_hooks.on_sweep_member_evaluated {
                    cb(sweep_evals);
                }

                // Post-work cancellation boundary, as in
                // `live_cancellation_after_work`: a value computed across a
                // trip is not a result. Hand back before committing it; the
                // caller then fails the request at once, before any frontier
                // pass, with the post-pass-1 state standing (completed passes
                // stand). It does not rely on the frontier's pass-boundary
                // check, which reads only the task's own flag.
                if self.scc_topo_cancel_requested(cancel_flag) {
                    task.collector.discard_current_edges();
                    break 'sweep_loop TopoFallbackReason::Cancelled;
                }

                // Check function-limit errors FIRST so a resource stop never
                // becomes an array fallback (part 4).
                if self.function_limit_error().is_some() {
                    task.collector.discard_current_edges();
                    break 'sweep_loop TopoFallbackReason::EvalBudget;
                }

                // Any array result (multi-cell or 1×1) stops the sweep BEFORE commit.
                if matches!(value, LiteralValue::Array(_)) {
                    task.collector.discard_current_edges();
                    break 'sweep_loop TopoFallbackReason::ArrayResult;
                }

                // Charge the raw edge records before copying, sorting and
                // deduplicating them. A record refused by the cap means the
                // member read past the remaining visit budget.
                let Some(raw_edges) = task.collector.raw_edge_count() else {
                    task.collector.discard_current_edges();
                    break 'sweep_loop TopoFallbackReason::VisitBudget;
                };
                // Within the cap, so this charge fits; checked all the same.
                if !charge_visits(&mut sweep_visits, visit_budget, raw_edges) {
                    task.collector.discard_current_edges();
                    break 'sweep_loop TopoFallbackReason::VisitBudget;
                }

                // Finish recording live edges and keep `current_edges` exact.
                let old_edge_len = task.out_edges[i].len();
                let _ = task.collector.finish_member_targets(&mut task.out_edges[i]);
                current_edges = current_edges - old_edge_len + task.out_edges[i].len();

                // Commit write through `Overlay::replace_point` (never `write_computed_cell_0based`).
                let commit_idx_this = commit_write_count;
                if plan.mirroring_active {
                    let loc = plan.member_locs[i].expect("member overlay location recorded");

                    // Fault injection hook: remove this member's point right before `replace_point`
                    // and mirror that single removal in the test oracle snapshot.
                    #[cfg(test)]
                    if self.topo_test_hooks.inject_missing_point_before_write_idx
                        == Some(commit_idx_this)
                    {
                        let removed_bytes = self
                            .arrow_sheet_by_id_mut(loc.sheet_id)
                            .and_then(|s| s.columns.get_mut(loc.col0))
                            .and_then(|c| c.chunk_mut(loc.chunk_idx))
                            .map_or(0, |ch| ch.computed_overlay.debug_remove_point(loc.in_off));
                        self.adjust_computed_overlay_bytes(-(removed_bytes as isize));
                        if let Some(snap) = oracle_before.as_mut() {
                            snap.apply_injected_point_removal(
                                loc.sheet_id,
                                loc.col0,
                                loc.chunk_idx,
                                loc.in_off,
                                removed_bytes,
                            );
                        }
                    }

                    // Pre-charge committed undo entry from BORROWED overlay point before mutating.
                    if !committed_saved[i] {
                        let borrowed_point_est = self
                            .arrow_sheet_by_id(loc.sheet_id)
                            .and_then(|s| s.columns.get(loc.col0))
                            .and_then(|c| c.chunk(loc.chunk_idx))
                            .and_then(|ch| ch.computed_overlay.raw_point(loc.in_off))
                            .map(Overlay::point_estimate_bytes);
                        let Some(ov_est) = borrowed_point_est else {
                            break 'sweep_loop TopoFallbackReason::OverlayPointMissing;
                        };
                        let est = UNDO_ENTRY_FIXED_BYTES.saturating_add(ov_est);
                        if undo_bytes.saturating_add(est) > undo_budget {
                            break 'sweep_loop TopoFallbackReason::UndoBudget;
                        }
                        undo_bytes += est;
                    }

                    let fmt = self.derived_formats.get(&cell);
                    let replace_res = self.arrow_sheet_by_id_mut(loc.sheet_id).and_then(|asheet| {
                        let ov = Self::literal_to_overlay_value(&value, asheet.date_system);
                        let ch = asheet.columns.get_mut(loc.col0)?.chunk_mut(loc.chunk_idx)?;
                        Some(ch.computed_overlay.replace_point(loc.in_off, ov, fmt))
                    });
                    match replace_res {
                        Some(Ok((old_ov, old_fmt, delta_bytes))) => {
                            self.adjust_computed_overlay_bytes(delta_bytes);
                            let old_graph_ref = self.graph.raw_vertex_value_ref(vertex);
                            self.graph.update_vertex_value_ref(vertex, &value);
                            if !committed_saved[i] {
                                committed_undo.push(CommittedUndoEntry {
                                    vertex,
                                    graph_value: old_graph_ref,
                                    overlay_loc: Some(loc),
                                    overlay_value: Some(old_ov),
                                    overlay_format: old_fmt,
                                });
                                committed_saved[i] = true;
                            }
                        }
                        Some(Err(NotReplaceable)) | None => {
                            break 'sweep_loop TopoFallbackReason::OverlayPointMissing;
                        }
                    }
                } else {
                    if !committed_saved[i] {
                        let est = UNDO_ENTRY_FIXED_BYTES;
                        if undo_bytes.saturating_add(est) > undo_budget {
                            break 'sweep_loop TopoFallbackReason::UndoBudget;
                        }
                        undo_bytes += est;
                    }
                    let old_graph_ref = self.graph.raw_vertex_value_ref(vertex);
                    self.graph.update_vertex_value_ref(vertex, &value);
                    if !committed_saved[i] {
                        committed_undo.push(CommittedUndoEntry {
                            vertex,
                            graph_value: old_graph_ref,
                            overlay_loc: None,
                            overlay_value: None,
                            overlay_format: None,
                        });
                        committed_saved[i] = true;
                    }
                }

                commit_write_count += 1;
                #[cfg(test)]
                if let Some((target_idx, non_member_off)) =
                    self.topo_test_hooks.inject_fold_non_member_after_write
                    && commit_idx_this == target_idx
                    && let Some(loc) = plan.member_locs[i]
                    && let Some(delta) = self
                        .arrow_sheet_by_id_mut(loc.sheet_id)
                        .and_then(|s| s.columns.get_mut(loc.col0))
                        .and_then(|c| c.chunk_mut(loc.chunk_idx))
                        .map(|ch| {
                            ch.computed_overlay
                                .set_scalar(non_member_off, OverlayValue::Number(99.0))
                        })
                {
                    self.adjust_computed_overlay_bytes(delta);
                }
                #[cfg(test)]
                if let Some(cb) = &self.topo_test_hooks.on_after_member_commit {
                    cb(commit_write_count);
                }

                let value_changed = task.last_value[i] != value;
                let new_eff_fmt = self.scc_topo_effective_format(cell);
                let fmt_changed = new_eff_fmt != current_eff_formats[i];

                task.last_value[i] = value;
                task.changed[i] = value_changed;

                // Format-only change without a value change hands back (part 3).
                if !value_changed && fmt_changed {
                    break 'sweep_loop TopoFallbackReason::FormatOnlyChange;
                }

                current_eff_formats[i] = new_eff_fmt;
                step += 1;
                ran_at[i] = step;
                if value_changed {
                    changed_at[i] = step;
                }

                // Forced hand-back debug/test switch (after `k` sweep evaluations).
                #[cfg(any(test, feature = "test-support"))]
                if force_handback_after.is_some_and(|k| sweep_evals >= k) {
                    break 'sweep_loop TopoFallbackReason::ForcedHandback;
                }

                // Pre-charge rank check over member `i`'s current targets.
                let rank_cost = task.out_edges[i].len();
                if !charge_visits(&mut sweep_visits, visit_budget, rank_cost) {
                    break 'sweep_loop TopoFallbackReason::VisitBudget;
                }

                let my_rank = rank[i];
                if task.out_edges[i]
                    .iter()
                    .any(|&t| rank[t as usize] >= my_rank)
                {
                    back_edge_found = true;
                    break;
                }
            }

            if back_edge_found {
                // Pre-charge Tarjan reclassification (`n + E`) before running it.
                let tarjan_cost = n.saturating_add(current_edges);
                if !charge_visits(&mut sweep_visits, visit_budget, tarjan_cost) {
                    break 'sweep_loop TopoFallbackReason::VisitBudget;
                }

                task.edges_buf.clear();
                for (i, outs) in task.out_edges.iter().enumerate() {
                    for &t in outs {
                        task.edges_buf.push((i as u32, t));
                    }
                }
                let next_analysis = analyze_live_graph(n, &task.edges_buf);
                #[cfg(test)]
                {
                    reclassifications += 1;
                }
                if next_analysis.cycle_count > 0 {
                    break 'sweep_loop TopoFallbackReason::LiveCycleMidSweep;
                }
                current_analysis = Some(next_analysis);
                continue 'sweep_loop;
            }

            // Full sweep completed without a back-edge: run release end checks.
            #[cfg(test)]
            if self.topo_test_hooks.inject_real_staleness_before_end_check
                && let Some(&target) = task.out_edges.iter().find_map(|outs| outs.first())
            {
                changed_at[target as usize] = step + 1;
            }

            // Pre-charge final release end checks: staleness scan (`n + E`) plus
            // touched-chunk fold-counter scan (`plan.touched_chunks.len()`).
            let end_scan_cost = n
                .saturating_add(current_edges)
                .saturating_add(plan.touched_chunks.len());
            if !charge_visits(&mut sweep_visits, visit_budget, end_scan_cost) {
                break 'sweep_loop TopoFallbackReason::VisitBudget;
            }
            let _ = sweep_visits;

            // Release end check: verify every original touched chunk still exists with
            // exact post-pass-1 `fold_count` BEFORE considering either Settled or HandedBack.
            // A fold, missing chunk, or decreased counter leaves an unrestorable physical
            // representation and MUST poison the engine rather than handing back.
            if let Some(mismatch) = self.verify_touched_chunks_unfolded(&plan.touched_chunks) {
                self.poison_on_chunk_fold_mismatch("end check", mismatch);
            }

            let mut stale_remaining = 0usize;
            for i in 0..n {
                if task.out_edges[i]
                    .iter()
                    .any(|&t| changed_at[t as usize] > ran_at[i])
                {
                    stale_remaining += 1;
                }
            }

            #[cfg(test)]
            {
                last_stale_remaining = stale_remaining;
                last_folds_during_sweep = 0;
            }

            if stale_remaining > 0 {
                break 'sweep_loop TopoFallbackReason::EndCheckFailed;
            }

            // Debug-only acyclicity invariant check (compiled out in release builds;
            // excluded from production visit budgets).
            #[cfg(debug_assertions)]
            {
                task.edges_buf.clear();
                for (i, outs) in task.out_edges.iter().enumerate() {
                    for &t in outs {
                        task.edges_buf.push((i as u32, t));
                    }
                }
                let verify = analyze_live_graph(n, &task.edges_buf);
                debug_assert_eq!(
                    verify.cycle_count, 0,
                    "successful topological sweep must end acyclic"
                );
            }

            // Success: the undo log is dropped. No cancellation poll here: a
            // token that trips after the last member poll is decided by the
            // post-work boundary in `evaluate_scc_unit`, which fails the
            // request with the settled values standing, as a frontier's
            // completed passes do.
            task.passes += sweeps;
            task.cached_analysis = Some(current_analysis.unwrap_or(pass1_analysis));
            task.edges_changed = false;
            task.collector.clear_current();

            #[cfg(test)]
            self.topo_scc_records.push(TopoSccRecord {
                members: n,
                request_bypassed: false,
                format_snapshot_taken: true,
                gate_ran: true,
                eligible: true,
                bypass_reason: None,
                already_settled: false,
                sweep_attempted: true,
                sweep_succeeded: true,
                fallback_reason: None,
                pass1_evals,
                pass1_edges,
                setup_scan_ran: setup_seeded,
                sweeps,
                sweep_evals,
                sweep_visits,
                peak_undo_bytes: undo_bytes,
                reclassifications,
                committed_writes_undone: 0,
                evaluated_entries_undone: 0,
                folds_during_sweep: 0,
                folds_during_undo: 0,
                stale_remaining,
                sweep_lookup_cache_hits: self
                    .lookup_index_cache
                    .report()
                    .hits
                    .saturating_sub(lookup_hits_before_sweep),
                sweep_criteria_cache_hits: self
                    .criteria_mask_cache
                    .hits()
                    .saturating_sub(criteria_hits_before_sweep),
                post_handback_lookup_cache_hits: 0,
                post_handback_criteria_cache_hits: 0,
                rollback_oracle_checked: false,
                rollback_oracle_diff: None,
                rollback_oracle_before: None,
            });
            return TopoSweepOutcome::Settled;
        };

        // ── Hand-back guard (mandatory safety cleanup, outside the speculative visit cap):
        // on EVERY hand-back exit — regardless of whether speculation stopped on a budget —
        // require the original set of touched chunks and exact per-overlay fold-counter
        // equality with post-pass-1 values before attempting rollback or resuming the
        // frontier. A fold, missing chunk, or decreased counter poisons the engine.
        #[cfg(test)]
        if self
            .topo_test_hooks
            .inject_decrease_fold_count_before_handback
            && let Some(tc) = plan.touched_chunks.first()
            && let Some(ch) = self
                .arrow_sheet_by_id_mut(tc.sheet_id)
                .and_then(|s| s.columns.get_mut(tc.col0))
                .and_then(|c| c.chunk_mut(tc.chunk_idx))
        {
            let dec = tc.fold_count_before.saturating_sub(1);
            ch.computed_overlay.debug_set_fold_count(dec);
        }
        #[cfg(test)]
        if self
            .topo_test_hooks
            .inject_remove_touched_chunk_before_handback
            && let Some(tc) = plan.touched_chunks.first()
            && let Some(col) = self
                .arrow_sheet_by_id_mut(tc.sheet_id)
                .and_then(|s| s.columns.get_mut(tc.col0))
        {
            if tc.chunk_idx < col.chunks.len() {
                col.chunks.truncate(tc.chunk_idx);
            } else {
                col.sparse_chunks.remove(&tc.chunk_idx);
            }
        }
        if let Some(mismatch) = self.verify_touched_chunks_unfolded(&plan.touched_chunks) {
            self.poison_on_chunk_fold_mismatch("pre-undo hand-back guard", mismatch);
        }

        // ── Hand-back: restore committed writes through `replace_point`, then
        // drop newly-allocated empty format maps, then restore evaluated state.
        #[cfg(test)]
        let committed_writes_undone = committed_undo.len();
        #[cfg(test)]
        let evaluated_entries_undone = evaluated_undo.len();

        #[cfg(test)]
        let fold_counts_before_undo: Vec<u64> = plan
            .touched_chunks
            .iter()
            .map(|tc| {
                self.arrow_sheet_by_id(tc.sheet_id)
                    .and_then(|s| s.columns.get(tc.col0))
                    .and_then(|c| c.chunk(tc.chunk_idx))
                    .map_or(0, |ch| ch.computed_overlay.fold_count())
            })
            .collect();

        for (undo_idx, entry) in committed_undo.into_iter().rev().enumerate() {
            if let Some(loc) = entry.overlay_loc {
                // Fault injection: remove this entry's point so the real
                // `replace_point` below refuses the undo write. A removal
                // leaves `fold_count` unchanged, so the pre-undo guard that
                // already passed stays valid.
                #[cfg(test)]
                if self.topo_test_hooks.inject_refuse_undo_write_idx == Some(undo_idx) {
                    let removed_bytes = self
                        .arrow_sheet_by_id_mut(loc.sheet_id)
                        .and_then(|s| s.columns.get_mut(loc.col0))
                        .and_then(|c| c.chunk_mut(loc.chunk_idx))
                        .map_or(0, |ch| ch.computed_overlay.debug_remove_point(loc.in_off));
                    self.adjust_computed_overlay_bytes(-(removed_bytes as isize));
                }
                let _ = undo_idx;
                let old_ov = entry
                    .overlay_value
                    .expect("committed overlay entry holds previous value");
                let undo_res = self
                    .arrow_sheet_by_id_mut(loc.sheet_id)
                    .and_then(|asheet| asheet.columns.get_mut(loc.col0)?.chunk_mut(loc.chunk_idx))
                    .map(|ch| {
                        ch.computed_overlay
                            .replace_point(loc.in_off, old_ov, entry.overlay_format)
                    });
                match undo_res {
                    Some(Ok((_, _, undo_delta))) => {
                        self.adjust_computed_overlay_bytes(undo_delta);
                    }
                    Some(Err(NotReplaceable)) | None => {
                        self.poisoned.store(true, Ordering::Release);
                        panic!(
                            "internal invariant failure: refused undo write during SCC topological sweep rollback"
                        );
                    }
                }
            }
            self.graph
                .restore_vertex_value_ref(entry.vertex, entry.graph_value);
        }

        for tc in &plan.touched_chunks {
            if !tc.had_format_map
                && let Some(ch) = self
                    .arrow_sheet_by_id_mut(tc.sheet_id)
                    .and_then(|s| s.columns.get_mut(tc.col0))
                    .and_then(|c| c.chunk_mut(tc.chunk_idx))
            {
                ch.computed_overlay.drop_format_map_if_empty();
            }
        }

        for entry in evaluated_undo.into_iter().rev() {
            self.derived_formats.set(entry.cell, entry.derived_format);
            task.out_edges[entry.member_idx] = entry.out_edges;
            task.last_value[entry.member_idx] = entry.last_value;
            task.pos[entry.member_idx] = entry.pos;
            task.changed[entry.member_idx] = entry.changed;
        }

        // Discard any function-limit trip the speculative work latched.
        if let (Some(limits), Some(state)) = (self.request_limits.as_ref(), trip_state_before) {
            limits.restore_trip_state(state);
        }

        task.cached_analysis = Some(pass1_analysis);
        task.edges_changed = false;
        task.passes = 1;
        task.collector.clear_current();

        // Post-undo guard (mandatory safety cleanup, outside the speculative visit cap):
        // unconditionally confirm no touched chunk vanished or changed fold count during
        // rollback before handing control back to the frontier.
        if let Some(mismatch) = self.verify_touched_chunks_unfolded(&plan.touched_chunks) {
            self.poison_on_chunk_fold_mismatch("post-undo hand-back guard", mismatch);
        }

        #[cfg(test)]
        {
            let mut folds_during_undo = 0u64;
            for (tc, before) in plan.touched_chunks.iter().zip(fold_counts_before_undo) {
                let now = self
                    .arrow_sheet_by_id(tc.sheet_id)
                    .and_then(|s| s.columns.get(tc.col0))
                    .and_then(|c| c.chunk(tc.chunk_idx))
                    .map_or(0, |ch| ch.computed_overlay.fold_count());
                folds_during_undo = folds_during_undo.saturating_add(now.saturating_sub(before));
            }
            let (rollback_oracle_checked, rollback_oracle_diff, rollback_oracle_before) =
                if let Some(before) = oracle_before {
                    let after = PostPass1OracleSnapshot::capture(self, task);
                    let diff = before.diff(&after);
                    (true, diff, Some(before))
                } else {
                    (false, None, None)
                };
            self.topo_scc_records.push(TopoSccRecord {
                members: n,
                request_bypassed: false,
                format_snapshot_taken: true,
                gate_ran: true,
                eligible: true,
                bypass_reason: None,
                already_settled: false,
                sweep_attempted: true,
                sweep_succeeded: false,
                fallback_reason: Some(reason),
                pass1_evals,
                pass1_edges,
                setup_scan_ran: setup_seeded,
                sweeps,
                sweep_evals,
                sweep_visits,
                peak_undo_bytes: undo_bytes,
                reclassifications,
                committed_writes_undone,
                evaluated_entries_undone,
                folds_during_sweep: last_folds_during_sweep,
                folds_during_undo,
                stale_remaining: last_stale_remaining,
                sweep_lookup_cache_hits: self
                    .lookup_index_cache
                    .report()
                    .hits
                    .saturating_sub(lookup_hits_before_sweep),
                sweep_criteria_cache_hits: self
                    .criteria_mask_cache
                    .hits()
                    .saturating_sub(criteria_hits_before_sweep),
                post_handback_lookup_cache_hits: 0,
                post_handback_criteria_cache_hits: 0,
                rollback_oracle_checked,
                rollback_oracle_diff,
                rollback_oracle_before,
            });
        }

        // After every successful rollback, whatever the reason, check both
        // token sources before the caller enters the frontier: a token can
        // trip after the last member poll (for example from a commit) and
        // the sweep then hand back for another reason. The frontier's own
        // pass-boundary check reads only `cancel_flag`, so without this a
        // request whose token is only in `active_cancel_flag` would run
        // frontier passes (and could stamp `#CIRC!`) before failing.
        if reason == TopoFallbackReason::Cancelled || self.scc_topo_cancel_requested(cancel_flag) {
            TopoSweepOutcome::Cancelled
        } else {
            TopoSweepOutcome::HandedBack
        }
    }

    /// Require every original touched chunk to remain present with exact
    /// post-pass-1 `fold_count` equality (missing chunk, increased counter, or
    /// decreased counter is a mismatch).
    fn verify_touched_chunks_unfolded(
        &self,
        touched_chunks: &[TouchedChunkInfo],
    ) -> Option<(SheetId, usize, usize, u64, Option<u64>)> {
        for tc in touched_chunks {
            let observed = self
                .arrow_sheet_by_id(tc.sheet_id)
                .and_then(|s| s.columns.get(tc.col0))
                .and_then(|c| c.chunk(tc.chunk_idx))
                .map(|ch| ch.computed_overlay.fold_count());
            if observed != Some(tc.fold_count_before) {
                return Some((
                    tc.sheet_id,
                    tc.col0,
                    tc.chunk_idx,
                    tc.fold_count_before,
                    observed,
                ));
            }
        }
        None
    }

    #[cold]
    fn poison_on_chunk_fold_mismatch(
        &self,
        stage: &str,
        mismatch: (SheetId, usize, usize, u64, Option<u64>),
    ) -> ! {
        let (sheet_id, col0, chunk_idx, expected, observed) = mismatch;
        self.poisoned.store(true, Ordering::Release);
        panic!(
            "internal invariant failure: touched overlay chunk (sheet={sheet_id}, col={col0}, chunk={chunk_idx}) \
             changed fold state during SCC topological sweep {stage} (expected fold_count=Some({expected}), observed={observed:?})"
        );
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
    pub(crate) spill_registrations: Vec<crate::engine::graph::SpillRegistrationSnapshot>,
    pub(crate) task: PostPass1TaskDump,
}

#[cfg(test)]
impl PostPass1OracleSnapshot {
    /// Mirror a single fault-injected point removal into the expected post-pass-1
    /// snapshot so the missing-point fault-injection test can assert exact raw
    /// parity with that one point absent and no replacement created.
    pub(crate) fn apply_injected_point_removal(
        &mut self,
        sheet_id: SheetId,
        col_idx: usize,
        chunk_idx: usize,
        off: usize,
        removed_bytes: usize,
    ) {
        self.computed_overlay_bytes_estimate = self
            .computed_overlay_bytes_estimate
            .saturating_sub(removed_bytes);
        if let Some((_, _, _, snap)) = self
            .overlay_chunks
            .iter_mut()
            .find(|(s, c, ch, _)| *s == sheet_id && *c == col_idx && *ch == chunk_idx)
            && let Ok(pos) = snap.points.binary_search_by_key(&off, |(o, _)| *o)
        {
            snap.points.remove(pos);
            snap.estimated_bytes = snap.estimated_bytes.saturating_sub(removed_bytes);
            let covered_by_frag = snap.fragments.iter().any(|f| match &f.encoding {
                crate::arrow_store::RawFragmentEncoding::SparseOffsets { offsets, .. } => {
                    u32::try_from(off).is_ok_and(|o| offsets.binary_search(&o).is_ok())
                }
                crate::arrow_store::RawFragmentEncoding::DenseRange { start, len, .. }
                | crate::arrow_store::RawFragmentEncoding::RunRange { start, len, .. } => {
                    off >= *start as usize && off < (*start as usize + *len as usize)
                }
            });
            if covered_by_frag {
                snap.shadowed = snap.shadowed.saturating_sub(1);
            }
        }
    }

    pub(super) fn capture<R: EvaluationContext>(engine: &Engine<R>, task: &SccTask) -> Self {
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
    fn charge_visits_refuses_over_budget_and_overflow() {
        let mut spent = 5;
        assert!(!charge_visits(&mut spent, 6, 2));
        assert_eq!(spent, 5, "a refused charge leaves the total unchanged");
        assert!(charge_visits(&mut spent, 6, 1));
        assert_eq!(spent, 6);

        // A `usize::MAX` budget cannot wrap: the sum would overflow.
        let mut spent = usize::MAX - 1;
        assert!(!charge_visits(&mut spent, usize::MAX, 2));
        assert_eq!(spent, usize::MAX - 1);
        assert!(charge_visits(&mut spent, usize::MAX, 1));
        assert_eq!(spent, usize::MAX);
    }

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
            pass1_effective_format_changed: Vec::new(),
            member_evaluations: 1,
        };
        let snap1 = PostPass1OracleSnapshot::capture(&engine, &task);
        let snap2 = PostPass1OracleSnapshot::capture(&engine, &task);
        assert_eq!(snap1.diff(&snap2), None);
        assert!(!snap1.overlay_chunks.is_empty());
    }
}
