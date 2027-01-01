//! Freshness of dynamic reads under `unified_authority` (design §8.2, M1c).
//!
//! Legacy orders a dynamic reader (INDIRECT, OFFSET) by a pre-probe that
//! evaluates it against the current, possibly stale, state, and after the
//! pass re-dirties only readers whose pre-probe changed. A reader whose real
//! target was still dirty therefore publishes a stale value, and its static
//! readers later in the pass clear their dirty bits with stale values too.
//!
//! This module enforces the freshness invariant FR for a recalculation pass:
//! - **Recording.** A dynamic reader is evaluated through a
//!   [`RecordingContext`] that logs every cell and range it resolves.
//! - **Dirty-at-read (FR2).** The reader is *stale* if a read covers a
//!   dirty formula cell other than itself, or the current spill extent of a
//!   dirty anchor (DirtyExtents). D is the engine's dirty flags.
//! - **No stale publication (FR3).** A stale reader's result is dropped at
//!   its commit (`plan_vertex_effects` plans no effects); it stays dirty and
//!   its reads become request-scoped replan hints.
//! - **Commit clears (FR2/FR5).** Any other vertex leaves D when its effects
//!   are planned, so a spill that commits later in the pass and re-dirties
//!   an already committed reader is not undone by an end-of-pass clear.
//! - **Layer barrier (FR4).** After a unit with a stale reader the pass
//!   stops; later units stay dirty and the loop replans with the hints.
//!
//! - **Late extents (FR5).** A spill commit writes its children through
//!   the graph, which re-dirties their readers; because committed vertices
//!   were cleared at their commit, a reader that ran before the spill stays
//!   dirty and the loop replans. Known extents of dirty anchors are ordered
//!   first by plan hints (DirtyExtents), so that is the exception.
//!
//! - **Observed reads (`rdi_dyn`, OR1).** A fresh dynamic reader's reads
//!   become its observed set in the authority host at commit. Plans order
//!   the reader after them (rectangle hints, no pre-probe evaluation), the
//!   demand walk follows them, and the schedule cache keys on their
//!   revision (design §8.3–8.4). The pre-probe remains for readers without
//!   an observed set (first evaluation, after an edit or a rebuild).
//!
//! Every pass of the replan loops is armed under the authority. Commit
//! granularity is legacy's (a cell in sequential layers, a phase group in
//! parallel layers); cycle units evaluate on their own recorded path and
//! their members are committed together when the unit finishes. A dynamic
//! self read is stale too: its dependency becomes a replan hint so the
//! existing cycle policy runs before a first-request numeric value can be
//! committed.

use super::Engine;
use crate::engine::authority::geom::{Rect, SYMBOL_SHEET};
use crate::engine::live_edges::{ReadLog, ReadRect, RecordingContext};
use crate::engine::scheduler::{Schedule, ScheduleUnit};
use crate::engine::vertex::VertexId;
use crate::interpreter::Interpreter;
use crate::reference::CellRef;
use crate::traits::EvaluationContext;
use formualizer_common::{ExcelError, LiteralValue};
use rustc_hash::{FxHashMap, FxHashSet};
use std::sync::Mutex;

#[cfg(test)]
#[path = "tests/observed_value_binding.rs"]
mod observed_value_binding;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EvalConfig;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::parse;

    #[test]
    fn extent_hints_without_registry_preserve_existing_dependencies() {
        let mut e = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                family_execution: false,
                ..EvalConfig::default()
            },
        );
        e.set_cell_formula("Sheet1", 1, 1, parse("=SEQUENCE(3)").unwrap())
            .unwrap();
        e.declare_fixed_array_formula("Sheet1", 1, 1, 1, 1).unwrap();
        let vertex = e
            .graph
            .get_vertex_id_for_address(&e.graph.make_cell_ref("Sheet1", 1, 1))
            .unwrap();
        assert!(!e.graph.has_spill_anchors());
        let mut deps = FxHashMap::default();
        deps.insert(vertex, vec![vertex]);
        e.freshness_extent_hints(&[vertex], &mut deps);
        assert_eq!(deps[&vertex], vec![vertex]);
    }

    #[test]
    fn extent_hints_malformed_registry_keeps_conservative_bounds() {
        let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
        e.set_cell_formula("Sheet1", 1, 1, parse("=1").unwrap())
            .unwrap();
        e.set_cell_formula("Sheet1", 1, 5, parse("=SUM(B1:C2)").unwrap())
            .unwrap();
        let first = e.graph.make_cell_ref("Sheet1", 1, 1);
        let last = e.graph.make_cell_ref("Sheet1", 2, 3);
        let anchor = e.graph.get_vertex_id_for_address(&first).unwrap();
        let reader = e
            .graph
            .get_vertex_id_for_address(&e.graph.make_cell_ref("Sheet1", 1, 5))
            .unwrap();
        e.graph
            .commit_spill_region_atomic_with_fault(anchor, vec![first, last], vec![], None)
            .unwrap();
        assert!(e.graph.spill_extent_for_anchor(anchor).is_none());
        let mut deps = FxHashMap::default();
        e.freshness_extent_hints(&[anchor, reader], &mut deps);
        assert_eq!(deps[&reader], vec![anchor]);
    }

    /// Retain existing dependencies and candidate order, even for duplicate
    /// candidates and a reader covering many anchors.
    #[test]
    fn extent_hints_many_anchors_preserve_order() {
        let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
        for row in 1..=512 {
            e.set_cell_formula("Sheet1", row, 2, parse("=SEQUENCE(1,2)").unwrap())
                .unwrap();
        }
        e.set_cell_formula("Sheet1", 1, 5, parse("=SUM(B1:C512)").unwrap())
            .unwrap();
        e.evaluate_all().unwrap();
        let vertex = |row, col| {
            e.graph
                .get_vertex_id_for_address(&e.graph.make_cell_ref("Sheet1", row, col))
                .unwrap()
        };
        let reader = vertex(1, 5);
        let mut anchors: Vec<_> = (1..=512).rev().map(|row| vertex(row, 2)).collect();
        let existing = anchors[127];
        let mut deps = FxHashMap::default();
        deps.insert(reader, vec![existing]);
        let expected: Vec<_> = std::iter::once(existing)
            .chain(anchors.iter().copied().filter(|v| *v != existing))
            .collect();
        anchors.extend_from_within(..);
        anchors.push(reader);
        e.freshness_extent_hints(&anchors, &mut deps);
        assert_eq!(deps[&reader], expected);
        e.freshness_extent_hints(&anchors, &mut deps);
        assert_eq!(deps[&reader], expected);
    }
}

/// Workers stage their observations independently. Commit and invalidation
/// always look up a single vertex, so no operation needs to lock two shards.
#[derive(Default)]
struct ReadStaging([Mutex<FxHashMap<VertexId, Vec<ReadRect>>>; 32]);

impl ReadStaging {
    fn shard(&self, vertex: VertexId) -> &Mutex<FxHashMap<VertexId, Vec<ReadRect>>> {
        &self.0[vertex.as_index() % self.0.len()]
    }

    fn shard_mut(&mut self, vertex: VertexId) -> &mut FxHashMap<VertexId, Vec<ReadRect>> {
        self.0[vertex.as_index() % self.0.len()].get_mut().unwrap()
    }

    fn clear(&mut self) {
        for shard in &mut self.0 {
            shard.get_mut().unwrap().clear();
        }
    }
}

/// Per-request freshness state.
#[derive(Default)]
pub(crate) struct Freshness {
    pub(super) guard_plans: super::guarded::GuardPlans,
    /// The current pass enforces FR (its schedule has a dynamic reader).
    armed: bool,
    /// Opaque pass identity; retained effects cannot attest another pass/engine.
    pass_token: std::sync::Arc<()>,
    /// Stale readers of the current pass and the dirty cells they read.
    /// Written from evaluation (possibly parallel), read at commit.
    stale: Mutex<FxHashMap<VertexId, Vec<VertexId>>>,
    /// Reads of fresh dynamic evaluations, moved into the authority's
    /// observed set (`rdi_dyn`) at their commit.
    fresh_reads: ReadStaging,
    /// A stale reader was dropped in the current unit (FR4).
    barrier: bool,
    /// Scheduled vertices the barrier kept from running.
    skipped: Vec<VertexId>,
    /// Vertices whose effects were planned (committed) in this pass.
    committed: crate::engine::idset::DenseIdSet,
    /// Committed members of a buffered layer whose values are still in the
    /// layer's computed-write buffer: dirty for a dynamic reader's check.
    unflushed: crate::engine::idset::DenseIdSet,
    /// Stale readers dropped in this pass (they stay dirty).
    stale_this_pass: Vec<VertexId>,
    /// Fresh members of a parallel group that also held a stale reader:
    /// dropped with it (the group is one commit unit), no hints of their own.
    group_dropped: FxHashSet<VertexId>,
    /// Request-scoped plan-only hints: reader → cells it read while dirty.
    hints: FxHashMap<VertexId, Vec<VertexId>>,
    /// A spill existed when the pass began (it may have been cleared
    /// since): only then can a spill re-dirty a committed vertex (FR5).
    had_spills: bool,
    spill_changed: bool,
    journal_spill_regions: bool,
    /// The dirty set when the pass began, taken only when a spill existed
    /// (FR5 below finds the vertices the pass newly dirtied).
    dirty_at_begin: Option<crate::engine::idset::DenseIdSet>,
    // Changed spill regions in this slice, never the cumulative installed set.
    spill_changes: smallvec::SmallVec<[(u16, Rect); 2]>,
    /// Stale readers dropped over the request (tests, telemetry).
    stale_total: u64,
    /// Passes stopped at a barrier over the request.
    barrier_stops: u64,
    /// Direct self-overlapping spill cycles stamped `#CIRC!` during the current pass.
    direct_spill_cycles: usize,
    #[cfg(test)]
    resumable_fr5_examined: usize,
}

impl<R: EvaluationContext> Engine<R> {
    /// Reset the request-scoped state (hints, counters).
    pub(super) fn freshness_begin_request(&mut self) {
        self.freshness = Freshness::default();
    }

    /// Volatility seeds the first pass of a request. Freshness keeps skipped
    /// and stale candidates dirty for retries within that same request.
    pub(super) fn full_pass_candidates(&self, replan_iterations: usize) -> Vec<VertexId> {
        if replan_iterations == 0 {
            self.graph.get_evaluation_vertices()
        } else {
            self.graph.dirty_evaluation_vertices()
        }
    }

    /// Start a pass: every pass under the authority is armed (commit-time
    /// clearing costs what legacy's end-of-pass clear of the same vertices
    /// costs, and it is what lets FR5 re-dirties survive).
    pub(super) fn freshness_begin_pass(&mut self, _schedule: &Schedule) {
        self.freshness_start_pass(self.resumable.is_some());
    }

    pub(super) fn freshness_begin_target_pass(&mut self, _schedule: &Schedule) {
        self.freshness_start_pass(true);
    }

    fn freshness_start_pass(&mut self, journal_spill_regions: bool) {
        let f = &mut self.freshness;
        f.barrier = false;
        f.skipped.clear();
        f.committed.clear();
        f.spill_changed = false;
        f.journal_spill_regions = journal_spill_regions;
        f.spill_changes.clear();
        f.stale_this_pass.clear();
        f.group_dropped.clear();
        f.stale.get_mut().unwrap().clear();
        f.fresh_reads.clear();
        f.direct_spill_cycles = 0;
        f.armed = true;
        f.pass_token = std::sync::Arc::new(());
        f.had_spills = self.graph.has_spill_anchors();
        // Targeted and resumable passes settle the changed regions only.
        f.dirty_at_begin =
            (f.had_spills && !journal_spill_regions).then(|| self.graph.dirty_snapshot());
    }

    /// DirtyExtents (design §8.2, FR2 for static reads): order every dirty
    /// spill anchor among `candidates` before the candidates whose static
    /// images meet its current extent. A first spill or a grown extent is
    /// not known here; FR5 re-dirties those readers at the spill commit.
    pub(super) fn freshness_extent_hints(
        &self,
        candidates: &[VertexId],
        vdeps: &mut FxHashMap<VertexId, Vec<VertexId>>,
    ) {
        use crate::engine::authority::geom::Rect;
        use crate::engine::authority::store::TagFilter;
        // Ordinary and fixed-1x1-only workloads have no registered extents.
        // Keep them entirely off the per-candidate spill lookup path.
        if !self.graph.has_spill_anchors() {
            return;
        }
        let anchors: Vec<(VertexId, u16, Rect)> = candidates
            .iter()
            .filter_map(|&v| {
                // One lookup for non-anchors, even in a workbook with spills.
                let cells = self.graph.spill_cells_for_anchor(v)?;
                if let Some((first, last)) = self.graph.spill_extent_for_anchor(v) {
                    return Some((
                        v,
                        first.sheet_id,
                        Rect::new(
                            first.coord.row(),
                            first.coord.col(),
                            last.coord.row(),
                            last.coord.col(),
                        ),
                    ));
                }
                // Undo/replay can restore a malformed registry. Preserve the
                // conservative legacy bounding box in that exceptional case.
                let first = cells.first()?;
                let (mut r0, mut c0, mut r1, mut c1) = (u32::MAX, u32::MAX, 0u32, 0u32);
                for c in cells {
                    r0 = r0.min(c.coord.row());
                    c0 = c0.min(c.coord.col());
                    r1 = r1.max(c.coord.row());
                    c1 = c1.max(c.coord.col());
                }
                Some((v, first.sheet_id, Rect::new(r0, c0, r1, c1)))
            })
            .collect();
        if anchors.is_empty() {
            return;
        }
        let Ok(store) = self.graph.authority_plan_store() else {
            return;
        };
        let wanted: FxHashSet<VertexId> = candidates.iter().copied().collect();
        let host = self.graph.authority_host();
        let has_observed = host.has_observed();
        let mut observed_buf: Vec<VertexId> = Vec::new();
        // Seed lazily, once per affected reader, preserving existing dependency
        // order and appending anchors in candidate order without linear probes.
        let mut seen: FxHashMap<VertexId, FxHashSet<VertexId>> = FxHashMap::default();
        let mut record_edge = |reader: VertexId, anchor: VertexId| {
            if wanted.contains(&reader) {
                let deps = vdeps.entry(reader).or_default();
                // Short dependency lists fit a linear probe; longer ones are
                // indexed once per reader.
                let new_anchor = if deps.len() < 8 {
                    !deps.contains(&anchor)
                } else {
                    seen.entry(reader)
                        .or_insert_with(|| deps.iter().copied().collect())
                        .insert(anchor)
                };
                if new_anchor {
                    deps.push(anchor);
                }
            }
        };
        for (anchor, sheet, rect) in anchors {
            let readers = store.direct_grid_dependents(sheet, &rect, TagFilter::All);
            for (s, row, col) in readers.cells() {
                let Some(reader) = self.graph.authority_vertex_of_cell((s, row, col)) else {
                    continue;
                };
                record_edge(reader, anchor);
            }
            if has_observed {
                observed_buf.clear();
                host.observed_readers(sheet, &rect, &mut observed_buf);
                for reader in observed_buf.drain(..) {
                    record_edge(reader, anchor);
                }
            }
        }
    }

    pub(super) fn freshness_note_direct_spill_cycle(&mut self) {
        self.freshness.direct_spill_cycles = self.freshness.direct_spill_cycles.saturating_add(1);
    }

    pub(super) fn freshness_take_direct_spill_cycles(&mut self) -> usize {
        std::mem::take(&mut self.freshness.direct_spill_cycles)
    }

    pub(super) fn freshness_recorded_reads_intersect(
        &self,
        vertex: VertexId,
        sheet: u16,
        rect: &Rect,
    ) -> bool {
        let fresh = self.freshness.fresh_reads.shard(vertex).lock().unwrap();
        let Some(reads) = fresh.get(&vertex) else {
            return false;
        };
        reads
            .iter()
            .any(|&(s, r0, c0, r1, c1)| s == sheet && rect.intersects(&Rect::new(r0, c0, r1, c1)))
    }

    /// `(stale readers dropped, barrier stops)` over the current request.
    #[cfg(test)]
    pub(crate) fn freshness_counters_for_test(&self) -> (u64, u64) {
        (self.freshness.stale_total, self.freshness.barrier_stops)
    }

    pub(super) fn freshness_armed(&self) -> bool {
        self.freshness.armed
    }

    /// FR4: after unit `index`, stop the pass if a stale reader was dropped;
    /// the vertices of the remaining units stay dirty.
    pub(super) fn freshness_stop_after_unit(&mut self, schedule: &Schedule, index: usize) -> bool {
        if !self.freshness.armed || !self.freshness.barrier {
            return false;
        }
        for &unit in &schedule.units[index + 1..] {
            match unit {
                ScheduleUnit::Layer(i) => self
                    .freshness
                    .skipped
                    .extend_from_slice(&schedule.layers[i as usize].vertices),
                ScheduleUnit::Cycle(i) => self
                    .freshness
                    .skipped
                    .extend_from_slice(&schedule.cycles[i as usize]),
            }
        }
        self.freshness.barrier_stops += 1;
        true
    }

    /// Commit hook, before planning a vertex's effects: true when the
    /// vertex is a stale reader whose result must not publish (FR3). Its
    /// reads become replan hints and the unit raises the barrier (FR4).
    pub(super) fn freshness_drop_stale(&mut self, vertex: VertexId) -> bool {
        if self.freshness.group_dropped.remove(&vertex) {
            self.freshness.fresh_reads.shard_mut(vertex).remove(&vertex);
            self.freshness.stale_this_pass.push(vertex);
            self.freshness.barrier = true;
            return true;
        }
        let Some(reads) = self.freshness.stale.get_mut().unwrap().remove(&vertex) else {
            return false;
        };
        self.freshness.barrier = true;
        self.freshness.stale_total += 1;
        self.freshness.stale_this_pass.push(vertex);
        let hints = self.freshness.hints.entry(vertex).or_default();
        hints.extend(reads);
        hints.sort_unstable();
        hints.dedup();
        true
    }

    /// A parallel group is one commit unit (design §8.2): if any member is
    /// stale after the group's evaluation, every member is dropped.
    pub(super) fn freshness_gate_group(&mut self, group: &[VertexId]) {
        if !self.freshness.armed {
            return;
        }
        let stale = self.freshness.stale.get_mut().unwrap();
        if stale.is_empty() || !group.iter().any(|v| stale.contains_key(v)) {
            return;
        }
        for &v in group {
            if !stale.contains_key(&v) {
                self.freshness.group_dropped.insert(v);
            }
        }
    }

    /// Commit hook, after a vertex's effects were planned: it leaves the
    /// dirty set now (FR2), so a later re-dirty (a spill committing over
    /// its reads, FR5) survives the end of the pass.
    /// A group of non-dynamic vertices can commit without per-vertex stale
    /// checks: no reader is stale or dropped this pass.
    pub(super) fn freshness_group_commit_ok(&mut self) -> bool {
        !self.freshness.armed
            || (self.freshness.group_dropped.is_empty()
                && self.freshness.stale.get_mut().unwrap().is_empty())
    }

    /// `freshness_mark_committed` for a group of non-dynamic vertices
    /// (which never have fresh reads to publish).
    pub(super) fn freshness_mark_committed_group(&mut self, vertices: &[VertexId]) {
        if !self.freshness.armed {
            return;
        }
        self.freshness.committed.extend(vertices.iter().copied());
        self.graph.clear_dirty_flags(vertices);
    }

    /// FR5 for a batch of results evaluated before any of them commits (a
    /// parallel phase group, or a run unit on the per-vertex path): every
    /// member read the state from before the batch. When a member may
    /// write or clear a spill, take the members that will commit out of D
    /// now, as a sequential commit order would have. A spill committed by
    /// an earlier member then re-dirties a later member that reads it, and
    /// [`Self::freshness_batch_redirtied`] keeps that flag across the later
    /// member's own commit, so the loop replans it (FORM-192).
    ///
    /// Returns whether the batch is guarded. Only scans the batch; members
    /// are recorded as committed so an aborted pass restores their flags.
    pub(super) fn freshness_begin_batch_commit(
        &mut self,
        results: &[(VertexId, LiteralValue)],
    ) -> bool {
        if !self.freshness.armed || results.len() < 2 {
            return false;
        }
        let has_spills = self.graph.has_spill_anchors();
        if !results.iter().any(|(v, value)| {
            matches!(value, LiteralValue::Array(_))
                || (has_spills && self.graph.is_spill_anchor(*v))
        }) {
            return false;
        }
        let stale = self.freshness.stale.get_mut().unwrap();
        let group_dropped = &self.freshness.group_dropped;
        let members: Vec<VertexId> = results
            .iter()
            .map(|(v, _)| *v)
            .filter(|v| !stale.contains_key(v) && !group_dropped.contains(v))
            .collect();
        // Every result in this batch was computed before any publication.
        // A new dynamic reader's installed-value proof does not exist yet:
        // arrays commit first, before its scalar write installs that proof.
        // Publish routing hints now so a spill can re-dirty the reader even
        // on the first pass. Keep the one-use evidence staged for its actual
        // write; these hints do not attest an installed value.
        let fresh_reads = &mut self.freshness.fresh_reads;
        for &member in &members {
            if let Some(reads) = fresh_reads.shard_mut(member).get(&member) {
                self.graph.authority_host_mut().set_observed_with_value(
                    member,
                    reads.clone(),
                    false,
                );
            }
        }
        self.freshness.committed.extend(members.iter().copied());
        self.graph.clear_dirty_flags(&members);
        true
    }

    /// For a member of a guarded batch, before its commit: whether an
    /// earlier commit of the batch re-dirtied it.
    pub(super) fn freshness_batch_redirtied(&self, guarded: bool, vertex: VertexId) -> bool {
        guarded && self.graph.is_dirty(vertex)
    }

    /// After the commit of a member that [`Self::freshness_batch_redirtied`]
    /// reported: it published a value computed before the spill it reads,
    /// so it stays dirty and the loop replans it.
    pub(super) fn freshness_keep_redirtied(&mut self, redirtied: bool, vertex: VertexId) {
        if redirtied && self.graph.is_live_formula_vertex(vertex) {
            self.graph.set_dirty(vertex, true);
        }
    }

    /// Members committed in a buffered layer, values not written yet.
    pub(super) fn freshness_note_unflushed(&mut self, vertices: &[VertexId]) {
        self.freshness.unflushed.extend(vertices.iter().copied());
    }

    /// The buffered layer's writes are flushed.
    pub(super) fn freshness_flushed(&mut self) {
        self.freshness.unflushed.clear();
    }

    /// A cycle unit finished: its members published their values on the
    /// SCC's own path. Commit them as one unit, so a dynamic reader later in
    /// the same pass does not take a finished member for a dirty cell. A
    /// self-based OFFSET (`C1 = OFFSET(C1,0,-1)`) is a one-member SCC; with
    /// a dynamic reader of every period, deferring the clear to pass end
    /// raised the barrier at each reader and the request advanced one period
    /// per replan until `MAX_REPLAN`.
    ///
    /// Committed members also take part in FR5: a spill that commits over
    /// a member's reads later in the pass re-dirties it and the loop
    /// replans it, where the end-of-pass clear used to drop that re-dirty.
    /// Under `CyclePolicy::Iterate` an accumulating cycle (`A1 = A1+1`)
    /// read by such a spill can therefore take one more iteration step in
    /// the same request.
    pub(super) fn freshness_cycle_unit_committed(&mut self, cycle: &[VertexId]) {
        if !self.freshness.armed {
            return;
        }
        self.freshness.committed.extend(cycle.iter().copied());
        self.graph.clear_dirty_flags(cycle);
    }

    pub(super) fn freshness_mark_committed(&mut self, vertex: VertexId) {
        self.freshness.committed.insert(vertex);
        self.graph.clear_dirty_flags(&[vertex]);
    }

    /// Transfer reads only to this evaluation's own final anchor write. The
    /// native pipeline plans each dynamic result once per commit unit; synthetic
    /// writes to another anchor stay ordinary and cannot consume its staging.
    pub(super) fn freshness_bind_planned_result(
        &mut self,
        vertex: VertexId,
        effects: &mut smallvec::SmallVec<[crate::engine::effects::Effect; 2]>,
    ) {
        use crate::engine::effects::{Effect, RecordedResult};
        let Some(reads) = self.freshness.fresh_reads.shard_mut(vertex).remove(&vertex) else {
            return;
        };
        let Some(effect) = effects.iter_mut().rfind(
            |effect| matches!(effect, Effect::WriteCell { vertex_id, .. } if *vertex_id == vertex),
        ) else {
            return;
        };
        let previous = std::mem::replace(
            effect,
            Effect::SpillClear {
                anchor_vertex: vertex,
            },
        );
        let Effect::WriteCell { value, .. } = previous else {
            unreachable!()
        };
        *effect = Effect::WriteRecordedCell {
            result: std::sync::Arc::new(RecordedResult::new(
                vertex,
                value,
                self.freshness.pass_token.clone(),
                reads,
            )),
        };
    }

    /// Called only after installation, or with `installed=false` to retain
    /// routing hints when no grid value was written. Evidence is one-use.
    pub(super) fn freshness_record_installed(
        &mut self,
        result: &crate::engine::effects::RecordedResult,
        installed: bool,
    ) {
        if !self.freshness.armed || !result.belongs_to_pass(&self.freshness.pass_token) {
            return;
        }
        if let Some(reads) = result.take_reads() {
            if installed {
                self.graph
                    .authority_host_mut()
                    .set_observed(result.vertex(), reads);
            } else {
                self.graph.authority_host_mut().set_observed_with_value(
                    result.vertex(),
                    reads,
                    false,
                );
            }
        }
    }

    /// Failed outer requests cannot leave scheduling observations attesting
    /// partially applied values, including a failure in final reconciliation.
    pub(super) fn freshness_discard_read_evidence(&mut self) {
        self.freshness.fresh_reads.clear();
        self.freshness.armed = false;
        self.graph
            .authority_host_mut()
            .invalidate_all_observed_values();
    }

    /// End of a pass. Armed: clear what legacy clears except stale readers,
    /// barrier-skipped vertices and committed vertices re-dirtied after
    /// their commit; returns whether the loop must replan: any formula still
    /// dirty in a full pass, or a dirty member of a targeted demand walk.
    pub(super) fn freshness_finish_pass(
        &mut self,
        to_evaluate: &[VertexId],
        changed: &[VertexId],
        demand: Option<&FxHashSet<crate::engine::authority::geom::Cell>>,
    ) -> bool {
        if !self.freshness.armed {
            self.graph.clear_dirty_flags(to_evaluate);
            for &v in changed {
                self.graph.set_dirty(v, true);
            }
            return !changed.is_empty();
        }
        self.freshness.armed = false;
        let keep: FxHashSet<VertexId> = self
            .freshness
            .skipped
            .iter()
            .copied()
            .chain(self.freshness.stale_this_pass.iter().copied())
            .collect();
        let clear: Vec<VertexId> = to_evaluate
            .iter()
            .copied()
            .filter(|v| !keep.contains(v) && !self.freshness.committed.contains(v))
            .collect();
        self.graph.clear_dirty_flags(&clear);
        self.flush_spill_wakes();
        if !keep.is_empty() {
            // A volatile can enter the first pass while clean. If a barrier
            // prevented its commit, retry its readers as well: a reader may
            // have observed its old value while the producer was still clean.
            let missed: Vec<_> = keep
                .iter()
                .copied()
                .filter(|&v| {
                    self.graph.is_volatile(v)
                        && !self.graph.is_dirty(v)
                        && !self.freshness.committed.contains(&v)
                })
                .collect();
            if !missed.is_empty() {
                self.graph.mark_dirty_many(&missed);
            }
        }
        let dirty_at_begin = self.freshness.dirty_at_begin.take();
        let mut newly_dirty = false;
        // A spill can dirty an already committed reader or a previously
        // clean reader missing from the schedule. A later dependent can
        // consume that reader's old result and clear its own dirty flag.
        // Propagate from the still-dirty readers again before replanning.
        if self.freshness.had_spills
            || self.graph.has_spill_anchors()
            || self.freshness.spill_changed
        {
            let mut redirtied: Vec<VertexId> = self
                .freshness
                .committed
                .iter()
                .filter(|&v| self.graph.is_dirty(v))
                .collect();
            if self.freshness.spill_changed {
                // Full candidates already included every previously dirty
                // formula. Scoped candidates need the spill-reader closure
                // to exclude unrelated dirty work outside the target.
                let affected = if demand.is_none() {
                    self.graph.dirty_evaluation_vertices()
                } else {
                    self.graph
                        .authority_closure_of_rects(&self.freshness.spill_changes)
                };
                let scheduled = if to_evaluate.is_sorted() {
                    std::borrow::Cow::Borrowed(to_evaluate)
                } else {
                    let mut scheduled = to_evaluate.to_vec();
                    scheduled.sort_unstable();
                    std::borrow::Cow::Owned(scheduled)
                };
                for v in affected {
                    if self.graph.is_dirty(v) && scheduled.binary_search(&v).is_err() {
                        // A clean precedent was visited but omitted from the
                        // schedule. Only its own demand walk needs a retry.
                        if let Some(cells) = demand
                            && let Some(cell) = self.graph.authority_cell_of_vertex(v)
                            && cells.contains(&cell)
                        {
                            newly_dirty = true;
                        }
                        redirtied.push(v);
                    }
                }
            }
            if let Some(before) = dirty_at_begin {
                let newly = self.graph.dirty_evaluation_vertices_since(&before);
                redirtied.extend(newly);
            }
            if !redirtied.is_empty() {
                self.graph.mark_dirty_many(&redirtied);
            }
        }
        // The pass's committed set is not read after its end (the next pass
        // starts empty); a bitmap keeps one bit per vertex id.
        self.freshness.committed.clear();
        // `changed` is only non-empty from the test hook that forces replans.
        for &v in changed {
            self.graph.set_dirty(v, true);
        }
        // Retry dirty scheduled vertices and newly dirty demand precedents.
        !changed.is_empty()
            || if demand.is_none() {
                self.graph.has_dirty_evaluation_vertices()
            } else {
                newly_dirty || to_evaluate.iter().any(|&v| self.graph.is_dirty(v))
            }
    }

    pub(super) fn freshness_allows_spill_reuse(&self) -> bool {
        self.freshness.armed && !self.freshness.journal_spill_regions
    }

    /// Record a successful spill publication or clear. Full settlement needs
    /// only a flag. Targeted and held schedules also use both extents to find
    /// affected readers, including readers of a shrinking tail.
    pub(super) fn freshness_note_spill_change(&mut self, old: &[CellRef], new: &[CellRef]) {
        if !self.freshness.armed || (old.is_empty() && new.is_empty()) {
            return;
        }
        self.freshness.spill_changed = true;
        if !self.freshness.journal_spill_regions {
            return;
        }
        for cells in [old, new] {
            let Some(first) = cells.first() else { continue };
            let mut rect = Rect::new(
                first.coord.row(),
                first.coord.col(),
                first.coord.row(),
                first.coord.col(),
            );
            for cell in cells.iter().skip(1) {
                debug_assert_eq!(cell.sheet_id, first.sheet_id);
                rect.r0 = rect.r0.min(cell.coord.row());
                rect.r1 = rect.r1.max(cell.coord.row());
                rect.c0 = rect.c0.min(cell.coord.col());
                rect.c1 = rect.c1.max(cell.coord.col());
            }
            self.freshness.spill_changes.push((first.sheet_id, rect));
        }
    }

    /// Settle a partial pass without clearing unreached candidates. The caller
    /// only supplies completed cycles (which use write-through installation).
    /// Ordinary members are already cleared by commit. Buffered values still
    /// awaiting installation must be dirty before FR5 propagation.
    pub(super) fn freshness_finish_interrupted_pass(
        &mut self,
        completed_cycles: &[VertexId],
        installed_earlier: &mut crate::engine::idset::DenseIdSet,
        candidates: &[VertexId],
        deferred: &mut crate::engine::idset::DenseIdSet,
    ) -> Result<(), ExcelError> {
        debug_assert!(candidates.is_sorted());
        self.flush_spill_wakes();
        // The cycle cleared its dirty flags at commit. Preserve later spill invalidations.
        let unflushed: Vec<_> = self.freshness.unflushed.iter().collect();
        for &v in &unflushed {
            self.graph.set_dirty(v, true);
        }
        installed_earlier.extend(
            self.freshness
                .committed
                .iter()
                .filter(|v| !self.freshness.unflushed.contains(v)),
        );
        installed_earlier.extend(completed_cycles.iter().copied());
        // FR5 is output-sensitive: with no spill publication or clear this
        // slice, there is no cumulative settlement work, even if the workbook
        // contains other spills. Query the authority's indexed reader closure
        // for changed regions only. A previously installed reader can still be
        // dirty after a later spill write; its descendants may have committed
        // and cleared themselves in between, so propagate from those roots.
        let regions = std::mem::take(&mut self.freshness.spill_changes);
        if !regions.is_empty() {
            self.require_unified_authority()?;
            let affected = self.graph.authority_closure_of_rects(&regions);
            #[cfg(test)]
            {
                self.freshness.resumable_fr5_examined += affected.len();
            }
            // A reader missing from the walk or already installed cannot
            // supply a fresh value to later units. Defer its dependents,
            // letting independent spills finish in this pass instead of
            // spending a replan for every spill in a separate slice.
            let readers: Vec<_> = affected
                .into_iter()
                .filter(|v| {
                    self.graph.is_dirty(*v)
                        && (installed_earlier.contains(v) || candidates.binary_search(v).is_err())
                })
                .collect();
            if !readers.is_empty() {
                deferred.extend(self.graph.mark_dirty_many(&readers));
            }
        }
        self.freshness.armed = false;
        self.freshness.committed.clear();
        self.freshness.unflushed.clear();
        Ok(())
    }

    /// A request failed with a pass still armed (a commit preflight, a
    /// deadline, cancellation): legacy clears a pass's dirty flags only at
    /// its end, so a failed pass leaves every scheduled vertex dirty. Put
    /// back the flags that commit-time clearing already took.
    pub(super) fn freshness_abort_pass(&mut self) {
        if !self.freshness.armed {
            return;
        }
        self.freshness.armed = false;
        self.flush_spill_wakes();
        self.freshness.spill_changes.clear();
        let committed: Vec<VertexId> = self.freshness.committed.iter().collect();
        self.freshness.committed.clear();
        for v in committed {
            if !self.graph.is_dirty(v) && self.graph.is_live_formula_vertex(v) {
                self.graph.set_dirty(v, true);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn resumable_fr5_examined_for_test(&self) -> usize {
        self.freshness.resumable_fr5_examined
    }

    pub(super) fn freshness_has_hints(&self) -> bool {
        !self.freshness.hints.is_empty()
    }

    /// Replan hints recorded this request for `reader`.
    pub(super) fn freshness_hints(&self, reader: VertexId) -> Option<&[VertexId]> {
        self.freshness.hints.get(&reader).map(Vec::as_slice)
    }

    /// Merge the request's replan hints into planner hints for `candidates`.
    pub(super) fn freshness_merge_hints(
        &self,
        candidates: &[VertexId],
        vdeps: &mut FxHashMap<VertexId, Vec<VertexId>>,
    ) {
        if self.freshness.hints.is_empty() {
            return;
        }
        for v in candidates {
            if let Some(hints) = self.freshness.hints.get(v) {
                let deps = vdeps.entry(*v).or_default();
                deps.extend_from_slice(hints);
                deps.sort_unstable();
                deps.dedup();
            }
        }
    }

    /// Evaluate a dynamic reader through the recorder when the pass is
    /// armed, finalizing the result exactly as `evaluate_vertex_immutable`
    /// does. `None`: not recorded, evaluate normally.
    pub(super) fn freshness_evaluate_recorded(
        &self,
        vertex: VertexId,
        sheet_name: &str,
        cell_ref: crate::reference::CellRef,
        view: crate::engine::graph::FormulaView,
    ) -> Option<Result<LiteralValue, ExcelError>> {
        if !self.freshness.armed || !self.graph.is_dynamic(vertex) {
            return None;
        }
        let log = ReadLog::default();
        let result = {
            let ctx = RecordingContext::new(self, &log);
            let interpreter = Interpreter::new_with_cell(&ctx, sheet_name, cell_ref)
                .with_resolved_functions(&self.resolved_functions);
            interpreter
                .evaluate_formula_view(view, self.graph.data_store(), self.graph.sheet_reg())
                .map(|cv| {
                    let format = cv.format_id();
                    self.record_derived_format_at(cell_ref, format);
                    self.materialize_formula_result(vertex, cv)
                })
                .or_else(|error| self.fit_formula_error(vertex, error))
        };
        self.freshness_record_reads(vertex, log.take());
        Some(result)
    }

    /// Formula-backed symbols need the same runtime read tracking as grid
    /// formulas; their dependency flags alone do not describe text targets.
    pub(super) fn freshness_evaluate_name_recorded(
        &self,
        vertex: VertexId,
        sheet_name: &str,
        cell_ref: crate::reference::CellRef,
        ast: &formualizer_parse::parser::ASTNode,
    ) -> Option<Result<LiteralValue, ExcelError>> {
        if !self.freshness.armed || !self.graph.is_dynamic(vertex) {
            return None;
        }
        let log = ReadLog::default();
        let result = {
            let ctx = RecordingContext::new(self, &log);
            Interpreter::new_with_cell(&ctx, sheet_name, cell_ref)
                .with_resolved_functions(&self.resolved_functions)
                .evaluate_ast(ast)
                .map(|value| value.into_literal())
        };
        self.freshness_record_reads(vertex, log.take());
        Some(result)
    }

    pub(super) fn freshness_record_reads(&self, vertex: VertexId, mut reads: Vec<ReadRect>) {
        // Every repeated read in this evaluation saw the same committed state.
        // Check each rectangle only once before constructing the observed set.
        reads.sort_unstable();
        reads.dedup();
        let dirty = self.freshness_dirty_reads(&reads);
        if dirty.is_empty() {
            self.freshness
                .fresh_reads
                .shard(vertex)
                .lock()
                .unwrap()
                .insert(vertex, reads);
        } else {
            self.freshness.stale.lock().unwrap().insert(vertex, dirty);
        }
    }

    /// Formula vertices, including `reader`, that are dirty (or committed
    /// with their value still buffered) and covered by `reads`, plus dirty
    /// spill anchors whose extent meets a read.
    fn freshness_dirty_reads(&self, reads: &[(u16, u32, u32, u32, u32)]) -> Vec<VertexId> {
        let mut out = Vec::new();
        let Ok(store) = self.graph.authority_plan_store() else {
            return out;
        };
        let ids = store.ids();
        for &(sheet, r0, c0, r1, c1) in reads {
            if sheet == SYMBOL_SHEET {
                continue;
            }
            if r0 == r1 && c0 == c1 {
                let cell = (sheet, r0, c0);
                if let Some(v) = ids
                    .id_of(cell)
                    .and_then(|id| self.graph.authority_vertex_of_formula(id, cell))
                    && (self.graph.is_dirty(v) || self.freshness.unflushed.contains(&v))
                {
                    out.push(v);
                }
                let address = self.graph.make_cell_ref_internal(sheet, r0, c0);
                if let Some(anchor) = self.graph.spill_registry_anchor_for_cell(address)
                    && self.graph.is_dirty(anchor)
                {
                    out.push(anchor);
                }
                continue;
            }
            for col in c0..=c1 {
                ids.visit_runs_in(sheet, col, r0, r1, &mut |h| {
                    let run = ids.run(h);
                    let a = run.row_start.max(r0);
                    let b = (run.row_start + run.len - 1).min(r1);
                    for row in a..=b {
                        let id = run.first_id + (row - run.row_start);
                        if let Some(v) = self
                            .graph
                            .authority_vertex_of_formula(id, (sheet, row, col))
                            && (self.graph.is_dirty(v) || self.freshness.unflushed.contains(&v))
                        {
                            out.push(v);
                        }
                    }
                });
            }
            for anchor in self.graph.spill_anchors_in_region(sheet, r0, c0, r1, c1) {
                if self.graph.is_dirty(anchor) {
                    out.push(anchor);
                }
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }
}

#[cfg(test)]
mod replan_tests {
    use super::*;
    use crate::engine::{EvalConfig, scheduler::Layer};
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::parse;

    #[test]
    fn full_replan_retries_skipped_and_stale_clean_volatiles_without_other_dirty_work() {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        let mut vertices = Vec::new();
        for col in 1..=3 {
            engine
                .set_cell_formula("Sheet1", 1, col, parse("=RAND()").unwrap())
                .unwrap();
            vertices.push(
                engine
                    .graph
                    .cell_vertex(&engine.graph.make_cell_ref("Sheet1", 1, col))
                    .unwrap(),
            );
        }
        engine
            .set_cell_formula("Sheet1", 1, 4, parse("=B1+1").unwrap())
            .unwrap();
        let dependent = engine
            .graph
            .cell_vertex(&engine.graph.make_cell_ref("Sheet1", 1, 4))
            .unwrap();
        engine.graph.authority_sync();
        engine.graph.clear_dirty_flags(&vertices);
        engine.graph.clear_dirty_flags(&[dependent]);
        assert_eq!(engine.full_pass_candidates(0), vertices);
        let [committed, stale, skipped] = vertices.as_slice() else {
            unreachable!()
        };
        let schedule = Schedule {
            units: vec![ScheduleUnit::Layer(0), ScheduleUnit::Layer(1)],
            layers: vec![
                Layer {
                    vertices: vec![*committed, *stale],
                    runs: Vec::new(),
                    sequential: false,
                },
                Layer {
                    vertices: vec![*skipped],
                    runs: Vec::new(),
                    sequential: false,
                },
            ],
            cycles: Vec::new(),
        };
        engine.freshness_begin_pass(&schedule);
        engine.freshness_mark_committed(*committed);
        // A freshness check found an unflushed read in the current layer.
        engine
            .freshness
            .stale
            .get_mut()
            .unwrap()
            .insert(*stale, vec![*committed]);
        assert!(engine.freshness_drop_stale(*stale));
        assert!(engine.freshness_stop_after_unit(&schedule, 0));

        assert!(engine.freshness_finish_pass(&vertices, &[], None));
        assert_eq!(
            engine.full_pass_candidates(1),
            [*stale, *skipped, dependent]
        );
        assert!(!engine.graph.is_dirty(*committed));
    }

    #[test]
    fn interrupted_pass_preserves_a_cycle_dirtied_after_commit() {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine
            .set_cell_formula("Sheet1", 1, 1, parse("=1").unwrap())
            .unwrap();
        let member = engine
            .graph
            .cell_vertex(&engine.graph.make_cell_ref("Sheet1", 1, 1))
            .unwrap();
        engine.freshness_begin_pass(&Schedule {
            units: Vec::new(),
            layers: Vec::new(),
            cycles: Vec::new(),
        });
        engine.freshness_cycle_unit_committed(&[member]);
        assert!(!engine.graph.is_dirty(member));
        // A later spill in this slice invalidates the installed reader.
        engine.graph.set_dirty(member, true);
        engine
            .freshness_finish_interrupted_pass(
                &[member],
                &mut Default::default(),
                &[member],
                &mut Default::default(),
            )
            .unwrap();
        assert!(engine.graph.is_dirty(member));
    }

    #[test]
    fn targeted_spill_retry_reuses_clean_volatile_and_reaches_clean_reader() {
        use crate::engine::target_preparation::TargetProducer;

        for existing in [false, true] {
            for request_reader in [false, true] {
                let mut e = Engine::new(TestWorkbook::new(), EvalConfig::default());
                for (row, col, formula) in [(1, 1, "=RAND()"), (2, 1, "=A1"), (1, 6, "=C2+0")] {
                    e.set_cell_formula("Sheet1", row, col, parse(formula).unwrap())
                        .unwrap();
                }
                if existing {
                    e.set_cell_formula("Sheet1", 1, 8, parse("=SEQUENCE(2)").unwrap())
                        .unwrap();
                }
                e.evaluate_all().unwrap();
                e.set_cell_formula("Sheet1", 1, 3, parse("=SEQUENCE(2)").unwrap())
                    .unwrap();
                let id = |r, c| {
                    e.graph
                        .cell_vertex(&e.graph.make_cell_ref("Sheet1", r, c))
                        .unwrap()
                };
                let reader = id(1, 6);
                assert!(!e.graph.is_dirty(reader));
                let mut roots = vec![
                    TargetProducer::Legacy(id(2, 1)),
                    TargetProducer::Legacy(id(1, 3)),
                ];
                if request_reader {
                    roots.push(TargetProducer::Legacy(reader));
                }
                e.begin_evaluation_request();
                let result = e.evaluate_legacy_target_roots(&roots, None).unwrap();
                assert_eq!(result.computed_vertices, 3 + usize::from(request_reader));
                assert_eq!(
                    e.get_cell_value("Sheet1", 1, 1),
                    e.get_cell_value("Sheet1", 2, 1)
                );
                assert_eq!(e.graph.is_dirty(reader), !request_reader);
                if request_reader {
                    assert_eq!(
                        e.get_cell_value("Sheet1", 1, 6),
                        Some(LiteralValue::Number(2.0))
                    );
                }
            }
        }
    }
}
