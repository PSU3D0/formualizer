use std::collections::BTreeMap;
use std::sync::Arc;

use super::FormulaPlaneMode;
use super::arena::AstNodeId;
use super::formula_source::{SourceFamilyId, SourceFormulaOrder};

#[derive(Clone, Debug)]
pub struct FormulaIngestRecord {
    pub row: u32,
    pub col: u32,
    pub ast_id: AstNodeId,
    pub formula_text: Option<Arc<str>>,
    pub(crate) source_order: Option<SourceFormulaOrder>,
    pub(crate) source_family: Option<SourceFamilyId>,
    pub(crate) partition_owner: Option<SourceFamilyId>,
    /// Load-time family grouping (Program 2): `Some(anchor)` (0-based)
    /// when this cell is a relative copy of the formula at `anchor`, whose
    /// arena AST is `ast_id`; the member's own AST was never interned.
    pub(crate) member_anchor: Option<(u32, u32)>,
}

impl FormulaIngestRecord {
    pub fn new(row: u32, col: u32, ast_id: AstNodeId, formula_text: Option<Arc<str>>) -> Self {
        Self {
            row,
            col,
            ast_id,
            formula_text,
            source_order: None,
            source_family: None,
            partition_owner: None,
            member_anchor: None,
        }
    }

    /// A relative copy of `template` (the formula at 0-based `anchor`).
    pub(crate) fn member(row: u32, col: u32, template: AstNodeId, anchor: (u32, u32)) -> Self {
        Self {
            member_anchor: Some(anchor),
            ..Self::new(row, col, template, None)
        }
    }

    /// Whether this record is a grouped family member (its `ast_id` is the
    /// family template, valid at the anchor cell, not at this cell).
    pub fn is_family_member(&self) -> bool {
        self.member_anchor.is_some()
    }

    pub(crate) fn with_source_proof(
        mut self,
        source_order: SourceFormulaOrder,
        source_family: Option<SourceFamilyId>,
        partition_owner: Option<SourceFamilyId>,
    ) -> Self {
        self.source_order = Some(source_order);
        self.source_family = source_family;
        self.partition_owner = partition_owner;
        self
    }
}

/// Maximum distinct certified templates retained per sheet for nonadjacent
/// recurring formula recognition.
pub(crate) const MAX_RECENT_TEMPLATES: usize = 128;
/// Maximum retained lexical template bytes (formula text + slot storage) per
/// sheet in the recent-template cache.
pub(crate) const MAX_RECENT_TEMPLATE_BYTES: usize = 32 * 1024;
/// Maximum byte length of a formula eligible for the recent-template cache.
/// Longer formulas still use immediate adjacency and shared-formula roots.
pub(crate) const MAX_RECENT_FORMULA_BYTES: usize = 512;

/// Consecutive misses with no recent-template hit before briefly backing off
/// probes/inserts on high-cardinality unique or overflowing sheets.
const RECENT_MISS_STREAK_LIMIT: u32 = 256;
const RECENT_INITIAL_COOLDOWN: u32 = 256;
const RECENT_MAX_COOLDOWN: u32 = 4096;

#[derive(Debug)]
struct RecentTemplateEntry {
    fingerprint: u64,
    family: GroupedFamily,
    bytes: usize,
    referenced: bool,
}

/// Bounded per-sheet cache of recently certified relocatable templates indexed
/// by relocation-invariant fingerprint, with second-chance (clock) eviction
/// bounded by both entry count and retained bytes, plus bounded miss-streak
/// backoff to avoid thrashing high-cardinality no-repeat workloads.
#[derive(Debug, Default)]
pub(crate) struct RecentTemplates {
    index: rustc_hash::FxHashMap<u64, u16>,
    entries: Vec<Option<RecentTemplateEntry>>,
    free: Vec<u16>,
    bytes: usize,
    hand: usize,
    miss_streak: u32,
    cooldown: u32,
    next_cooldown: u32,
}

impl RecentTemplates {
    pub(crate) fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn clear(&mut self) {
        self.index.clear();
        self.entries.clear();
        self.free.clear();
        self.bytes = 0;
        self.hand = 0;
        self.miss_streak = 0;
        self.cooldown = 0;
        self.next_cooldown = 0;
    }

    pub(crate) fn is_cooling_down(&self) -> bool {
        self.cooldown > 0
    }

    /// Advance cooldown by one candidate formula; returns `true` when the
    /// recent cache should be probed for this formula.
    pub(crate) fn begin_probe(&mut self) -> bool {
        if self.cooldown > 0 {
            self.cooldown -= 1;
            return false;
        }
        !self.index.is_empty()
    }

    /// Record a recent-template miss; if a full cache sees a long unbroken
    /// streak of misses, enter a bounded cooldown window so unique/overflowing
    /// sheets stop thrashing the cache.
    pub(crate) fn note_miss(&mut self) {
        self.miss_streak = self.miss_streak.saturating_add(1);
        if self.miss_streak >= RECENT_MISS_STREAK_LIMIT && self.index.len() >= MAX_RECENT_TEMPLATES
        {
            let cd = if self.next_cooldown == 0 {
                RECENT_INITIAL_COOLDOWN
            } else {
                self.next_cooldown
            };
            self.cooldown = cd;
            self.next_cooldown = cd.saturating_mul(2).min(RECENT_MAX_COOLDOWN);
            self.miss_streak = 0;
        }
    }

    pub(crate) fn get(&self, fingerprint: u64) -> Option<&GroupedFamily> {
        let idx = usize::from(*self.index.get(&fingerprint)?);
        self.entries
            .get(idx)
            .and_then(Option::as_ref)
            .map(|entry| &entry.family)
    }

    pub(crate) fn touch(&mut self, fingerprint: u64) {
        self.miss_streak = 0;
        self.cooldown = 0;
        self.next_cooldown = 0;
        if let Some(&idx) = self.index.get(&fingerprint)
            && let Some(entry) = self
                .entries
                .get_mut(usize::from(idx))
                .and_then(Option::as_mut)
        {
            entry.referenced = true;
        }
    }

    pub(crate) fn insert(&mut self, fingerprint: u64, family: GroupedFamily, entry_bytes: usize) {
        if entry_bytes > MAX_RECENT_TEMPLATE_BYTES {
            return;
        }
        if let Some(&idx_u16) = self.index.get(&fingerprint) {
            let idx = usize::from(idx_u16);
            let old_bytes = self
                .entries
                .get(idx)
                .and_then(Option::as_ref)
                .map_or(0, |entry| entry.bytes);
            while self
                .bytes
                .saturating_sub(old_bytes)
                .saturating_add(entry_bytes)
                > MAX_RECENT_TEMPLATE_BYTES
            {
                if !self.evict_one(Some(idx)) {
                    break;
                }
            }
            if let Some(slot) = self.entries.get_mut(idx) {
                self.bytes = self
                    .bytes
                    .saturating_sub(old_bytes)
                    .saturating_add(entry_bytes);
                *slot = Some(RecentTemplateEntry {
                    fingerprint,
                    family,
                    bytes: entry_bytes,
                    referenced: false,
                });
            }
            return;
        }
        while self.index.len() >= MAX_RECENT_TEMPLATES
            || self.bytes.saturating_add(entry_bytes) > MAX_RECENT_TEMPLATE_BYTES
        {
            if !self.evict_one(None) {
                return;
            }
        }
        let idx = match self.free.pop() {
            Some(free_idx) => usize::from(free_idx),
            None => {
                let next = self.entries.len();
                self.entries.push(None);
                next
            }
        };
        if let Some(slot) = self.entries.get_mut(idx) {
            *slot = Some(RecentTemplateEntry {
                fingerprint,
                family,
                bytes: entry_bytes,
                referenced: false,
            });
            self.index.insert(fingerprint, idx as u16);
            self.bytes = self.bytes.saturating_add(entry_bytes);
        }
    }

    fn evict_one(&mut self, skip_idx: Option<usize>) -> bool {
        let n = self.entries.len();
        if n == 0 || self.index.is_empty() {
            return false;
        }
        for _ in 0..n.saturating_mul(2) {
            if self.hand >= n {
                self.hand = 0;
            }
            let idx = self.hand;
            self.hand = self.hand.saturating_add(1);
            if Some(idx) == skip_idx {
                continue;
            }
            let Some(entry) = self.entries.get_mut(idx).and_then(Option::as_mut) else {
                continue;
            };
            if entry.referenced {
                entry.referenced = false;
                continue;
            }
            if let Some(evicted) = self.entries.get_mut(idx).and_then(Option::take) {
                self.index.remove(&evicted.fingerprint);
                self.bytes = self.bytes.saturating_sub(evicted.bytes);
                self.free.push(idx as u16);
                return true;
            }
        }
        false
    }
}

/// Load-time family grouping state for one sheet (Program 2, P2-M2):
/// the last formula staged in each column and the one before the current
/// cell in its row, plus a bounded sheet-local cache of recently certified
/// templates for nonadjacent recurring ordinary formulas. A formula that is
/// exactly a candidate template relocated becomes a member of that family and
/// is never interned; see `Engine::stage_formula_ast` and
/// `Engine::stage_relocated_text`.
#[derive(Debug, Default)]
pub struct FormulaFamilyGrouper {
    /// col0 -> (row0 of the last formula staged in the column, its family)
    pub(crate) by_col: rustc_hash::FxHashMap<u32, (u32, GroupedFamily)>,
    /// (row0, col0, family) of the last formula staged.
    pub(crate) last: Option<(u32, u32, GroupedFamily)>,
    /// Members grouped so far.
    pub(crate) members: u64,
    /// Staging counters, folded into the engine's by
    /// `Engine::finish_family_grouper`.
    pub(crate) counters: super::SourceFamilyCounters,
    /// Shared-formula identity -> the certified family its first parsed
    /// formula belongs to.
    pub(crate) shared_roots: rustc_hash::FxHashMap<u64, GroupedFamily>,
    /// Bounded recent certified templates for nonadjacent recurring matches.
    pub(crate) recent: RecentTemplates,
    /// Fingerprint computed on the most recent miss in `stage_relocated_text`,
    /// reused by `note_parsed_text` for the same `(row0, col0)` to avoid
    /// scanning the formula text twice.
    pub(crate) last_miss_fp: Option<(u32, u32, u64)>,
    /// Ordinary source templates tried when only some references move with the cell.
    pub(crate) mixed_by_col: RecentTemplates,
    /// Last candidate coordinates, without retaining a template outside the cache.
    pub(crate) mixed_last: Option<(u32, u32)>,
    #[cfg(test)]
    pub(crate) specialized_ordinary: u64,
    /// Recent shared anchors proved valid throughout their declared rectangle.
    pub(crate) source_anchors: rustc_hash::FxHashMap<u64, (super::SourceRect, GroupedFamily)>,
}

impl FormulaFamilyGrouper {
    /// Both parsed roots and specialized copies retain candidates through the
    /// same entry and lexical-byte budgets as the recent-template cache.
    pub(crate) fn note_mixed_template(&mut self, row0: u32, col0: u32, family: GroupedFamily) {
        let Some(lexical) = &family.lexical else {
            return;
        };
        if lexical.text_len() > MAX_RECENT_FORMULA_BYTES || !lexical.has_slots() {
            return;
        }
        let bytes = lexical.retained_bytes();
        self.mixed_by_col.insert(u64::from(col0), family, bytes);
        self.mixed_last = Some((row0, col0));
    }

    pub fn new() -> Self {
        Self::default()
    }

    /// Number of formulas staged as family members.
    pub fn members(&self) -> u64 {
        self.members
    }

    /// Count one formula text staged.
    #[doc(hidden)]
    pub fn note_formula(&mut self) {
        self.counters.formulas += 1;
    }

    /// Count one formula parse of `bytes` bytes.
    #[doc(hidden)]
    pub fn note_parse(&mut self, bytes: usize) {
        self.counters.parse_calls += 1;
        self.counters.parse_bytes += bytes as u64;
    }

    /// Count one formula answered by a parse cache.
    #[doc(hidden)]
    pub fn note_parse_cache_hit(&mut self) {
        self.counters.parse_cache_hits += 1;
    }

    /// Attach a lexical certificate to the family just noted at
    /// `(row0, col0)` (the last formula staged).
    pub(crate) fn attach_lexical(
        &mut self,
        row0: u32,
        col0: u32,
        lexical: Arc<super::source_family::LexicalTemplate>,
    ) {
        if let Some((row, family)) = self.by_col.get_mut(&col0)
            && *row == row0
        {
            family.lexical = Some(Arc::clone(&lexical));
        }
        if let Some((row, col, family)) = self.last.as_mut()
            && (*row, *col) == (row0, col0)
        {
            family.lexical = Some(lexical);
        }
    }

    pub(crate) fn note(&mut self, row0: u32, col0: u32, family: GroupedFamily) {
        self.by_col.insert(col0, (row0, family.clone()));
        self.last = Some((row0, col0, family));
    }
}

/// A family template candidate: the template's arena root, its 0-based
/// anchor cell, and (computed on first use) per reference whether the
/// template's text is its rendering; `Some(None)` when the template
/// cannot have members (it needs a structural rewrite).
#[derive(Clone, Debug)]
pub(crate) struct GroupedFamily {
    pub(crate) template: AstNodeId,
    pub(crate) anchor: (u32, u32),
    pub(crate) rendered: Option<Option<Arc<[bool]>>>,
    /// The template's lexical certificate, when it has one: unparsed
    /// copies of it can join the family.
    pub(crate) lexical: Option<Arc<super::source_family::LexicalTemplate>>,
}

#[derive(Clone, Debug)]
pub struct FormulaIngestBatch {
    pub sheet_name: String,
    pub formulas: Vec<FormulaIngestRecord>,
}

impl FormulaIngestBatch {
    pub fn new(sheet_name: impl Into<String>, formulas: Vec<FormulaIngestRecord>) -> Self {
        Self {
            sheet_name: sheet_name.into(),
            formulas,
        }
    }

    pub fn len(&self) -> usize {
        self.formulas.len()
    }

    pub fn is_empty(&self) -> bool {
        self.formulas.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormulaIngestReport {
    pub mode: FormulaPlaneMode,
    pub formula_cells_seen: u64,
    pub graph_formula_cells_materialized: u64,

    pub shadow_candidate_cells: u64,
    pub shadow_accepted_span_cells: u64,
    pub shadow_fallback_cells: u64,
    pub shadow_templates_interned: u64,
    pub shadow_spans_created: u64,

    pub graph_formula_vertices_avoided_shadow: u64,
    pub ast_roots_avoided_shadow: u64,
    pub edge_rows_avoided_shadow: u64,

    pub graph_vertices_created: u64,
    pub graph_edges_created: u64,

    pub source_formula_events: u64,
    pub source_formula_records_spooled: u64,
    pub source_spool_encoded_bytes: u64,
    pub source_spool_peak_memory_bytes: u64,
    pub source_spool_spilled_bytes: u64,
    pub source_spool_spill_files: u64,
    pub source_spool_replays: u64,
    pub source_ordinary_events: u64,
    pub source_shared_anchor_events: u64,
    pub source_shared_descendant_events: u64,
    pub source_unknown_events: u64,
    pub source_families_seen: u64,
    pub source_family_cells_seen: u64,
    pub source_family_shadow_eligible: u64,
    pub source_family_shadow_eligible_cells: u64,
    pub source_family_promoted: u64,
    pub source_family_promoted_cells: u64,
    pub source_family_fallback: u64,
    pub source_family_fallback_cells: u64,
    pub source_forward_descendants: u64,
    pub source_evidence_limit_fallbacks: u64,
    pub source_evidence_peak_bytes: u64,
    pub source_anchor_parses: u64,
    pub source_anchor_asts: u64,
    pub source_anchor_analyses: u64,
    pub source_descendant_strings_avoided: u64,
    pub source_descendant_events_avoided: u64,
    pub source_descendant_analyses_avoided: u64,
    pub source_compressed_families_prepared: u64,
    pub source_compressed_cells_prepared: u64,
    pub source_partitioned_families_seen: u64,
    pub source_partitioned_families_prepared: u64,
    pub source_partitioned_families_rejected: u64,
    pub source_partition_fragments_prepared: u64,
    pub source_partition_span_cells_prepared: u64,
    pub source_partition_fallback_cells: u64,
    pub source_partition_analyses_reused: u64,
    pub source_partition_function_semantics: u64,
    pub source_partition_holes: u64,
    pub source_partition_ordinary_exceptions: u64,
    pub source_partition_failures: u64,
    pub source_partition_surviving_cells: u64,

    pub fallback_reasons: BTreeMap<String, u64>,
}

impl Default for FormulaIngestReport {
    fn default() -> Self {
        Self {
            mode: FormulaPlaneMode::Off,
            formula_cells_seen: 0,
            graph_formula_cells_materialized: 0,
            shadow_candidate_cells: 0,
            shadow_accepted_span_cells: 0,
            shadow_fallback_cells: 0,
            shadow_templates_interned: 0,
            shadow_spans_created: 0,
            graph_formula_vertices_avoided_shadow: 0,
            ast_roots_avoided_shadow: 0,
            edge_rows_avoided_shadow: 0,
            graph_vertices_created: 0,
            graph_edges_created: 0,
            source_formula_events: 0,
            source_formula_records_spooled: 0,
            source_spool_encoded_bytes: 0,
            source_spool_peak_memory_bytes: 0,
            source_spool_spilled_bytes: 0,
            source_spool_spill_files: 0,
            source_spool_replays: 0,
            source_ordinary_events: 0,
            source_shared_anchor_events: 0,
            source_shared_descendant_events: 0,
            source_unknown_events: 0,
            source_families_seen: 0,
            source_family_cells_seen: 0,
            source_family_shadow_eligible: 0,
            source_family_shadow_eligible_cells: 0,
            source_family_promoted: 0,
            source_family_promoted_cells: 0,
            source_family_fallback: 0,
            source_family_fallback_cells: 0,
            source_forward_descendants: 0,
            source_evidence_limit_fallbacks: 0,
            source_evidence_peak_bytes: 0,
            source_anchor_parses: 0,
            source_anchor_asts: 0,
            source_anchor_analyses: 0,
            source_descendant_strings_avoided: 0,
            source_descendant_events_avoided: 0,
            source_descendant_analyses_avoided: 0,
            source_compressed_families_prepared: 0,
            source_compressed_cells_prepared: 0,
            source_partitioned_families_seen: 0,
            source_partitioned_families_prepared: 0,
            source_partitioned_families_rejected: 0,
            source_partition_fragments_prepared: 0,
            source_partition_span_cells_prepared: 0,
            source_partition_fallback_cells: 0,
            source_partition_analyses_reused: 0,
            source_partition_function_semantics: 0,
            source_partition_holes: 0,
            source_partition_ordinary_exceptions: 0,
            source_partition_failures: 0,
            source_partition_surviving_cells: 0,
            fallback_reasons: BTreeMap::new(),
        }
    }
}

impl FormulaIngestReport {
    pub(crate) fn with_mode(mode: FormulaPlaneMode) -> Self {
        Self {
            mode,
            ..Self::default()
        }
    }

    pub(crate) fn accumulate(&mut self, other: &Self) {
        self.formula_cells_seen = self
            .formula_cells_seen
            .saturating_add(other.formula_cells_seen);
        self.graph_formula_cells_materialized = self
            .graph_formula_cells_materialized
            .saturating_add(other.graph_formula_cells_materialized);
        self.shadow_candidate_cells = self
            .shadow_candidate_cells
            .saturating_add(other.shadow_candidate_cells);
        self.shadow_accepted_span_cells = self
            .shadow_accepted_span_cells
            .saturating_add(other.shadow_accepted_span_cells);
        self.shadow_fallback_cells = self
            .shadow_fallback_cells
            .saturating_add(other.shadow_fallback_cells);
        self.shadow_templates_interned = self
            .shadow_templates_interned
            .saturating_add(other.shadow_templates_interned);
        self.shadow_spans_created = self
            .shadow_spans_created
            .saturating_add(other.shadow_spans_created);
        self.graph_formula_vertices_avoided_shadow = self
            .graph_formula_vertices_avoided_shadow
            .saturating_add(other.graph_formula_vertices_avoided_shadow);
        self.ast_roots_avoided_shadow = self
            .ast_roots_avoided_shadow
            .saturating_add(other.ast_roots_avoided_shadow);
        self.edge_rows_avoided_shadow = self
            .edge_rows_avoided_shadow
            .saturating_add(other.edge_rows_avoided_shadow);
        self.graph_vertices_created = self
            .graph_vertices_created
            .saturating_add(other.graph_vertices_created);
        self.graph_edges_created = self
            .graph_edges_created
            .saturating_add(other.graph_edges_created);
        self.source_formula_events = self
            .source_formula_events
            .saturating_add(other.source_formula_events);
        self.source_formula_records_spooled = self
            .source_formula_records_spooled
            .saturating_add(other.source_formula_records_spooled);
        self.source_spool_encoded_bytes = self
            .source_spool_encoded_bytes
            .saturating_add(other.source_spool_encoded_bytes);
        self.source_spool_peak_memory_bytes = self
            .source_spool_peak_memory_bytes
            .max(other.source_spool_peak_memory_bytes);
        self.source_spool_spilled_bytes = self
            .source_spool_spilled_bytes
            .saturating_add(other.source_spool_spilled_bytes);
        self.source_spool_spill_files = self
            .source_spool_spill_files
            .saturating_add(other.source_spool_spill_files);
        self.source_spool_replays = self
            .source_spool_replays
            .saturating_add(other.source_spool_replays);
        self.source_ordinary_events = self
            .source_ordinary_events
            .saturating_add(other.source_ordinary_events);
        self.source_shared_anchor_events = self
            .source_shared_anchor_events
            .saturating_add(other.source_shared_anchor_events);
        self.source_shared_descendant_events = self
            .source_shared_descendant_events
            .saturating_add(other.source_shared_descendant_events);
        self.source_unknown_events = self
            .source_unknown_events
            .saturating_add(other.source_unknown_events);
        self.source_families_seen = self
            .source_families_seen
            .saturating_add(other.source_families_seen);
        self.source_family_cells_seen = self
            .source_family_cells_seen
            .saturating_add(other.source_family_cells_seen);
        self.source_family_shadow_eligible = self
            .source_family_shadow_eligible
            .saturating_add(other.source_family_shadow_eligible);
        self.source_family_shadow_eligible_cells = self
            .source_family_shadow_eligible_cells
            .saturating_add(other.source_family_shadow_eligible_cells);
        self.source_family_promoted = self
            .source_family_promoted
            .saturating_add(other.source_family_promoted);
        self.source_family_promoted_cells = self
            .source_family_promoted_cells
            .saturating_add(other.source_family_promoted_cells);
        self.source_family_fallback = self
            .source_family_fallback
            .saturating_add(other.source_family_fallback);
        self.source_family_fallback_cells = self
            .source_family_fallback_cells
            .saturating_add(other.source_family_fallback_cells);
        self.source_forward_descendants = self
            .source_forward_descendants
            .saturating_add(other.source_forward_descendants);
        self.source_evidence_limit_fallbacks = self
            .source_evidence_limit_fallbacks
            .saturating_add(other.source_evidence_limit_fallbacks);
        self.source_evidence_peak_bytes = self
            .source_evidence_peak_bytes
            .max(other.source_evidence_peak_bytes);
        self.source_anchor_parses = self
            .source_anchor_parses
            .saturating_add(other.source_anchor_parses);
        self.source_anchor_asts = self
            .source_anchor_asts
            .saturating_add(other.source_anchor_asts);
        self.source_anchor_analyses = self
            .source_anchor_analyses
            .saturating_add(other.source_anchor_analyses);
        self.source_descendant_strings_avoided = self
            .source_descendant_strings_avoided
            .saturating_add(other.source_descendant_strings_avoided);
        self.source_descendant_events_avoided = self
            .source_descendant_events_avoided
            .saturating_add(other.source_descendant_events_avoided);
        self.source_descendant_analyses_avoided = self
            .source_descendant_analyses_avoided
            .saturating_add(other.source_descendant_analyses_avoided);
        self.source_compressed_families_prepared = self
            .source_compressed_families_prepared
            .saturating_add(other.source_compressed_families_prepared);
        self.source_compressed_cells_prepared = self
            .source_compressed_cells_prepared
            .saturating_add(other.source_compressed_cells_prepared);
        self.source_partitioned_families_seen = self
            .source_partitioned_families_seen
            .saturating_add(other.source_partitioned_families_seen);
        self.source_partitioned_families_prepared = self
            .source_partitioned_families_prepared
            .saturating_add(other.source_partitioned_families_prepared);
        self.source_partitioned_families_rejected = self
            .source_partitioned_families_rejected
            .saturating_add(other.source_partitioned_families_rejected);
        self.source_partition_fragments_prepared = self
            .source_partition_fragments_prepared
            .saturating_add(other.source_partition_fragments_prepared);
        self.source_partition_span_cells_prepared = self
            .source_partition_span_cells_prepared
            .saturating_add(other.source_partition_span_cells_prepared);
        self.source_partition_fallback_cells = self
            .source_partition_fallback_cells
            .saturating_add(other.source_partition_fallback_cells);
        self.source_partition_analyses_reused = self
            .source_partition_analyses_reused
            .saturating_add(other.source_partition_analyses_reused);
        self.source_partition_function_semantics = self
            .source_partition_function_semantics
            .saturating_add(other.source_partition_function_semantics);
        self.source_partition_holes = self
            .source_partition_holes
            .saturating_add(other.source_partition_holes);
        self.source_partition_ordinary_exceptions = self
            .source_partition_ordinary_exceptions
            .saturating_add(other.source_partition_ordinary_exceptions);
        self.source_partition_failures = self
            .source_partition_failures
            .saturating_add(other.source_partition_failures);
        self.source_partition_surviving_cells = self
            .source_partition_surviving_cells
            .saturating_add(other.source_partition_surviving_cells);
        for (reason, count) in &other.fallback_reasons {
            let total = self.fallback_reasons.entry(reason.clone()).or_default();
            *total = total.saturating_add(*count);
        }
    }
}
