use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use formualizer_common::{
    ExcelError, ExcelErrorExtra, ExcelErrorKind, ResourceExhaustionDetail, ResourceExhaustionReason,
};

use crate::instant::FzInstant;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EvaluationIncompleteReason {
    FormulaPlaneTopologyCandidates,
    FormulaPlaneTopologyEdges,
    FormulaPlaneTopologyRetainedBytes,
    FormulaPlaneTopologyScratchBytes,
    FormulaPlaneTopologyAllocation,
    FormulaPlaneTopologySemanticStructural,
    DirtyClosureWork,
}

impl EvaluationIncompleteReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FormulaPlaneTopologyCandidates => "formula_plane_topology_candidates",
            Self::FormulaPlaneTopologyEdges => "formula_plane_topology_edges",
            Self::FormulaPlaneTopologyRetainedBytes => "formula_plane_topology_retained_bytes",
            Self::FormulaPlaneTopologyScratchBytes => "formula_plane_topology_scratch_bytes",
            Self::FormulaPlaneTopologyAllocation => "formula_plane_topology_allocation",
            Self::FormulaPlaneTopologySemanticStructural => {
                "formula_plane_topology_semantic_structural"
            }
            Self::DirtyClosureWork => "dirty_closure_work",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SemanticResourceBudget {
    pub max_rows: Option<u32>,
    pub max_columns: Option<u32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdmissionResourceBudget {
    /// Hard cap on the exact final graph vertex count at common mutation preflight.
    pub graph_vertex_hard_limit: Option<usize>,
    /// Hard cap on the exact final graph edge count at common mutation preflight.
    pub graph_edge_hard_limit: Option<usize>,
    /// Hard cap on formula cells actually materialized into the legacy graph.
    pub materialization_cells: Option<u64>,
    /// Hard cap on bytes attributed to newly materialized graph vertices and edges.
    pub materialized_graph_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct GraphAdmission {
    pub final_vertices: usize,
    pub final_edges: usize,
    pub materialization_cells: u64,
    pub added_vertices: usize,
    pub added_edges: usize,
}

impl GraphAdmission {
    pub(crate) fn materialized_graph_bytes(self) -> Result<u64, ResourceLedgerError> {
        let vertices = u64::try_from(self.added_vertices).map_err(|_| {
            ResourceLedgerError::Exhausted(ResourceExhaustionDetail {
                reason: ResourceExhaustionReason::ArithmeticOverflow,
                limit: u64::MAX,
                observed: u64::MAX,
                request_id: None,
            })
        })?;
        let edges = u64::try_from(self.added_edges).map_err(|_| {
            ResourceLedgerError::Exhausted(ResourceExhaustionDetail {
                reason: ResourceExhaustionReason::ArithmeticOverflow,
                limit: u64::MAX,
                observed: u64::MAX,
                request_id: None,
            })
        })?;
        vertices
            .checked_mul(64)
            .and_then(|bytes| {
                edges
                    .checked_mul(16)
                    .and_then(|edge_bytes| bytes.checked_add(edge_bytes))
            })
            .ok_or(ResourceLedgerError::Exhausted(ResourceExhaustionDetail {
                reason: ResourceExhaustionReason::ArithmeticOverflow,
                limit: u64::MAX,
                observed: u64::MAX,
                request_id: None,
            }))
    }
}

pub(crate) fn graph_admission_enabled(budgets: &EvaluationBudgets) -> bool {
    let admission = &budgets.admission;
    admission.graph_vertex_hard_limit.is_some()
        || admission.graph_edge_hard_limit.is_some()
        || admission.materialization_cells.is_some()
        || admission.materialized_graph_bytes.is_some()
}

pub(crate) fn preflight_graph_admission(
    budgets: &EvaluationBudgets,
    usage: GraphAdmission,
    request_id: Option<u64>,
) -> Result<(), ResourceLedgerError> {
    let exhausted = |reason, limit, observed| {
        ResourceLedgerError::Exhausted(ResourceExhaustionDetail {
            reason,
            limit,
            observed,
            request_id,
        })
    };
    if let Some(limit) = budgets.admission.graph_vertex_hard_limit
        && usage.final_vertices > limit
    {
        return Err(exhausted(
            ResourceExhaustionReason::GraphVertices,
            limit as u64,
            usage.final_vertices as u64,
        ));
    }
    if let Some(limit) = budgets.admission.graph_edge_hard_limit
        && usage.final_edges > limit
    {
        return Err(exhausted(
            ResourceExhaustionReason::GraphEdges,
            limit as u64,
            usage.final_edges as u64,
        ));
    }
    if let Some(limit) = budgets.admission.materialization_cells
        && usage.materialization_cells > limit
    {
        return Err(exhausted(
            ResourceExhaustionReason::MaterializationCells,
            limit,
            usage.materialization_cells,
        ));
    }
    let bytes = usage.materialized_graph_bytes()?;
    if let Some(limit) = budgets.admission.materialized_graph_bytes
        && bytes > limit
    {
        return Err(exhausted(ResourceExhaustionReason::Admission, limit, bytes));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetainedResourceBudget {
    pub total_bytes: Option<u64>,
    pub mixed_cache_bytes: Option<u64>,
    pub lookup_cache_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScratchResourceBudget {
    pub total_bytes: Option<u64>,
    pub schedule_discovery_bytes: Option<u64>,
    pub graph_source_bytes: Option<u64>,
    pub spill_overlay_bytes: Option<u64>,
    /// Request scratch backing policy. Declarative until disk-backed scratch is activated.
    pub disk_scratch_policy: Option<DiskScratchPolicy>,
    /// Most cells one range or array value may have when it is materialised
    /// as a dense array (a range turned into an array value, an array
    /// operator's result, a function that copies its input). Exceeding it
    /// gives `#NUM!` before anything is allocated. Cells are counted after
    /// whole-row and whole-column references are trimmed to the used region.
    /// `None` means the default, 2^24 (16,777,216) cells, the bound the
    /// generated-array functions (SEQUENCE, RANDARRAY, MAKEARRAY, ...) use.
    pub materialized_array_cells: Option<u64>,
    /// Most UTF-8 bytes of text one array may hold while an operator or a
    /// function builds it (`"x"&A1:A9`, `REPT("x",B1:B9)`, `MAKEARRAY`, ...).
    /// The cell budget alone does not bound memory: one cell may hold 32,767
    /// characters. Exceeding it gives `#NUM!`; the array is refused as soon
    /// as its text passes the budget, and before anything is allocated when
    /// one value fills it. `None` means the default, 256 MiB.
    pub materialized_array_text_bytes: Option<u64>,
}

/// Default for [`ScratchResourceBudget::materialized_array_cells`].
pub(crate) const DEFAULT_MATERIALIZED_ARRAY_CELLS: u64 = 1 << 24;

/// Default for [`ScratchResourceBudget::materialized_array_text_bytes`].
pub(crate) const DEFAULT_MATERIALIZED_ARRAY_TEXT_BYTES: u64 = 256 << 20;

/// The text one array under construction holds, charged against
/// [`ScratchResourceBudget::materialized_array_text_bytes`] as its elements
/// are produced. Only text is charged: every other value has a fixed size,
/// which the cell budget already bounds.
#[derive(Debug)]
pub(crate) struct ArrayTextMeter {
    used: u64,
    budget: u64,
}

impl ArrayTextMeter {
    #[inline]
    pub(crate) fn new(budget: u64) -> Self {
        Self { used: 0, budget }
    }

    /// Charges one element. `#NUM!` once the array's text exceeds the budget.
    #[inline]
    pub(crate) fn charge(
        &mut self,
        value: &formualizer_common::LiteralValue,
    ) -> Result<(), ExcelError> {
        match value {
            formualizer_common::LiteralValue::Text(text) => self.charge_bytes(text.len() as u64, 1),
            _ => Ok(()),
        }
    }

    /// Charges `count` elements of `bytes` each, before any of them exists:
    /// the check for a value that is repeated across an array (a scalar
    /// operand of `&`, a pad value).
    #[inline]
    pub(crate) fn charge_bytes(&mut self, bytes: u64, count: u64) -> Result<(), ExcelError> {
        self.used = self.used.saturating_add(bytes.saturating_mul(count));
        if self.used > self.budget {
            return Err(materialization_budget_error());
        }
        Ok(())
    }
}

/// What one column of a materialised array costs, in cells, whatever its
/// height. With the default budget this caps a one-row array at 131,072
/// columns.
pub(crate) const MATERIALIZED_COLUMN_OVERHEAD_CELLS: u64 = 128;

/// Arrays no wider than a sheet (16,384 columns) are charged by cell count
/// alone.
pub(crate) const MATERIALIZED_UNCHARGED_COLS: usize = 16_384;

/// `#NUM!` when a `rows x cols` dense array would exceed `budget` cells.
/// Overflowing products fail closed. One multiply and one compare: call it
/// once per materialisation, before allocating, never per cell.
#[inline]
pub(crate) fn materialized_cells_exceed(
    rows: usize,
    cols: usize,
    budget: u64,
) -> Option<ExcelError> {
    if rows == 0 || cols == 0 {
        return None;
    }
    // A dense array is stored by column, and a column costs about as much as
    // `MATERIALIZED_COLUMN_OVERHEAD_CELLS` cells however short it is. Up to
    // the grid's width that overhead is bounded (tens of MB); an array wider
    // than the grid, which can only be an intermediate, is charged for at
    // least that many rows per column (#621: a 1 x 1,048,576 array is 1M
    // cells but gigabytes of column lanes).
    let charged_rows = if cols > MATERIALIZED_UNCHARGED_COLS {
        (rows as u64).max(MATERIALIZED_COLUMN_OVERHEAD_CELLS)
    } else {
        rows as u64
    };
    match charged_rows.checked_mul(cols as u64) {
        Some(cells) if cells <= budget => None,
        _ => Some(materialization_budget_error()),
    }
}

#[cold]
#[inline(never)]
pub(crate) fn materialization_budget_error() -> ExcelError {
    // The same bare #NUM! the generated-array guard has always returned.
    ExcelError::new(ExcelErrorKind::Num)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkResourceBudget {
    pub max_work_units: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeadlineResourceBudget {
    pub max_elapsed: Option<Duration>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OptimizationResourceBudget {
    pub mixed_cache_candidates: Option<usize>,
    pub mixed_cache_edges: Option<usize>,
    pub max_threads: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EvaluationBudgets {
    pub semantic: SemanticResourceBudget,
    pub admission: AdmissionResourceBudget,
    pub retained: RetainedResourceBudget,
    pub scratch: ScratchResourceBudget,
    pub work: WorkResourceBudget,
    pub deadline: DeadlineResourceBudget,
    pub optimization: OptimizationResourceBudget,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskScratchPolicy {
    NativeTemporary,
    MemoryOnly,
}

impl DiskScratchPolicy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NativeTemporary => "native_temporary",
            Self::MemoryOnly => "memory_only",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceEnvelope {
    pub retained_bytes: u64,
    pub request_scratch_bytes: u64,
    pub materialized_graph_bytes: u64,
    pub max_work_units: u64,
    pub deadline: Option<Duration>,
    pub max_threads: usize,
    pub disk_scratch: DiskScratchPolicy,
}

impl ResourceEnvelope {
    /// Deterministically derive detailed budgets from this aggregate envelope.
    pub fn to_budgets(&self) -> EvaluationBudgets {
        let cache_pool = self.retained_bytes / 8;
        let mixed_cache = cache_pool.saturating_mul(60) / 100;
        let lookup_cache = cache_pool.saturating_sub(mixed_cache);
        let schedule = self.request_scratch_bytes / 2;
        let graph_source = self.request_scratch_bytes.saturating_mul(35) / 100;
        let spill_overlay = self
            .request_scratch_bytes
            .saturating_sub(schedule)
            .saturating_sub(graph_source);
        EvaluationBudgets {
            admission: AdmissionResourceBudget {
                materialized_graph_bytes: Some(self.materialized_graph_bytes),
                ..AdmissionResourceBudget::default()
            },
            retained: RetainedResourceBudget {
                total_bytes: Some(self.retained_bytes),
                mixed_cache_bytes: Some(mixed_cache),
                lookup_cache_bytes: Some(lookup_cache),
            },
            scratch: ScratchResourceBudget {
                total_bytes: Some(self.request_scratch_bytes),
                schedule_discovery_bytes: Some(schedule),
                graph_source_bytes: Some(graph_source),
                spill_overlay_bytes: Some(spill_overlay),
                disk_scratch_policy: Some(self.disk_scratch),
                materialized_array_cells: None,
                materialized_array_text_bytes: None,
            },
            work: WorkResourceBudget {
                max_work_units: Some(self.max_work_units),
            },
            deadline: DeadlineResourceBudget {
                max_elapsed: self.deadline,
            },
            optimization: OptimizationResourceBudget {
                mixed_cache_candidates: Some(
                    usize::try_from(mixed_cache / 64).unwrap_or(usize::MAX),
                ),
                mixed_cache_edges: Some(usize::try_from(mixed_cache / 64).unwrap_or(usize::MAX)),
                max_threads: Some(self.max_threads),
            },
            ..EvaluationBudgets::default()
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum LegacyResourceConfigDisposition {
    #[default]
    NotPresent,
    Mapped,
    IgnoredByExplicitBudget,
}

impl LegacyResourceConfigDisposition {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotPresent => "not_present",
            Self::Mapped => "mapped",
            Self::IgnoredByExplicitBudget => "ignored_by_explicit_budget",
        }
    }
}

/// Field-level disposition of deprecated resource configuration.
///
/// Every legacy value fills only its otherwise-unset destination budget field. An explicit
/// destination wins independently, so one `max_memory_mb` value can map to retained memory while
/// being ignored for scratch memory. Engines expose at most one diagnostic containing all fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvaluationResourceConfigDiagnostic {
    pub max_vertices: LegacyResourceConfigDisposition,
    pub max_memory_mb_retained: LegacyResourceConfigDisposition,
    pub max_memory_mb_scratch: LegacyResourceConfigDisposition,
    pub max_eval_time: LegacyResourceConfigDisposition,
    /// Compatibility diagnostic field. Always false now that common admission is active.
    pub graph_admission_activation_deferred_to_c2: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedEvaluationBudgets {
    pub budgets: EvaluationBudgets,
    pub diagnostic: Option<EvaluationResourceConfigDiagnostic>,
}

pub(crate) fn split_legacy_memory_bytes(bytes: u64) -> (u64, u64) {
    let scratch = bytes / 2;
    (bytes.saturating_sub(scratch), scratch)
}

pub(crate) fn resolve_evaluation_budgets(
    explicit: &EvaluationBudgets,
    max_vertices: Option<usize>,
    max_memory_mb: Option<usize>,
    max_eval_time: Option<Duration>,
) -> ResolvedEvaluationBudgets {
    let legacy_present =
        max_vertices.is_some() || max_memory_mb.is_some() || max_eval_time.is_some();
    if !legacy_present {
        return ResolvedEvaluationBudgets {
            budgets: explicit.clone(),
            diagnostic: None,
        };
    }

    let mut budgets = explicit.clone();
    let mut diagnostic = EvaluationResourceConfigDiagnostic {
        max_vertices: LegacyResourceConfigDisposition::NotPresent,
        max_memory_mb_retained: LegacyResourceConfigDisposition::NotPresent,
        max_memory_mb_scratch: LegacyResourceConfigDisposition::NotPresent,
        max_eval_time: LegacyResourceConfigDisposition::NotPresent,
        graph_admission_activation_deferred_to_c2: false,
    };
    if let Some(max_vertices) = max_vertices {
        if budgets.admission.graph_vertex_hard_limit.is_none() {
            budgets.admission.graph_vertex_hard_limit = Some(max_vertices);
            diagnostic.max_vertices = LegacyResourceConfigDisposition::Mapped;
        } else {
            diagnostic.max_vertices = LegacyResourceConfigDisposition::IgnoredByExplicitBudget;
        }
    }
    if let Some(max_eval_time) = max_eval_time {
        if budgets.deadline.max_elapsed.is_none() {
            budgets.deadline.max_elapsed = Some(max_eval_time);
            diagnostic.max_eval_time = LegacyResourceConfigDisposition::Mapped;
        } else {
            diagnostic.max_eval_time = LegacyResourceConfigDisposition::IgnoredByExplicitBudget;
        }
    }
    if let Some(memory_mb) = max_memory_mb {
        let bytes = u64::try_from(memory_mb)
            .unwrap_or(u64::MAX)
            .saturating_mul(1024 * 1024);
        let (retained, scratch) = split_legacy_memory_bytes(bytes);
        if budgets.retained.total_bytes.is_none() {
            budgets.retained.total_bytes = Some(retained);
            diagnostic.max_memory_mb_retained = LegacyResourceConfigDisposition::Mapped;
        } else {
            diagnostic.max_memory_mb_retained =
                LegacyResourceConfigDisposition::IgnoredByExplicitBudget;
        }
        if budgets.scratch.total_bytes.is_none() {
            budgets.scratch.total_bytes = Some(scratch);
            diagnostic.max_memory_mb_scratch = LegacyResourceConfigDisposition::Mapped;
        } else {
            diagnostic.max_memory_mb_scratch =
                LegacyResourceConfigDisposition::IgnoredByExplicitBudget;
        }
    }
    ResolvedEvaluationBudgets {
        budgets,
        diagnostic: Some(diagnostic),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResourceLedgerError {
    Exhausted(ResourceExhaustionDetail),
    ReleaseUnderflow {
        reason: ResourceExhaustionReason,
        reserved: u64,
        released: u64,
    },
}

impl ResourceLedgerError {
    pub fn into_excel_error(self) -> ExcelError {
        let detail = match self {
            Self::Exhausted(detail) => detail,
            Self::ReleaseUnderflow {
                reserved, released, ..
            } => ResourceExhaustionDetail {
                reason: ResourceExhaustionReason::ArithmeticOverflow,
                limit: reserved,
                observed: released,
                request_id: None,
            },
        };
        ExcelError::new(ExcelErrorKind::NImpl)
            .with_message(format!(
                "evaluation resource exhausted: {} (observed {}, limit {})",
                detail.reason.as_str(),
                detail.observed,
                detail.limit
            ))
            .with_extra(ExcelErrorExtra::Resource {
                detail: Box::new(detail),
            })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResourceLedgerSnapshot {
    pub retained_limit: Option<u64>,
    pub mixed_cache_limit: Option<u64>,
    pub retained_current: u64,
    pub retained_peak: u64,
    pub scratch_limit: Option<u64>,
    pub schedule_discovery_limit: Option<u64>,
    pub scratch_current: u64,
    pub scratch_peak: u64,
    pub disk_scratch_policy: Option<DiskScratchPolicy>,
    pub work_limit: Option<u64>,
    pub work_charged: u64,
    pub deadline_ns: Option<u64>,
    pub deadline_checkpoints: u64,
    pub exhaustion: Option<ResourceExhaustionReason>,
}

type ElapsedClock = Arc<dyn Fn() -> Duration + Send + Sync>;

/// Internal accounting mechanism for a single evaluation request.
///
/// The budget and snapshot *data* types in this module are public so callers can
/// configure limits and read outcomes. The ledger itself drives reserve/release
/// pairing and work charging inside the engine, and publishing that protocol would
/// freeze an internal contract that no external caller can meaningfully use.
pub(crate) struct ResourceLedger {
    request_id: Option<u64>,
    budgets: EvaluationBudgets,
    retained_current: u64,
    retained_peak: u64,
    mixed_cache_current: u64,
    scratch_current: u64,
    scratch_peak: u64,
    work_charged: u64,
    deadline_checkpoints: u64,
    exhaustion: Option<ResourceExhaustionReason>,
    elapsed: ElapsedClock,
    active_elapsed_before_step: Duration,
    recalc_retained_current: u64,
}

impl fmt::Debug for ResourceLedger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResourceLedger")
            .field("request_id", &self.request_id)
            .field("budgets", &self.budgets)
            .field("snapshot", &self.snapshot())
            .finish()
    }
}

impl ResourceLedger {
    pub fn new(request_id: Option<u64>, budgets: EvaluationBudgets) -> Self {
        let started = FzInstant::now();
        Self::with_elapsed_clock(request_id, budgets, Arc::new(move || started.elapsed()))
    }

    fn with_elapsed_clock(
        request_id: Option<u64>,
        budgets: EvaluationBudgets,
        elapsed: ElapsedClock,
    ) -> Self {
        Self {
            request_id,
            budgets,
            retained_current: 0,
            retained_peak: 0,
            mixed_cache_current: 0,
            scratch_current: 0,
            scratch_peak: 0,
            work_charged: 0,
            deadline_checkpoints: 0,
            exhaustion: None,
            elapsed,
            active_elapsed_before_step: Duration::ZERO,
            recalc_retained_current: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_test_elapsed_clock(
        request_id: Option<u64>,
        budgets: EvaluationBudgets,
        elapsed: ElapsedClock,
    ) -> Self {
        Self::with_elapsed_clock(request_id, budgets, elapsed)
    }

    pub(crate) fn account_recalc_retained(
        &mut self,
        bytes: u64,
    ) -> Result<(), ResourceLedgerError> {
        self.release_retained(self.recalc_retained_current)?;
        self.recalc_retained_current = 0;
        self.reserve_retained(bytes)?;
        self.recalc_retained_current = bytes;
        Ok(())
    }

    pub(crate) fn resume_job(&mut self, work: u64, elapsed: Duration) {
        self.work_charged = work;
        self.active_elapsed_before_step = elapsed;
    }

    fn exhausted(
        &mut self,
        reason: ResourceExhaustionReason,
        limit: u64,
        observed: u64,
    ) -> ResourceLedgerError {
        self.exhaustion = Some(reason);
        ResourceLedgerError::Exhausted(ResourceExhaustionDetail {
            reason,
            limit,
            observed,
            request_id: self.request_id,
        })
    }

    /// Observe retained ownership without activating the C1b retained cap.
    pub(crate) fn observe_retained(&mut self, bytes: u64) {
        self.retained_current = self.retained_current.saturating_add(bytes);
        self.retained_peak = self.retained_peak.max(self.retained_current);
    }

    /// Observe scoped scratch ownership without activating non-C1b scratch fields.
    pub(crate) fn observe_scratch(&mut self, bytes: u64) {
        self.scratch_current = self.scratch_current.saturating_add(bytes);
        self.scratch_peak = self.scratch_peak.max(self.scratch_current);
    }

    fn minimum_limit(first: Option<u64>, second: Option<u64>) -> Option<u64> {
        match (first, second) {
            (Some(first), Some(second)) => Some(first.min(second)),
            (Some(limit), None) | (None, Some(limit)) => Some(limit),
            (None, None) => None,
        }
    }

    pub(crate) fn mixed_cache_limit(&self) -> Option<u64> {
        Self::minimum_limit(
            self.budgets.retained.total_bytes,
            self.budgets.retained.mixed_cache_bytes,
        )
    }

    pub(crate) fn schedule_discovery_limit(&self) -> Option<u64> {
        Self::minimum_limit(
            self.budgets.scratch.total_bytes,
            self.budgets.scratch.schedule_discovery_bytes,
        )
    }

    pub(crate) fn graph_source_limit(&self) -> Option<u64> {
        Self::minimum_limit(
            self.budgets.scratch.total_bytes,
            self.budgets.scratch.graph_source_bytes,
        )
    }

    pub(crate) fn disk_scratch_policy(&self) -> Option<DiskScratchPolicy> {
        self.budgets.scratch.disk_scratch_policy
    }

    pub(crate) fn can_reserve_schedule_discovery(&self, bytes: u64) -> bool {
        let Some(next) = self.scratch_current.checked_add(bytes) else {
            return false;
        };
        self.schedule_discovery_limit()
            .is_none_or(|limit| next <= limit)
    }

    pub(crate) fn account_mixed_cache(&mut self, bytes: u64) -> Result<(), ResourceLedgerError> {
        let Some(without_previous) = self.retained_current.checked_sub(self.mixed_cache_current)
        else {
            return Err(ResourceLedgerError::ReleaseUnderflow {
                reason: ResourceExhaustionReason::RetainedMemory,
                reserved: self.retained_current,
                released: self.mixed_cache_current,
            });
        };
        let Some(next) = without_previous.checked_add(bytes) else {
            return Err(self.exhausted(
                ResourceExhaustionReason::ArithmeticOverflow,
                u64::MAX,
                u64::MAX,
            ));
        };
        if let Some(limit) = self.mixed_cache_limit()
            && next > limit
        {
            return Err(self.exhausted(ResourceExhaustionReason::RetainedMemory, limit, next));
        }
        self.retained_current = next;
        self.mixed_cache_current = bytes;
        self.retained_peak = self.retained_peak.max(next);
        Ok(())
    }

    pub(crate) fn reserve_graph_source(&mut self, bytes: u64) -> Result<(), ResourceLedgerError> {
        let Some(next) = self.scratch_current.checked_add(bytes) else {
            return Err(self.exhausted(
                ResourceExhaustionReason::ArithmeticOverflow,
                u64::MAX,
                u64::MAX,
            ));
        };
        if let Some(limit) = self.graph_source_limit()
            && next > limit
        {
            return Err(self.exhausted(ResourceExhaustionReason::ScratchMemory, limit, next));
        }
        self.scratch_current = next;
        self.scratch_peak = self.scratch_peak.max(next);
        Ok(())
    }

    pub(crate) fn reserve_schedule_discovery(
        &mut self,
        bytes: u64,
    ) -> Result<(), ResourceLedgerError> {
        let Some(next) = self.scratch_current.checked_add(bytes) else {
            return Err(self.exhausted(
                ResourceExhaustionReason::ArithmeticOverflow,
                u64::MAX,
                u64::MAX,
            ));
        };
        if let Some(limit) = self.schedule_discovery_limit()
            && next > limit
        {
            return Err(self.exhausted(ResourceExhaustionReason::ScratchMemory, limit, next));
        }
        self.scratch_current = next;
        self.scratch_peak = self.scratch_peak.max(next);
        Ok(())
    }

    pub fn reserve_retained(&mut self, bytes: u64) -> Result<(), ResourceLedgerError> {
        let Some(next) = self.retained_current.checked_add(bytes) else {
            return Err(self.exhausted(
                ResourceExhaustionReason::ArithmeticOverflow,
                u64::MAX,
                u64::MAX,
            ));
        };
        if let Some(limit) = self.budgets.retained.total_bytes
            && next > limit
        {
            return Err(self.exhausted(ResourceExhaustionReason::RetainedMemory, limit, next));
        }
        self.retained_current = next;
        self.retained_peak = self.retained_peak.max(next);
        Ok(())
    }

    pub fn release_retained(&mut self, bytes: u64) -> Result<(), ResourceLedgerError> {
        let Some(next) = self.retained_current.checked_sub(bytes) else {
            return Err(ResourceLedgerError::ReleaseUnderflow {
                reason: ResourceExhaustionReason::RetainedMemory,
                reserved: self.retained_current,
                released: bytes,
            });
        };
        self.retained_current = next;
        Ok(())
    }

    pub fn reserve_scratch(&mut self, bytes: u64) -> Result<(), ResourceLedgerError> {
        let Some(next) = self.scratch_current.checked_add(bytes) else {
            return Err(self.exhausted(
                ResourceExhaustionReason::ArithmeticOverflow,
                u64::MAX,
                u64::MAX,
            ));
        };
        if let Some(limit) = self.budgets.scratch.total_bytes
            && next > limit
        {
            return Err(self.exhausted(ResourceExhaustionReason::ScratchMemory, limit, next));
        }
        self.scratch_current = next;
        self.scratch_peak = self.scratch_peak.max(next);
        Ok(())
    }

    pub fn release_scratch(&mut self, bytes: u64) -> Result<(), ResourceLedgerError> {
        let Some(next) = self.scratch_current.checked_sub(bytes) else {
            return Err(ResourceLedgerError::ReleaseUnderflow {
                reason: ResourceExhaustionReason::ScratchMemory,
                reserved: self.scratch_current,
                released: bytes,
            });
        };
        self.scratch_current = next;
        Ok(())
    }

    pub(crate) fn scratch_checkpoint(&self) -> u64 {
        self.scratch_current
    }

    pub(crate) fn release_scratch_to(
        &mut self,
        checkpoint: u64,
    ) -> Result<(), ResourceLedgerError> {
        if checkpoint > self.scratch_current {
            return Err(ResourceLedgerError::ReleaseUnderflow {
                reason: ResourceExhaustionReason::ScratchMemory,
                reserved: self.scratch_current,
                released: checkpoint,
            });
        }
        self.scratch_current = checkpoint;
        Ok(())
    }

    pub fn release_all_scratch(&mut self) {
        self.scratch_current = 0;
    }

    pub fn charge_work(&mut self, units: u64) -> Result<(), ResourceLedgerError> {
        let Some(next) = self.work_charged.checked_add(units) else {
            return Err(self.exhausted(
                ResourceExhaustionReason::ArithmeticOverflow,
                u64::MAX,
                u64::MAX,
            ));
        };
        if let Some(limit) = self.budgets.work.max_work_units
            && next > limit
        {
            return Err(self.exhausted(ResourceExhaustionReason::WorkUnits, limit, next));
        }
        self.work_charged = next;
        Ok(())
    }

    /// Whether the request has a deadline or a work-unit limit, the two
    /// budgets a function can run into mid-call.
    #[inline]
    pub(crate) fn limits_time_or_work(&self) -> bool {
        self.budgets.deadline.max_elapsed.is_some() || self.budgets.work.max_work_units.is_some()
    }

    /// Time left before the deadline and the configured limit, if one is set.
    pub(crate) fn deadline_remaining(&self) -> Option<(Duration, Duration)> {
        let limit = self.budgets.deadline.max_elapsed?;
        let elapsed = (self.elapsed)().saturating_add(self.active_elapsed_before_step);
        Some((limit.saturating_sub(elapsed), limit))
    }

    /// `(work charged so far, work limit)`.
    pub(crate) fn work_state(&self) -> (u64, Option<u64>) {
        (self.work_charged, self.budgets.work.max_work_units)
    }

    pub fn checkpoint_deadline(&mut self) -> Result<(), ResourceLedgerError> {
        self.preflight_commit_window(Duration::ZERO)
    }

    pub(crate) fn preflight_commit_window(
        &mut self,
        estimate: Duration,
    ) -> Result<(), ResourceLedgerError> {
        self.deadline_checkpoints = self.deadline_checkpoints.saturating_add(1);
        let Some(limit) = self.budgets.deadline.max_elapsed else {
            return Ok(());
        };
        let elapsed = (self.elapsed)().saturating_add(self.active_elapsed_before_step);
        let projected = elapsed.checked_add(estimate).unwrap_or(Duration::MAX);
        if projected >= limit {
            let limit_ns = u64::try_from(limit.as_nanos()).unwrap_or(u64::MAX);
            let observed_ns = u64::try_from(projected.as_nanos()).unwrap_or(u64::MAX);
            return Err(self.exhausted(ResourceExhaustionReason::Deadline, limit_ns, observed_ns));
        }
        Ok(())
    }

    pub fn snapshot(&self) -> ResourceLedgerSnapshot {
        ResourceLedgerSnapshot {
            retained_limit: self.budgets.retained.total_bytes,
            mixed_cache_limit: self.mixed_cache_limit(),
            retained_current: self.retained_current,
            retained_peak: self.retained_peak,
            scratch_limit: self.budgets.scratch.total_bytes,
            schedule_discovery_limit: self.schedule_discovery_limit(),
            scratch_current: self.scratch_current,
            scratch_peak: self.scratch_peak,
            disk_scratch_policy: self.budgets.scratch.disk_scratch_policy,
            work_limit: self.budgets.work.max_work_units,
            work_charged: self.work_charged,
            deadline_ns: self
                .budgets
                .deadline
                .max_elapsed
                .map(|duration| u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)),
            deadline_checkpoints: self.deadline_checkpoints,
            exhaustion: self.exhaustion,
        }
    }
}

#[cfg(test)]
mod array_text_meter_tests {
    use super::*;
    use formualizer_common::LiteralValue;

    #[test]
    fn only_text_is_charged_and_the_budget_is_inclusive() {
        let mut meter = ArrayTextMeter::new(10);
        for value in [
            LiteralValue::Number(1.0),
            LiteralValue::Boolean(true),
            LiteralValue::Empty,
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
        ] {
            meter.charge(&value).unwrap();
        }
        // Bytes, not characters: `é` is two.
        meter.charge(&LiteralValue::Text("ééé".into())).unwrap();
        meter.charge(&LiteralValue::Text("abcd".into())).unwrap();
        let error = meter.charge(&LiteralValue::Text("x".into())).unwrap_err();
        assert_eq!(error.kind, ExcelErrorKind::Num);
        // Once over, it stays over.
        assert!(meter.charge(&LiteralValue::Text(String::new())).is_err());
    }

    #[test]
    fn a_repeated_value_is_charged_before_it_exists() {
        assert!(
            ArrayTextMeter::new(1 << 20)
                .charge_bytes(1024, 1024)
                .is_ok()
        );
        assert!(
            ArrayTextMeter::new(1 << 20)
                .charge_bytes(1024, 1025)
                .is_err()
        );
        // Products that do not fit `u64` are over any budget.
        assert!(
            ArrayTextMeter::new(u64::MAX - 1)
                .charge_bytes(u64::MAX, u64::MAX)
                .is_err()
        );
        assert!(ArrayTextMeter::new(0).charge_bytes(0, u64::MAX).is_ok());
    }

    #[test]
    fn the_default_budget_holds_a_thousand_full_cells() {
        // 32,767 four-byte characters is the most one cell's text can take.
        let full_cell = 32_767 * 4;
        assert!(DEFAULT_MATERIALIZED_ARRAY_TEXT_BYTES / full_cell >= 1_000);
        assert_eq!(
            EvaluationBudgets::default()
                .scratch
                .materialized_array_text_bytes,
            None
        );
    }
}
