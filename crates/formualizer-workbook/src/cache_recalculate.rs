//! Strict cache-only XLSX recalculation, without a rich document model.
//! Public types retain their stable paths; implementation lives in the XLSX layer.
use crate::recalculate::{DEFAULT_ERROR_LOCATION_LIMIT, RecalculateSummary};
use chrono::{DateTime, Utc};
use formualizer_eval::engine::{CancelToken, EvalConfig};

pub use crate::xlsx::recalculate::recalculate_xlsx_bytes;
#[cfg(not(target_arch = "wasm32"))]
pub use crate::xlsx::recalculate::recalculate_xlsx_file;

/// Bounds apply to actual decompression, XML depth/cells and output, not only ZIP headers.
#[derive(Debug, Clone)]
pub struct XlsxRecalculateLimits {
    pub max_input_bytes: usize,
    pub max_entries: usize,
    pub max_expanded_bytes: usize,
    pub max_worksheet_bytes: usize,
    pub max_formula_cells: usize,
    pub max_output_bytes: usize,
    pub max_xml_depth: usize,
    pub max_cells: usize,
    /// Limits the width of the native per-column ingestion builders.
    pub max_columns: u32,
    /// Most UTF-8 bytes of cell text the workbook's values may hold, summed
    /// over every cell of every sheet. A shared string is charged once per
    /// cell that refers to it, because that is how it is stored: the other
    /// limits bound the string table and the cell count, not their product.
    /// Default 256 MiB.
    pub max_text_bytes: usize,
    /// Exact logical operation evidence roots and distinct owned text capacity.
    pub max_operation_roots: usize,
    pub max_operation_text_bytes: usize,
    /// Dependency query plus a pre-admitted publication membership work bound,
    /// root/returned items, and requested owned-vector capacity. These are not
    /// total RSS/CPU bounds.
    pub max_affected_work: u64,
    pub max_affected_regions: usize,
    pub max_affected_scratch_bytes: usize,
}
impl Default for XlsxRecalculateLimits {
    fn default() -> Self {
        Self {
            max_input_bytes: 64 << 20,
            max_entries: 10_000,
            max_expanded_bytes: 256 << 20,
            max_worksheet_bytes: 128 << 20,
            max_formula_cells: 100_000,
            max_output_bytes: 64 << 20,
            max_xml_depth: 128,
            max_cells: 8_000_000,
            max_columns: 256,
            max_text_bytes: 256 << 20,
            max_operation_roots: 100_000,
            max_operation_text_bytes: 8 << 20,
            max_affected_work: 10_000_000,
            max_affected_regions: 100_000,
            max_affected_scratch_bytes: 32 << 20,
        }
    }
}
/// What recalculation does when formulas read external workbook links.
/// Links are never refreshed under either policy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExternalLinkPolicy {
    /// Read the values Excel last stored in the workbook for each link
    /// (reported in [`XlsxRecalculateResult::external_links_used`]).
    #[default]
    Cached,
    /// Refuse (`IoError::Unsupported`, feature `external link values`) a
    /// workbook whose calculation reads any external link value; workbooks
    /// whose links nothing reads still recalculate. Decided after
    /// calculation, so other refusals keep their reasons; nothing is
    /// published.
    Refuse,
}
/// Source admission/publication policy. Strict preserves the historical guards.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum XlsxRecalculateProfile {
    #[default]
    Strict,
    Workbook,
}

/// The source date system is authoritative; other evaluation policies come from `eval_config`.
#[derive(Debug, Clone)]
pub struct XlsxRecalculateOptions {
    pub profile: XlsxRecalculateProfile,
    /// Require no known feature/initial-state gaps; valid Excel errors are allowed.
    pub require_complete: bool,
    pub eval_config: EvalConfig,
    /// Portable source-aware overrides. None preserves the legacy raw config route.
    pub calculation: Option<crate::SourceCalculationPolicy>,
    pub cancel: Option<CancelToken>,
    pub limits: XlsxRecalculateLimits,
    pub error_location_limit: usize,
    /// Opt in to measured physical dispatch/observation counters. Disabled
    /// metrics are reported as None, distinct from a measured zero.
    pub physical_telemetry: bool,
    /// See [`ExternalLinkPolicy`]; defaults to reading cached values.
    pub external_links: ExternalLinkPolicy,
    /// Which formulas keep their legacy (pre-dynamic-array) meaning.
    pub legacy_formulas: LegacyFormulaEvidence,
}

/// Which formulas without dynamic-array metadata are read as legacy formulas
/// (implicit intersection where a value is expected), as Excel reads them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LegacyFormulaEvidence {
    /// Formulas listed in `xl/calcChain.xml` and shared formula families, or
    /// every ordinary formula under the `Workbook` profile when the package
    /// carries dynamic-array metadata; other formulas keep dynamic-array
    /// evaluation (files from writers that emit neither, such as openpyxl).
    #[default]
    CalcChain,
    /// Every formula without dynamic-array metadata, as Excel itself reads a
    /// file. For workbooks from spreadsheet applications or templates that
    /// carry no calc chain.
    Always,
}
impl Default for XlsxRecalculateOptions {
    fn default() -> Self {
        Self {
            profile: XlsxRecalculateProfile::Strict,
            require_complete: false,
            eval_config: EvalConfig::default(),
            calculation: None,
            cancel: None,
            limits: XlsxRecalculateLimits::default(),
            error_location_limit: DEFAULT_ERROR_LOCATION_LIMIT,
            physical_telemetry: false,
            external_links: ExternalLinkPolicy::default(),
            legacy_formulas: LegacyFormulaEvidence::default(),
        }
    }
}
impl XlsxRecalculateOptions {
    /// Opt into workbook-aware settings and sparse source admission.
    /// Byte, actual-cell, formula and output limits remain explicit and bounded.
    pub fn workbook() -> Self {
        let mut options = Self {
            profile: XlsxRecalculateProfile::Workbook,
            calculation: Some(crate::SourceCalculationPolicy::default()),
            ..Default::default()
        };
        options.limits.max_columns = 16_384;
        options
    }
}

/// `cache_cells_changed` counts physical caches actually patched, not engine deltas.
#[derive(Debug, Clone)]
pub struct XlsxRecalculateResult {
    pub bytes: Vec<u8>,
    pub summary: RecalculateSummary,
    pub formula_cells: usize,
    pub cache_cells_changed: usize,
    pub worksheet_parts_changed: usize,
    /// The UTC instant `NOW()`/`TODAY()` observed in this run, interpreted in
    /// `eval_config.deterministic_mode.timezone()`. It is the fixed timestamp
    /// in deterministic mode, otherwise the single system-clock sample (whole
    /// seconds) taken immediately before evaluation. `None` only when the build has no
    /// system clock and no fixed timestamp was supplied (such builds refuse
    /// `TODAY`/`NOW` workbooks).
    pub clock_now_utc: Option<DateTime<Utc>>,
    /// External links whose cached values the calculation read (each
    /// `xl/externalLinks` part a formula or used defined name references).
    /// Links are never refreshed: these values are the ones Excel last
    /// stored in the workbook.
    pub external_links_used: usize,
    /// Effective portable settings and their origins, when explicitly requested.
    pub calculation: Option<crate::ResolvedSourceCalculation>,
    pub coverage: crate::SourceCalculationCoverage,
    pub coverage_scope: crate::SourceCoverageScope,
    pub caches_invalidated: usize,
    pub calculation_flags_changed: bool,
    pub operation_diagnostics: crate::SourceOperationDiagnostics,
}

/// What an edited cell of a source-preserving workbook holds.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum XlsxCellContent {
    /// A finite number.
    Number(f64),
    /// Text, written as an inline string.
    Text(String),
    Boolean(bool),
    /// No value. The cell keeps its format.
    Clear,
    /// Formula text, with or without the leading `=`. Not editable yet: it is
    /// refused, like [`Workbook::set_formula`](crate::Workbook::set_formula)
    /// on a source-preserving workbook.
    Formula(String),
}

/// One cell edit of a source-preserving workbook. Rows and columns are
/// one-based.
#[derive(Clone, Debug, PartialEq)]
pub struct XlsxCellEdit {
    pub sheet: String,
    pub row: u32,
    pub col: u32,
    pub content: XlsxCellContent,
}

/// Where a workbook stands with respect to a source-preserving save.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PreservationState {
    /// The workbook was not opened with
    /// [`Workbook::open_preserving`](crate::Workbook::open_preserving), or
    /// its source was detached.
    None,
    /// Opened; no full pass has completed.
    Ingested,
    /// The last full pass completed and nothing changed since: the workbook
    /// can be saved.
    Clean,
    /// Edited, partially evaluated or reconfigured since the last full pass,
    /// or the last full pass failed. A full pass makes it `Clean`.
    Dirty,
    /// The engine is poisoned. Nothing more is evaluated or saved.
    Poisoned,
    /// A call changed something the source package cannot express. The
    /// source was released; the workbook works as any other.
    Invalidated,
}

/// See [`Workbook::preservation_status`](crate::Workbook::preservation_status).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct PreservationStatus {
    pub state: PreservationState,
    /// Completed full passes.
    pub pass: u32,
    /// Edited cells.
    pub edits: usize,
    /// Why a source-preserving save would be refused now; `None` when it
    /// would be attempted.
    pub save_blocked_by: Option<String>,
    pub last_pass: Option<XlsxPassReport>,
}

/// One completed full pass of a source-preserving workbook.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct XlsxPassReport {
    /// One-based.
    pub pass: u32,
    /// Formula vertices this pass computed: every one in the first pass, and
    /// afterwards only what the changes since the pass before reached.
    pub computed_vertices: usize,
    pub cycle_errors: usize,
    pub elapsed: std::time::Duration,
    /// The workbook has volatile formulas (`RAND`, `NOW`, `OFFSET`, ...) and
    /// this pass computed them again: a value decided from the pass before
    /// may no longer match, unless the generator is seeded.
    pub volatile_recomputed: bool,
    /// The instant `NOW()`/`TODAY()` observed, the same in every pass.
    pub clock_now_utc: Option<DateTime<Utc>>,
}
