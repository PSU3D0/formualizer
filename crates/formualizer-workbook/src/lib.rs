pub mod backends;
pub mod builtins;
pub mod bulk;
#[cfg(feature = "xlsx-recalc")]
pub mod cache_recalculate;
#[cfg(feature = "xlsx-recalc")]
mod cached_external_links;
pub mod calc_pr;
#[cfg(feature = "xlsx-recalc")]
pub mod source_calculation;
#[cfg(feature = "xlsx-recalc")]
pub mod source_limits;
#[cfg(feature = "xlsx-recalc")]
pub mod source_outcome;
#[cfg(any(feature = "xlsx-recalc", feature = "umya", feature = "umya3"))]
mod xml_compat;
#[cfg(feature = "xlsx-recalc")]
pub use source_calculation::{
    CalculationSettingOrigin, ResolvedSourceCalculation, SourceCalculationPolicy,
    SourceCalculationWarning, SourceIterationInitialState, SourceIterationPolicy,
};
#[cfg(feature = "xlsx-recalc")]
pub use source_limits::SourceRecalculateLimits;
#[cfg(feature = "xlsx-recalc")]
pub use source_outcome::{
    SourceCalculationCoverage, SourceCoverageScope, SourceDependencyEvidence,
    SourceFunctionIncidence, SourceFunctionModeIncidence, SourceModeVerification,
    SourceOperationDiagnostics, SourceOperationSample, SourceUnavailableOperation,
};
#[cfg(feature = "xlsx-recalc")]
mod xlsx;
#[cfg(any(feature = "xlsx-recalc", feature = "umya"))]
#[path = "xlsx/writer.rs"]
pub(crate) mod xlsx_writer;
#[cfg(feature = "xlsx-recalc")]
pub use cached_external_links::CachedExternalLinkValues;
pub mod error;
#[cfg(any(feature = "xlsx-recalc", feature = "umya", feature = "umya3"))]
mod legacy_formula;
pub(crate) mod load_limits;
mod panic_guard;
#[cfg(any(feature = "umya", feature = "xlsx-recalc"))]
pub mod recalculate;
pub mod resolver;
pub mod session;
pub mod traits;
pub mod transaction;
#[cfg(all(feature = "wasm_runtime_wasmtime", not(target_arch = "wasm32")))]
mod wasm_runtime_wasmtime;
pub mod workbook;
pub mod worksheet;
#[cfg(any(feature = "umya3", feature = "xlsx-recalc"))]
pub(crate) mod xlsx_path;

#[cfg(feature = "csv")]
pub use backends::CsvAdapter;
#[cfg(feature = "json")]
pub use backends::JsonAdapter;
#[cfg(feature = "umya3")]
pub use backends::Umya3Adapter;
#[cfg(feature = "umya")]
pub use backends::UmyaAdapter;
#[cfg(feature = "csv")]
pub use backends::csv::CsvArrayPolicy;
#[cfg(feature = "json")]
pub use backends::json::JsonReadOptions;
#[cfg(feature = "xlsx-recalc")]
pub use backends::{CalamineAdapter, XlsxPathSource};
#[cfg(any(feature = "umya", feature = "umya3"))]
pub use backends::{FormulaCacheUpdate, FormulaCacheUpdateRef};
pub use builtins::{ensure_builtins_loaded, register_function_dynamic, try_load_builtins};
#[cfg(feature = "xlsx-recalc")]
pub use cache_recalculate::{
    DecideEdits, ExternalLinkPolicy, LegacyFormulaEvidence, XlsxCellContent, XlsxCellEdit,
    XlsxRecalcView, XlsxRecalculateLimits, XlsxRecalculateOptions, XlsxRecalculateProfile,
    XlsxRecalculateResult, recalculate_xlsx_bytes, recalculate_xlsx_bytes_with_edits,
};
#[cfg(all(feature = "xlsx-recalc", not(target_arch = "wasm32")))]
pub use cache_recalculate::{recalculate_xlsx_file, recalculate_xlsx_file_with_edits};
pub use error::{CalculationDeferredReason, IoError, with_cell_context};
#[cfg(any(feature = "umya", feature = "xlsx-recalc"))]
pub use recalculate::{
    DEFAULT_ERROR_LOCATION_LIMIT, RecalculateErrorSummary, RecalculateSheetSummary,
    RecalculateStatus, RecalculateSummary,
};
#[cfg(feature = "umya")]
pub use recalculate::{recalculate_file, recalculate_file_with_limit};
pub use resolver::IoResolver;
pub use session::{EditorSession, IoConfig};
pub use traits::{
    AccessGranularity, AdapterLoadStats, BackendCaps, CalcSettings, CellData, LoadStrategy,
    MergedRange, NamedRange, NamedRangeScope, SheetData, SpreadsheetIO, SpreadsheetReader,
    SpreadsheetWriter, TableDefinition,
};
pub use transaction::{WriteOp, WriteTransaction};

// Re-export for convenience
pub use bulk::{ColumnData, OwnedColumnData};
pub use formualizer_common::{LiteralValue, RangeAddress};
pub use formualizer_eval::engine::{
    BulkCellTag, CancelToken, CellBatch, EvaluationTarget, FormulaSpoolDiskPolicy,
    OpaquePreparePolicy, OpaqueReason, PackedColumnBlock, PreparationOutcome, PreparationRevision,
    PrepareScope, PreparedTargetGraphReport, TableSelection, TargetEvalOptions, WorkbookLoadLimits,
    WriteRangeReport,
};
pub use formualizer_eval::format::FormatId;
pub use workbook::{
    CustomFnHandler, CustomFnInfo, CustomFnOptions, WASM_ABI_VERSION_V1, WASM_CODEC_VERSION_V1,
    WASM_MANIFEST_SCHEMA_V1, WASM_MANIFEST_SECTION_V1, WasmFunctionSpec, WasmManifestFunction,
    WasmManifestModule, WasmManifestParam, WasmManifestReturn, WasmModuleInfo, WasmModuleManifest,
    WasmRuntimeHint, WasmUdfRuntime, Workbook, WorkbookConfig, WorkbookMode,
    validate_wasm_manifest,
};

#[cfg(feature = "wasm_plugins")]
pub use workbook::{extract_wasm_manifest_json_from_module, parse_wasm_manifest_json};
pub use worksheet::WorksheetHandle;

#[cfg(feature = "xlsx-recalc")]
pub use backends::{NativeXlsxAdapter, XlsxLoadLimits};
#[cfg(all(test, feature = "xlsx-recalc"))]
#[path = "../tests/support/source_xlsx.rs"]
pub(crate) mod test_source_xlsx;
#[cfg(feature = "xlsx-recalc")]
pub use xlsx::types::{XlsxError, XlsxReadError};
