//! The source-preserving recalculation state, held across calls: the admitted
//! package, its immutable worksheet plans, the cell edits made on top of them
//! and what each pass found. The engine is not part of it. A workbook opened
//! with `Workbook::open_preserving` keeps its own engine and hands it in for
//! a pass and for materialization; the one-shot entry points pair the sink
//! with an engine in a [`PreservingCore`], which is one open, one pass and
//! one materialization.
//!
//! Nothing here is rewritten once admitted: every output is built from the
//! source bytes, the overlay and the engine's current results, so equal
//! state gives equal bytes however often it is materialized.
use super::edits::{EditValue, Overlay, OverlayEntry, Planned, Write};
use super::*;
use crate::cache_recalculate::{
    PreservationState, PreservationStatus, XlsxCellEdit, XlsxPassReport,
};
use std::sync::Arc;
use std::time::Duration;

/// What a save is told while no full pass stands behind the engine's state.
const NEEDS_PASS: &str = "preserving save needs a completed full pass: call evaluate_all()";

/// A state error of a source-preserving workbook (nothing about the source
/// itself, which is refused as unsupported).
pub(crate) fn state_error(message: impl Into<String>) -> IoError {
    IoError::Backend {
        backend: "xlsx-preserving".into(),
        message: message.into(),
    }
}

/// The evaluation a pass runs: the plain snapshot evaluation, or one that
/// also reports what changed.
pub(crate) type PassRun<'r, T> = dyn FnOnce(
        &mut Engine<WBResolver>,
        Option<CancelToken>,
    ) -> Result<(EvalResult, T), formualizer_common::ExcelError>
    + 'r;

/// Everything that goes when the sink is invalidated: the source bytes, the
/// worksheet buffers with their marks, the overlay and the pass evidence.
struct Held<'a> {
    source: package::SourceBytes<'a>,
    /// `None` only for a one-shot source with no formula and no table: it is
    /// never ingested or evaluated, and it materializes as its own bytes.
    ingested: Option<IngestedSource<'a>>,
    formula_count: usize,
    precision_gap: Option<&'static str>,
    resolved_calculation: Option<crate::ResolvedSourceCalculation>,
    last_eval_elapsed: Option<Duration>,
    /// What the last completed pass could not calculate. Publication reads it.
    coverage: Option<availability::Coverage>,
    /// What earlier passes could not calculate.
    carried: availability::Carried,
    /// A function was registered or removed since the cells in `carried`
    /// were evaluated: the next pass evaluates them again.
    functions_changed: bool,
    overlay: Overlay,
    /// The source has formulas whose results change from pass to pass.
    volatile: bool,
    clock: PhaseClock,
}

/// One admitted XLSX source with the edits made to it. The source bytes, the
/// worksheet buffers and every span into them are never rewritten.
pub(crate) struct XlsxPreservingSink<'a> {
    /// `None` once invalidated.
    held: Option<Box<Held<'a>>>,
    /// The caller's options, with the resolved calculation settings applied.
    options: XlsxRecalculateOptions,
    /// The instant every pass's `NOW()`/`TODAY()` observe: the one sampled
    /// when the source is opened (see [`clock_instant`]), or the fixed
    /// timestamp of a deterministic mode set since.
    pinned_clock_utc: Option<DateTime<Utc>>,
    /// The instant sampled when the source was opened. A fixed timestamp set
    /// later moves [`Self::pinned_clock_utc`]; leaving it comes back here.
    opened_clock_utc: Option<DateTime<Utc>>,
    state: PreservationState,
    /// Completed passes.
    pass: u32,
    last_pass: Option<XlsxPassReport>,
    /// Why a save is refused beyond needing a pass: the invalidation reason,
    /// or what the last pass failed with.
    blocked: Option<String>,
}

/// What `get_formula` reads from the source.
pub(crate) enum SourceFormula {
    /// The sink has nothing to say about this cell.
    Unknown,
    /// The cell is, or was edited to, a literal.
    Literal,
    Text(String),
}

impl<'a> XlsxPreservingSink<'a> {
    /// Admit `source` and ingest it into a new engine whose resolver is
    /// `resolver`. `always` ingests a source with no formula and no table
    /// too, as a workbook needs: it must be able to read and write its cells.
    fn open(
        source: package::SourceBytes<'a>,
        mut options: XlsxRecalculateOptions,
        resolver: WBResolver,
        always: bool,
    ) -> Result<(Self, Option<Engine<WBResolver>>), IoError> {
        if let Some(policy) = &options.calculation {
            policy.validate()?;
        } else {
            options
                .eval_config
                .cycle
                .validate()
                .map_err(|message| IoError::InvalidOptions {
                    field: "eval_config.cycle".into(),
                    message,
                })?;
            // The engine would otherwise fall back to the system clock and the run
            // would report an instant it did not use.
            options.eval_config.deterministic_mode.validate()?;
        }
        let mut clock = PhaseClock::from_env();
        let admission = admit_source(source.clone(), &options)?;
        let resolved_calculation = if let Some(policy) = &options.calculation {
            let (config, report) = policy.resolve_from_properties(
                &options.eval_config,
                admission.calculation_properties.as_ref(),
                admission.date_system,
            )?;
            options.eval_config = config;
            Some(report)
        } else {
            None
        };
        clock.lap("admit (package, worksheet scan, tables)");
        if admission
            .plans
            .iter()
            .any(|p| !p.ownership.anchors.is_empty())
        {
            check_spill_policy(&options.eval_config.spill)?;
        }
        let formula_count = admission.formula_count;
        let mut precision_gap = None;
        let mut overlay = Overlay::default();
        let mut volatile = false;
        let ingested =
            if !always && formula_count == 0 && admission.plans.iter().all(|p| p.tables.is_empty())
            {
                None
            } else {
                let invalid_full_precision = admission
                    .calculation_properties
                    .as_ref()
                    .is_some_and(|properties| properties.invalid_fields.contains(&"fullPrecision"));
                precision_gap = if formula_count == 0 {
                    None
                } else if invalid_full_precision {
                    Some("invalid_full_precision")
                } else if admission.precision_as_displayed {
                    Some("precision_as_displayed")
                } else {
                    None
                };
                let ingested =
                    ingestion::ingest_source_with(admission, &options, &mut clock, resolver)?;
                // An explicit refusal must not become a recoverable artifact outcome.
                if options.profile == crate::XlsxRecalculateProfile::Workbook
                    && options.external_links == ExternalLinkPolicy::Refuse
                    && ingested.external_links_used > 0
                {
                    return Err(external_links_refused(
                        ingested.external_first_read.as_deref(),
                        ingested.external_links_used,
                    ));
                }
                if always {
                    overlay = Overlay::new(&ingested.plans);
                    volatile = ingested
                        .plans
                        .iter()
                        .flat_map(|plan| &plan.cells)
                        .any(|cell| mentions_volatile(&cell.formula_text));
                }
                Some(ingested)
            };
        let (ingested, engine) = match ingested {
            Some(Ingested { source, engine }) => (Some(source), Some(engine)),
            None => (None, None),
        };
        // Sampled last, so a single pass reports the instant immediately
        // before its evaluation.
        let opened_clock_utc = clock_instant(&options);
        Ok((
            Self {
                held: Some(Box::new(Held {
                    source,
                    ingested,
                    formula_count,
                    precision_gap,
                    resolved_calculation,
                    last_eval_elapsed: None,
                    coverage: None,
                    carried: Default::default(),
                    functions_changed: false,
                    overlay,
                    volatile,
                    clock,
                })),
                pinned_clock_utc: opened_clock_utc,
                opened_clock_utc,
                options,
                state: PreservationState::Ingested,
                pass: 0,
                last_pass: None,
                blocked: None,
            },
            engine,
        ))
    }

    /// Attached and able to save after a full pass.
    pub(crate) fn is_live(&self) -> bool {
        self.held.is_some()
    }
    pub(crate) fn state(&self) -> PreservationState {
        self.state
    }

    pub(crate) fn status(&self) -> PreservationStatus {
        let save_blocked_by = match self.state {
            PreservationState::Clean => None,
            PreservationState::Ingested | PreservationState::Dirty => Some(match &self.blocked {
                Some(failure) => format!("{NEEDS_PASS} ({failure})"),
                None => NEEDS_PASS.to_owned(),
            }),
            PreservationState::Poisoned => Some("the engine is poisoned".to_owned()),
            _ => self.blocked.clone(),
        };
        PreservationStatus {
            state: self.state,
            pass: self.pass,
            edits: self.held.as_ref().map_or(0, |held| held.overlay.len()),
            save_blocked_by,
            last_pass: self.last_pass.clone(),
        }
    }

    /// Why nothing more can be done with the source.
    fn released(&self) -> IoError {
        state_error(
            self.blocked
                .clone()
                .unwrap_or_else(|| "the source was released".into()),
        )
    }

    /// Release the source: the workbook did something the package cannot
    /// express. The reason is what a later save is told.
    pub(crate) fn invalidate(&mut self, reason: String) {
        if self.held.take().is_some() {
            self.state = PreservationState::Invalidated;
            self.blocked = Some(reason);
        }
    }

    /// The engine's state is no longer what the last pass left: an edit, a
    /// partial evaluation or a setting changed it.
    pub(crate) fn mark_dirty(&mut self) {
        if self.state == PreservationState::Clean {
            self.state = PreservationState::Dirty;
            self.blocked = None;
        }
    }
    /// The engine is about to evaluate outside a pass. What the request
    /// before this one could not calculate is kept (the engine reports per
    /// request), and the last pass no longer describes the engine.
    pub(crate) fn partial_evaluation(&mut self, engine: &mut Engine<WBResolver>) {
        let Some(held) = &mut self.held else {
            return;
        };
        if engine.is_poisoned() {
            self.state = PreservationState::Poisoned;
            return;
        }
        held.carried.absorb(engine);
        self.mark_dirty();
    }
    /// A function was registered or removed.
    pub(crate) fn functions_changed(&mut self) {
        if let Some(held) = &mut self.held {
            held.functions_changed = true;
        }
        self.mark_dirty();
    }

    /// Follow a new deterministic mode: its fixed timestamp becomes the
    /// pinned instant; a system clock stays pinned to the instant sampled at
    /// open, in the new timezone.
    pub(crate) fn repin(&mut self, engine: &mut Engine<WBResolver>, mode: &DeterministicMode) {
        self.pinned_clock_utc = match mode {
            DeterministicMode::Enabled { timestamp_utc, .. } => Some(*timestamp_utc),
            // Not the fixed timestamp of a mode set in between: a caller that
            // overrides the mode for one evaluation and puts it back (a
            // SheetPort `evaluate_once`) is where it was.
            _ => self.opened_clock_utc,
        };
        self.options.eval_config.deterministic_mode = mode.clone();
        pin_clock(engine, &self.options, self.pinned_clock_utc);
        self.mark_dirty();
    }

    /// Evaluate the engine's pending work at the pinned instant through
    /// `run` and record what could not be calculated. `cancel` replaces the
    /// options' token for this pass. A failure leaves the sink without a
    /// publishable pass and records the failure; a later pass can succeed.
    pub(crate) fn pass<T>(
        &mut self,
        engine: &mut Engine<WBResolver>,
        cancel: Option<CancelToken>,
        run: Box<PassRun<'_, T>>,
    ) -> Result<(EvalResult, T), IoError> {
        if self.held.is_none() {
            return Err(self.released());
        }
        if engine.is_poisoned() {
            self.state = PreservationState::Poisoned;
            return Err(state_error("the engine is poisoned"));
        }
        let options = match cancel {
            Some(cancel) => std::borrow::Cow::Owned(XlsxRecalculateOptions {
                cancel: Some(cancel),
                ..self.options.clone()
            }),
            None => std::borrow::Cow::Borrowed(&self.options),
        };
        let held = self.held.as_mut().expect("checked above");
        // A partial evaluation since the last pass reported for itself.
        held.carried.absorb(engine);
        let volatile = held.volatile && self.pass > 0;
        match held.pass(engine, &options, self.pinned_clock_utc, run) {
            Ok((evaluated, extra)) => {
                self.pass += 1;
                self.state = PreservationState::Clean;
                self.blocked = None;
                self.last_pass = Some(XlsxPassReport {
                    pass: self.pass,
                    computed_vertices: evaluated.computed_vertices,
                    cycle_errors: evaluated.cycle_errors,
                    elapsed: evaluated.elapsed,
                    volatile_recomputed: volatile,
                    clock_now_utc: self.pinned_clock_utc,
                });
                Ok((evaluated, extra))
            }
            Err(error) => {
                if engine.is_poisoned() {
                    self.state = PreservationState::Poisoned;
                } else {
                    // The failed request may have evaluated cells: what they
                    // could not calculate is still true of their results.
                    held.carried.absorb(engine);
                    if self.state == PreservationState::Clean {
                        self.state = PreservationState::Dirty;
                    }
                }
                self.blocked = Some(format!("the last full pass failed: {error}"));
                Err(error)
            }
        }
    }

    /// The source package with the last pass's results published into its
    /// formula caches and the edits written into their cells. Nothing held
    /// here changes, so equal engine state gives equal bytes however often
    /// this is called.
    pub(crate) fn materialize(
        &self,
        engine: Option<&Engine<WBResolver>>,
    ) -> Result<XlsxRecalculateResult, IoError> {
        let options = &self.options;
        let Some(held) = &self.held else {
            return Err(self.released());
        };
        let (Some(ingested), Some(engine)) = (&held.ingested, engine) else {
            checkpoint(&options.cancel)?;
            if held.source.len() > options.limits.max_output_bytes {
                return Err(unsupported("output byte limit", "XLSX package"));
            }
            let mut result = unchanged(
                &held.source,
                held.formula_count,
                RecalculateSummary::default(),
            );
            result.clock_now_utc = self.pinned_clock_utc;
            result.calculation = held.resolved_calculation.clone();
            return Ok(result);
        };
        let (PreservationState::Clean, Some(coverage)) = (self.state, &held.coverage) else {
            return Err(unsupported(
                "output without a completed recalculation pass",
                "source-preserving recalculation",
            ));
        };
        // A copy: the phases of every materialization are timed from the
        // end of the pass they publish.
        let mut clock = held.clock.clone();
        let mut result = publication::publish_source(
            ingested,
            engine,
            Some(&held.overlay),
            held.formula_count,
            options,
            coverage,
            &mut clock,
        )?;
        // Decided last, so every other refusal keeps its reason and a refusal
        // here means the run succeeds with cached values.
        if options.external_links == ExternalLinkPolicy::Refuse && result.external_links_used > 0 {
            return Err(external_links_refused(
                ingested.external_first_read.as_deref(),
                result.external_links_used,
            ));
        }
        result.clock_now_utc = self.pinned_clock_utc;
        result.calculation = held.resolved_calculation.clone();
        result.summary.unknown_functions = coverage.unknown_functions.clone();
        result.coverage = if coverage.has_gaps {
            crate::SourceCalculationCoverage::Partial
        } else {
            crate::SourceCalculationCoverage::Complete
        };
        result.coverage_scope =
            if coverage.has_gaps && options.profile == crate::XlsxRecalculateProfile::Workbook {
                crate::SourceCoverageScope::Conservative
            } else {
                crate::SourceCoverageScope::None
            };
        result.operation_diagnostics = coverage.diagnostics.clone();
        clock.total(held.formula_count);
        Ok(result)
    }

    /// The token a save observes.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn cancel(&self) -> &Option<CancelToken> {
        &self.options.cancel
    }
}

/// A formula that may read a volatile function: its result can change from
/// one pass to the next with no edit. A text screen, so it errs towards yes.
fn mentions_volatile(formula: &str) -> bool {
    const NAMES: [&str; 9] = [
        "RAND(",
        "RANDBETWEEN(",
        "RANDARRAY(",
        "NOW(",
        "TODAY(",
        "OFFSET(",
        "INDIRECT(",
        "CELL(",
        "INFO(",
    ];
    formula.contains('(') && {
        let upper = formula.to_ascii_uppercase();
        NAMES.iter().any(|name| upper.contains(name))
    }
}

impl Held<'_> {
    fn pass<T>(
        &mut self,
        engine: &mut Engine<WBResolver>,
        options: &XlsxRecalculateOptions,
        now: Option<DateTime<Utc>>,
        run: Box<PassRun<'_, T>>,
    ) -> Result<(EvalResult, T), IoError> {
        let Some(ingested) = &self.ingested else {
            return Err(unsupported(
                "evaluation of a source that was not ingested",
                "source-preserving recalculation",
            ));
        };
        // After a function was registered or removed, give every ordinary
        // formula cell with carried evidence its formula again, so this pass
        // evaluates it and it reports for itself: clean, or the same gap.
        // Array anchors keep their declaration and their evidence.
        if std::mem::take(&mut self.functions_changed) && !self.carried.is_empty() {
            let mut again = HashSet::new();
            for cell in self.carried.cells() {
                let (row, col) = (cell.coord.row() + 1, cell.coord.col() + 1);
                let name = engine.sheet_name(cell.sheet_id).to_owned();
                let Some(sheet) = ingested.sheets.iter().position(|s| s.name == name) else {
                    continue;
                };
                let plan = &ingested.plans[sheet];
                let ordinary = plan
                    .cells
                    .binary_search_by_key(&(row, col), |mark| (mark.row, mark.col))
                    .is_ok_and(|i| {
                        let mark = &plan.cells[i];
                        mark.formula_kind != "array"
                            && mark.cm().is_none()
                            && mark.data_table().is_none()
                    });
                if !ordinary || self.overlay.sheets[sheet].cells.contains_key(&(row, col)) {
                    continue;
                }
                let Some((Some(formula), _)) = engine.get_cell(&name, row, col) else {
                    continue;
                };
                engine.set_cell_formula(&name, row, col, formula)?;
                again.insert(cell);
            }
            self.carried.forget(&|cell| again.contains(&cell));
        }
        let (evaluated, extra) = evaluate_with(engine, options, now, run)?;
        // Source parse refusals stay fatal ahead of recoverable coverage outcomes.
        refuse_parse_failure(engine, ingested.refuse_parse_failures)?;
        if self.precision_gap.is_some()
            && options.profile == crate::XlsxRecalculateProfile::Workbook
        {
            return Err(precision_unverified());
        }
        // A gap about a cell that is a literal now is about nothing.
        let overlay = &self.overlay;
        if !self.carried.is_empty() && !overlay.is_empty() {
            let sheets = &ingested.sheets;
            let engine = &*engine;
            self.carried.forget(&|cell| {
                let name = engine.sheet_name(cell.sheet_id);
                sheets
                    .iter()
                    .position(|sheet| sheet.name == name)
                    .is_some_and(|sheet| {
                        overlay.sheets[sheet]
                            .cells
                            .contains_key(&(cell.coord.row() + 1, cell.coord.col() + 1))
                    })
            });
        }
        let coverage = availability::collect(
            engine,
            &ingested.sheets,
            &ingested.plans,
            options,
            evaluated.cycle_errors,
            self.precision_gap,
            &mut self.carried,
        )?;
        self.clock.lap("evaluate (incl. deferred graph build)");
        self.clock.families(engine);
        self.coverage = Some(coverage);
        self.last_eval_elapsed = Some(evaluated.elapsed);
        Ok((evaluated, extra))
    }
}

fn precision_unverified() -> IoError {
    IoError::CalculationDeferred {
        reason: crate::CalculationDeferredReason::WorkbookPrecisionUnverified,
        context: "source precision mode is invalid or precision-as-displayed; workbook-wide rounding semantics are unverified".into(),
    }
}

// The workbook surface: a sink that owns its bytes, opened for a workbook's
// own engine, with the cell edits.
impl XlsxPreservingSink<'static> {
    /// Admit and ingest shared bytes for a workbook. The engine is built on
    /// `resolver` with the storage a `Workbook` needs, its graph is complete
    /// and its clock is pinned. A refusal that depends on the source alone
    /// is raised here rather than at the first pass.
    pub(crate) fn open_workbook(
        bytes: Arc<[u8]>,
        mut options: XlsxRecalculateOptions,
        resolver: WBResolver,
    ) -> Result<(Self, Engine<WBResolver>), IoError> {
        options.eval_config.arrow_storage_enabled = true;
        options.eval_config.delta_overlay_enabled = true;
        options.eval_config.write_formula_overlay_enabled = true;
        let (sink, engine) =
            Self::open(package::SourceBytes::Shared(bytes), options, resolver, true)?;
        let mut engine = engine.expect("a workbook source is always ingested");
        let held = sink.held.as_ref().expect("opened");
        let ingested = held.ingested.as_ref().expect("ingested");
        if held.precision_gap.is_some()
            && sink.options.profile == crate::XlsxRecalculateProfile::Workbook
        {
            return Err(precision_unverified());
        }
        if sink.options.external_links == ExternalLinkPolicy::Refuse
            && ingested.external_links_used > 0
        {
            return Err(external_links_refused(
                ingested.external_first_read.as_deref(),
                ingested.external_links_used,
            ));
        }
        if engine.has_staged_formulas() {
            engine.build_graph_all()?;
        }
        engine.config.defer_graph_building = false;
        refuse_parse_failure(&engine, ingested.refuse_parse_failures)?;
        pin_clock(&mut engine, &sink.options, sink.pinned_clock_utc);
        Ok((sink, engine))
    }
}

impl XlsxPreservingSink<'_> {
    pub(crate) fn edits(&self) -> Vec<XlsxCellEdit> {
        self.held
            .as_ref()
            .and_then(|held| Some(held.overlay.edits(&held.ingested.as_ref()?.sheets)))
            .unwrap_or_default()
    }

    /// The worksheet `name` of the source. A sheet the package does not have
    /// cannot be written to.
    fn sheet(&self, name: &str, row: u32, col: u32) -> Result<usize, IoError> {
        let held = self.held.as_ref().ok_or_else(|| self.released())?;
        held.ingested
            .as_ref()
            .and_then(|ingested| ingested.sheets.iter().position(|sheet| sheet.name == name))
            .ok_or_else(|| {
                unsupported(
                    "edit on a sheet the source package does not have",
                    edits::place(name, row, col),
                )
            })
    }

    /// Index the rows a batch of edits is on, one scan per worksheet.
    pub(crate) fn index_edit_rows<'e>(
        &mut self,
        cells: impl IntoIterator<Item = (&'e str, u32)>,
    ) -> Result<(), IoError> {
        let mut rows: HashMap<&str, Vec<u32>> = HashMap::new();
        for (sheet, row) in cells {
            rows.entry(sheet).or_default().push(row);
        }
        let options = &self.options;
        let Some(held) = self.held.as_deref_mut() else {
            return Ok(());
        };
        let Some(ingested) = &held.ingested else {
            return Ok(());
        };
        for (name, rows) in rows {
            let Some(at) = ingested.sheets.iter().position(|sheet| sheet.name == name) else {
                continue;
            };
            if ingested.sheets[at].inert {
                continue;
            }
            held.overlay.index_rows(
                at,
                &ingested.plans[at],
                rows.into_iter().filter(|row| (1..=1_048_576).contains(row)),
                options,
            )?;
        }
        Ok(())
    }

    /// Check one edit; see [`Overlay::plan`].
    fn plan_edit(
        &mut self,
        engine: &Engine<WBResolver>,
        sheet: &str,
        row: u32,
        col: u32,
        value: EditValue,
    ) -> Result<Planned, IoError> {
        let at = self.sheet(sheet, row, col)?;
        let options = &self.options;
        let held = self.held.as_deref_mut().expect("checked above");
        let ingested = held.ingested.as_mut().expect("a workbook source");
        held.overlay.plan(
            engine,
            &ingested.sheets,
            &ingested.plans,
            &mut ingested.archive,
            options,
            (at, row, col),
            value,
        )
    }
    /// Check content a caller supplied for a cell.
    pub(crate) fn plan_content(
        &mut self,
        engine: &Engine<WBResolver>,
        edit: &XlsxCellEdit,
    ) -> Result<Planned, IoError> {
        let value = EditValue::from_content(
            &edit.content,
            &edits::place(&edit.sheet, edit.row, edit.col),
        )?;
        self.plan_edit(engine, &edit.sheet, edit.row, edit.col, value)
    }
    /// Check a value a `Workbook` setter was given.
    pub(crate) fn plan_literal(
        &mut self,
        engine: &Engine<WBResolver>,
        sheet: &str,
        row: u32,
        col: u32,
        value: &LiteralValue,
    ) -> Result<Planned, IoError> {
        let value = EditValue::from_literal(
            value,
            engine.config.date_system,
            &edits::place(sheet, row, col),
        )?;
        self.plan_edit(engine, sheet, row, col, value)
    }

    /// Forget what a dry run of a batch recorded.
    pub(crate) fn discard_checked(&mut self) {
        if let Some(held) = &mut self.held {
            held.overlay.rollback();
        }
    }
    /// Record an edit the engine has taken, undoable until the action ends.
    pub(crate) fn record(&mut self, write: Write) {
        if let Some(held) = &mut self.held {
            held.overlay.record(write);
        }
    }
    /// The action ended: keep (`committed`) or undo its overlay changes. An
    /// action that wrote to the engine leaves it changed either way, as a
    /// rolled-back write still marks what read the cell.
    pub(crate) fn end_action(&mut self, committed: bool) {
        let Some(held) = &mut self.held else {
            return;
        };
        let touched = held.overlay.touched;
        if committed {
            held.overlay.commit();
        } else {
            held.overlay.rollback();
        }
        if touched {
            self.mark_dirty();
        }
    }

    /// Take the edit at a cell out of the overlay, for a revert.
    pub(crate) fn take_edit(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
    ) -> Result<Option<(usize, OverlayEntry)>, IoError> {
        if self.held.is_none() {
            return Err(self.released());
        }
        let Ok(at) = self.sheet(sheet, row, col) else {
            return Ok(None);
        };
        let held = self.held.as_deref_mut().expect("checked above");
        Ok(held.overlay.take(at, row, col).map(|entry| (at, entry)))
    }
    /// Put back what [`Self::take_edit`] took: the engine refused the revert.
    pub(crate) fn restore_edit(&mut self, at: usize, row: u32, col: u32, entry: OverlayEntry) {
        if let Some(held) = &mut self.held {
            held.overlay.restore(at, row, col, entry);
        }
    }

    /// What the source says the formula of a cell is.
    pub(crate) fn source_formula(&self, sheet: &str, row: u32, col: u32) -> SourceFormula {
        let Some(held) = &self.held else {
            return SourceFormula::Unknown;
        };
        let Some(ingested) = &held.ingested else {
            return SourceFormula::Unknown;
        };
        let Some(at) = ingested.sheets.iter().position(|s| s.name == sheet) else {
            return SourceFormula::Unknown;
        };
        if held.overlay.sheets[at].cells.contains_key(&(row, col)) {
            return SourceFormula::Literal;
        }
        let plan = &ingested.plans[at];
        let Ok(i) = plan
            .cells
            .binary_search_by_key(&(row, col), |mark| (mark.row, mark.col))
        else {
            return SourceFormula::Literal;
        };
        let mark = &plan.cells[i];
        let text = mark.formula_text.trim_start_matches('=');
        if !text.trim().is_empty() {
            return SourceFormula::Text(format!("={text}"));
        }
        if mark.formula_kind != "shared" {
            // A data table's formula has no text of its own.
            return SourceFormula::Unknown;
        }
        // A shared formula's later cell: the first cell's text, moved here.
        plan.cells[..i]
            .iter()
            .rev()
            .find(|first| first.shared_id == mark.shared_id && first.shared_rect().is_some())
            .and_then(|first| {
                let ast =
                    formualizer_parse::parser::parse(format!("={}", first.formula_text)).ok()?;
                let moved = moved_formula(
                    &ast,
                    i64::from(row) - i64::from(first.row),
                    i64::from(col) - i64::from(first.col),
                )?;
                Some(SourceFormula::Text(
                    formualizer_parse::pretty::canonical_formula(&moved),
                ))
            })
            .unwrap_or(SourceFormula::Unknown)
    }
}

/// `ast` as a shared formula reads it `rows`/`cols` away from its first
/// cell: relative row and column references move, absolute ones stay.
/// `None` when a reference would leave the grid.
fn moved_formula(
    ast: &formualizer_parse::ASTNode,
    rows: i64,
    cols: i64,
) -> Option<formualizer_parse::ASTNode> {
    use formualizer_parse::parser::{ASTNodeType, ReferenceType};
    let axis = |value: u32, absolute: bool, delta: i64, max: u32| -> Option<u32> {
        if absolute {
            return Some(value);
        }
        u32::try_from(i64::from(value) + delta)
            .ok()
            .filter(|moved| (1..=max).contains(moved))
    };
    let row = |value, absolute| axis(value, absolute, rows, 1_048_576);
    let col = |value, absolute| axis(value, absolute, cols, 16_384);
    let side = |value: Option<u32>, absolute, moved: &dyn Fn(u32, bool) -> Option<u32>| match value
    {
        Some(value) => moved(value, absolute).map(Some),
        None => Some(None),
    };
    let each = |nodes: &[formualizer_parse::ASTNode]| {
        nodes
            .iter()
            .map(|node| moved_formula(node, rows, cols))
            .collect::<Option<Vec<_>>>()
    };
    let mut out = ast.clone();
    out.node_type = match &ast.node_type {
        ASTNodeType::Reference { reference, .. } => {
            let reference = match reference.clone() {
                ReferenceType::Cell {
                    sheet,
                    row: r,
                    col: c,
                    row_abs,
                    col_abs,
                } => ReferenceType::Cell {
                    sheet,
                    row: row(r, row_abs)?,
                    col: col(c, col_abs)?,
                    row_abs,
                    col_abs,
                },
                ReferenceType::Range {
                    sheet,
                    start_row,
                    start_col,
                    end_row,
                    end_col,
                    start_row_abs,
                    start_col_abs,
                    end_row_abs,
                    end_col_abs,
                } => ReferenceType::Range {
                    sheet,
                    start_row: side(start_row, start_row_abs, &row)?,
                    start_col: side(start_col, start_col_abs, &col)?,
                    end_row: side(end_row, end_row_abs, &row)?,
                    end_col: side(end_col, end_col_abs, &col)?,
                    start_row_abs,
                    start_col_abs,
                    end_row_abs,
                    end_col_abs,
                },
                ReferenceType::Cell3D {
                    sheet_first,
                    sheet_last,
                    row: r,
                    col: c,
                    row_abs,
                    col_abs,
                } => ReferenceType::Cell3D {
                    sheet_first,
                    sheet_last,
                    row: row(r, row_abs)?,
                    col: col(c, col_abs)?,
                    row_abs,
                    col_abs,
                },
                ReferenceType::Range3D {
                    sheet_first,
                    sheet_last,
                    start_row,
                    start_col,
                    end_row,
                    end_col,
                    start_row_abs,
                    start_col_abs,
                    end_row_abs,
                    end_col_abs,
                } => ReferenceType::Range3D {
                    sheet_first,
                    sheet_last,
                    start_row: side(start_row, start_row_abs, &row)?,
                    start_col: side(start_col, start_col_abs, &col)?,
                    end_row: side(end_row, end_row_abs, &row)?,
                    end_col: side(end_col, end_col_abs, &col)?,
                    start_row_abs,
                    start_col_abs,
                    end_row_abs,
                    end_col_abs,
                },
                other => other,
            };
            ASTNodeType::Reference {
                original: reference.normalise(),
                reference,
            }
        }
        ASTNodeType::UnaryOp { op, expr } => ASTNodeType::UnaryOp {
            op: *op,
            expr: Box::new(moved_formula(expr, rows, cols)?),
        },
        ASTNodeType::BinaryOp { op, left, right } => ASTNodeType::BinaryOp {
            op: *op,
            left: Box::new(moved_formula(left, rows, cols)?),
            right: Box::new(moved_formula(right, rows, cols)?),
        },
        ASTNodeType::Function { name, args } => ASTNodeType::Function {
            name: name.clone(),
            args: each(args)?,
        },
        ASTNodeType::Call { callee, args } => ASTNodeType::Call {
            callee: Box::new(moved_formula(callee, rows, cols)?),
            args: each(args)?,
        },
        ASTNodeType::Array(table) => {
            ASTNodeType::Array(table.iter().map(|line| each(line)).collect::<Option<_>>()?)
        }
        other => other.clone(),
    };
    Some(out)
}

/// One admitted XLSX source with its own engine: the one-shot recalculation,
/// and the same state held across passes.
pub(crate) struct PreservingCore<'a> {
    sink: XlsxPreservingSink<'a>,
    /// `None` for a source with no formula and no table.
    engine: Option<Engine<WBResolver>>,
}

impl<'a> PreservingCore<'a> {
    /// Admit and ingest `bytes` without copying them.
    pub(crate) fn open_borrowed(
        bytes: &'a [u8],
        options: XlsxRecalculateOptions,
    ) -> Result<Self, IoError> {
        Self::open(package::SourceBytes::Borrowed(bytes), options)
    }

    fn open(
        source: package::SourceBytes<'a>,
        options: XlsxRecalculateOptions,
    ) -> Result<Self, IoError> {
        let (sink, engine) =
            XlsxPreservingSink::open(source, options, WBResolver::default(), false)?;
        Ok(Self { sink, engine })
    }

    /// Evaluate the engine's pending work at the pinned instant and record
    /// what could not be calculated.
    pub(crate) fn recalculate(&mut self) -> Result<(), IoError> {
        let Some(engine) = &mut self.engine else {
            self.sink.pass += 1;
            self.sink.state = PreservationState::Clean;
            return Ok(());
        };
        self.sink
            .pass(
                engine,
                None,
                Box::new(|engine, cancel| {
                    engine
                        .evaluate_all_for_snapshot(cancel)
                        .map(|evaluated| (evaluated, ()))
                }),
            )
            .map(|_| ())
    }

    /// The source package with the last pass's results published into its
    /// formula caches.
    pub(crate) fn materialize(&self) -> Result<XlsxRecalculateResult, IoError> {
        self.sink.materialize(self.engine.as_ref())
    }
}

// The long-lived surface: a core that owns its bytes, with the engine and the
// pass state a caller needs between passes. The one-shot entry points use
// none of it; the tests do.
#[cfg_attr(not(test), allow(dead_code))]
impl PreservingCore<'static> {
    /// Admit and ingest shared bytes: the core borrows nothing and can be
    /// kept for as long as the caller needs it.
    pub(crate) fn open_shared(
        bytes: Arc<[u8]>,
        options: XlsxRecalculateOptions,
    ) -> Result<Self, IoError> {
        Self::open(package::SourceBytes::Shared(bytes), options)
    }
}

#[cfg_attr(not(test), allow(dead_code))]
impl PreservingCore<'_> {
    /// The ingested engine. `None` for a source with no formula and no
    /// table, which is never ingested.
    pub(crate) fn engine(&self) -> Option<&Engine<WBResolver>> {
        self.engine.as_ref()
    }

    /// The engine, for mutation. The last pass's results stop being
    /// publishable until the next pass completes.
    pub(crate) fn engine_mut(&mut self) -> Option<&mut Engine<WBResolver>> {
        let engine = self.engine.as_mut()?;
        self.sink.mark_dirty();
        Some(engine)
    }

    pub(crate) fn state(&self) -> PreservationState {
        self.sink.state()
    }

    /// Completed passes.
    pub(crate) fn pass(&self) -> u32 {
        self.sink.pass
    }

    /// The instant every pass observes; see [`XlsxRecalculateResult::clock_now_utc`].
    pub(crate) fn pinned_clock_utc(&self) -> Option<DateTime<Utc>> {
        self.sink.pinned_clock_utc
    }

    /// Move the pinned instant, as if the source had been opened then.
    pub(crate) fn set_pinned_clock_utc(&mut self, instant: DateTime<Utc>) {
        self.sink.pinned_clock_utc = Some(instant);
        self.sink.opened_clock_utc = Some(instant);
    }

    /// The engine's evaluation time for the last completed pass.
    pub(crate) fn last_eval_elapsed(&self) -> Option<Duration> {
        self.sink
            .held
            .as_ref()
            .and_then(|held| held.last_eval_elapsed)
    }

    /// The worksheet buffers, as admitted.
    pub(crate) fn worksheets(&self) -> Vec<&[u8]> {
        self.sink
            .held
            .iter()
            .filter_map(|held| held.ingested.as_ref())
            .flat_map(|ingested| &ingested.plans)
            .map(|plan| plan.data.as_slice())
            .collect()
    }
}

fn external_links_refused(first_read: Option<&str>, links: usize) -> IoError {
    unsupported(
        "external link values",
        format!(
            "{} (recalculating would use the values cached in the workbook for {links} external link{}; links are never refreshed)",
            first_read.unwrap_or("workbook"),
            if links == 1 { "" } else { "s" }
        ),
    )
}

/// Replace `dest` with `bytes` through a same-directory temporary file and an
/// atomic rename. A symlink destination is refused, the destination's
/// permissions are kept, and no failure or cancellation leaves partial bytes
/// behind. `current` is what the caller already read from `dest`, if it did:
/// equal bytes leave the file untouched. This is not CAS against unrelated
/// writers.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn write_output_atomic(
    dest: &std::path::Path,
    bytes: &[u8],
    current: Option<&[u8]>,
    cancel: &Option<CancelToken>,
) -> Result<(), IoError> {
    use std::io::Write;
    let metadata = match std::fs::symlink_metadata(dest) {
        Ok(m) => Some(m),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    if metadata
        .as_ref()
        .is_some_and(|m| m.file_type().is_symlink())
    {
        return Err(unsupported("symlink destination", "atomic XLSX output"));
    }
    checkpoint(cancel)?;
    if current == Some(bytes) {
        return Ok(());
    }
    let dir = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    for chunk in bytes.chunks(64 * 1024) {
        checkpoint(cancel)?;
        temp.write_all(chunk)?;
    }
    if let Some(metadata) = metadata {
        temp.as_file().set_permissions(metadata.permissions())?;
    }
    temp.as_file().sync_all()?;
    checkpoint(cancel)?;
    temp.persist(dest).map_err(|e| IoError::Io(e.error))?;
    Ok(())
}
