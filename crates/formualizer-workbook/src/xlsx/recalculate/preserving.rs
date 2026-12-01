//! The source-preserving recalculation state, held across calls: the admitted
//! package, its immutable worksheet plans and the live engine. Opening admits
//! and ingests, a pass evaluates, and materialization publishes without
//! consuming or changing any of it, so it can be repeated. The one-shot entry
//! points are one open, one pass and one materialization.
use super::*;
use std::sync::Arc;
use std::time::Duration;

/// Where a [`PreservingCore`] stands between passes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoreState {
    /// Admitted and ingested; no pass has completed.
    Ingested,
    /// The last pass completed and nothing changed since: the output can be
    /// materialized.
    Clean,
    /// The engine was handed out for mutation after the last pass, whose
    /// results the core no longer vouches for.
    Dirty,
    /// A pass failed part-way. Nothing more is evaluated or published.
    Poisoned,
}

/// One admitted XLSX source with its engine. The source bytes, the worksheet
/// buffers and every span into them are never rewritten: each output is built
/// from them and the engine's current results.
pub(crate) struct PreservingCore<'a> {
    source: package::SourceBytes<'a>,
    /// `None` for a source with no formula and no table: it is never ingested
    /// or evaluated, and it materializes as its own bytes.
    pub(super) ingested: Option<Ingested<'a>>,
    /// The caller's options, with the resolved calculation settings applied.
    options: XlsxRecalculateOptions,
    formula_count: usize,
    precision_gap: Option<&'static str>,
    resolved_calculation: Option<crate::ResolvedSourceCalculation>,
    /// The instant every pass's `NOW()`/`TODAY()` observe, sampled once when
    /// the source is opened (see [`clock_instant`]).
    pub(super) pinned_clock_utc: Option<DateTime<Utc>>,
    /// Completed passes.
    pass: u32,
    last_eval_elapsed: Option<Duration>,
    /// What the last completed pass could not calculate. Publication reads it.
    coverage: Option<availability::Coverage>,
    state: CoreState,
    clock: PhaseClock,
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
        mut options: XlsxRecalculateOptions,
    ) -> Result<Self, IoError> {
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
        let ingested = if formula_count == 0 && admission.plans.iter().all(|p| p.tables.is_empty())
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
            let ingested = ingest_source(admission, &options, &mut clock)?;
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
            Some(ingested)
        };
        Ok(Self {
            source,
            ingested,
            // Sampled last, so a single pass reports the instant immediately
            // before its evaluation.
            pinned_clock_utc: clock_instant(&options),
            options,
            formula_count,
            precision_gap,
            resolved_calculation,
            pass: 0,
            last_eval_elapsed: None,
            coverage: None,
            state: CoreState::Ingested,
            clock,
        })
    }

    /// Evaluate the engine's pending work at the pinned instant and record
    /// what could not be calculated. A failure poisons the core.
    pub(crate) fn recalculate(&mut self) -> Result<(), IoError> {
        if self.state == CoreState::Poisoned {
            return Err(unsupported(
                "recalculation after a failed pass",
                "source-preserving recalculation",
            ));
        }
        // The engine reports what it could not calculate once per evaluation,
        // and a later pass re-evaluates only what changed: the gaps of cells it
        // skips would be lost and their stale results published as current.
        if self.pass > 0 && self.coverage.as_ref().is_some_and(|c| c.has_gaps) {
            return Err(unsupported(
                "another pass over incomplete calculation coverage",
                "source-preserving recalculation",
            ));
        }
        let Some(ingested) = &mut self.ingested else {
            self.pass += 1;
            self.state = CoreState::Clean;
            return Ok(());
        };
        // Any early return below leaves the pass unfinished.
        self.state = CoreState::Poisoned;
        let options = &self.options;
        let evaluated = evaluate(&mut ingested.engine, options, self.pinned_clock_utc)?;
        // Source parse refusals stay fatal ahead of recoverable coverage outcomes.
        refuse_parse_failure(&ingested.engine, ingested.refuse_parse_failures)?;
        if self.precision_gap.is_some()
            && options.profile == crate::XlsxRecalculateProfile::Workbook
        {
            return Err(IoError::CalculationDeferred {
                reason: crate::CalculationDeferredReason::WorkbookPrecisionUnverified,
                context: "source precision mode is invalid or precision-as-displayed; workbook-wide rounding semantics are unverified".into(),
            });
        }
        let coverage = availability::collect(
            &mut ingested.engine,
            &ingested.sheets,
            &ingested.plans,
            options,
            evaluated.cycle_errors,
            self.precision_gap,
        )?;
        self.clock.lap("evaluate (incl. deferred graph build)");
        self.clock.families(&ingested.engine);
        self.coverage = Some(coverage);
        self.last_eval_elapsed = Some(evaluated.elapsed);
        self.pass += 1;
        self.state = CoreState::Clean;
        Ok(())
    }

    /// The source package with the last pass's results published into its
    /// formula caches. Nothing held here changes, so equal engine state gives
    /// equal bytes however often this is called.
    pub(crate) fn materialize(&self) -> Result<XlsxRecalculateResult, IoError> {
        let options = &self.options;
        let Some(ingested) = &self.ingested else {
            checkpoint(&options.cancel)?;
            if self.source.len() > options.limits.max_output_bytes {
                return Err(unsupported("output byte limit", "XLSX package"));
            }
            let mut result = unchanged(
                &self.source,
                self.formula_count,
                RecalculateSummary::default(),
            );
            result.clock_now_utc = self.pinned_clock_utc;
            result.calculation = self.resolved_calculation.clone();
            return Ok(result);
        };
        let (CoreState::Clean, Some(coverage)) = (self.state, &self.coverage) else {
            return Err(unsupported(
                "output without a completed recalculation pass",
                "source-preserving recalculation",
            ));
        };
        // A copy: the phases of every materialization are timed from the
        // end of the pass they publish.
        let mut clock = self.clock.clone();
        let mut result = publication::publish_caches(
            ingested,
            self.formula_count,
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
        result.calculation = self.resolved_calculation.clone();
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
        clock.total(self.formula_count);
        Ok(result)
    }
}

// The long-lived surface: a core that owns its bytes, with the engine and the
// pass state a caller needs between passes. The one-shot entry points use
// none of it yet; the tests do.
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
        self.ingested.as_ref().map(|ingested| &ingested.engine)
    }

    /// The engine, for mutation. The last pass's results stop being
    /// publishable until the next pass completes.
    pub(crate) fn engine_mut(&mut self) -> Option<&mut Engine<WBResolver>> {
        let ingested = self.ingested.as_mut()?;
        if self.state == CoreState::Clean {
            self.state = CoreState::Dirty;
        }
        Some(&mut ingested.engine)
    }

    pub(crate) fn state(&self) -> CoreState {
        self.state
    }

    /// Completed passes.
    pub(crate) fn pass(&self) -> u32 {
        self.pass
    }

    /// The instant every pass observes; see [`XlsxRecalculateResult::clock_now_utc`].
    pub(crate) fn pinned_clock_utc(&self) -> Option<DateTime<Utc>> {
        self.pinned_clock_utc
    }

    /// The engine's evaluation time for the last completed pass.
    pub(crate) fn last_eval_elapsed(&self) -> Option<Duration> {
        self.last_eval_elapsed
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
