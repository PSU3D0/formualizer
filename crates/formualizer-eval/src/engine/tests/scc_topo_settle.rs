use crate::arrow_store::OverlayValue;
use crate::engine::eval::{RawLiteralValue, TopoBypassReason, TopoFallbackReason, TopoSccRecord};
use crate::engine::named_range::{NameScope, NamedDefinition};
use crate::engine::{
    CycleConfig, CycleDetection, CyclePolicy, CycleTelemetry, Engine, EvalConfig,
    EvaluationProgress, EvaluationStop, TemporalEgress, VertexId, VertexKind,
};
use crate::format::FormatId;
use crate::function::{FnCaps, Function};
use crate::test_workbook::TestWorkbook;
use crate::traits::{
    ArgumentHandle, CalcValue, EvaluationContext, FunctionContext, FunctionProvider,
    NamedRangeResolver, Range, RangeResolver, ReferenceResolver, Resolver, SourceResolver, Table,
    TableResolver,
};
use crate::{CellRef, Coord, RangeRef};
use formualizer_common::{
    ExcelError, ExcelErrorExtra, ExcelErrorKind, LiteralValue, PackedSheetCell,
    col_letters_from_1based,
};
use formualizer_parse::parser::{ReferenceType, TableReference, parse};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

const FAMILY_MODES: [bool; 2] = [false, true];

fn base_config(policy: CyclePolicy, family_execution: bool) -> EvalConfig {
    EvalConfig {
        cycle: CycleConfig {
            detection: CycleDetection::Runtime,
            policy,
        },
        family_execution,
        enable_parallel: false,
        temporal_egress: TemporalEgress::Serial,
        ..EvalConfig::default()
    }
}

fn mk_engine(policy: CyclePolicy, family_execution: bool) -> Engine<TestWorkbook> {
    crate::builtins::load_builtins();
    let mut engine = Engine::new(TestWorkbook::new(), base_config(policy, family_execution));
    engine.topo_test_hooks.verify_rollback_oracle = true;
    engine
}

fn mk_frontier_engine(policy: CyclePolicy, family_execution: bool) -> Engine<TestWorkbook> {
    let mut engine = mk_engine(policy, family_execution);
    engine.topo_test_hooks.force_frontier = true;
    engine.topo_test_hooks.verify_rollback_oracle = false;
    engine
}

fn set_f<R: EvaluationContext>(e: &mut Engine<R>, sheet: &str, r: u32, c: u32, f: &str) {
    e.set_cell_formula(sheet, r, c, parse(f).unwrap()).unwrap();
}

fn set_v<R: EvaluationContext>(e: &mut Engine<R>, sheet: &str, r: u32, c: u32, v: f64) {
    e.set_cell_value(sheet, r, c, LiteralValue::Number(v))
        .unwrap();
}

fn num<R: EvaluationContext>(e: &Engine<R>, sheet: &str, r: u32, c: u32) -> f64 {
    match e.get_cell_value(sheet, r, c) {
        Some(LiteralValue::Number(n)) => n,
        Some(LiteralValue::Int(i)) => i as f64,
        other => panic!("expected number at {sheet}!r{r}c{c}, got {other:?}"),
    }
}

fn is_circ<R: EvaluationContext>(e: &Engine<R>, sheet: &str, r: u32, c: u32) -> bool {
    matches!(
        e.get_cell_value(sheet, r, c),
        Some(LiteralValue::Error(err)) if err.kind == ExcelErrorKind::Circ
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SemanticTelemetry {
    static_sccs: usize,
    phantom_sccs: usize,
    live_cycles_witnessed: usize,
    circ_cells_stamped: usize,
    settle_passes_total: usize,
    max_passes_single_scc: usize,
    iterated_sccs: usize,
    converged_sccs: usize,
    capped_sccs: usize,
    max_abs_delta_at_stop_bits: u64,
    nan_converged: usize,
}

impl SemanticTelemetry {
    fn from_cycle(t: &CycleTelemetry) -> Self {
        Self {
            static_sccs: t.static_sccs,
            phantom_sccs: t.phantom_sccs,
            live_cycles_witnessed: t.live_cycles_witnessed,
            circ_cells_stamped: t.circ_cells_stamped,
            settle_passes_total: t.settle_passes_total,
            max_passes_single_scc: t.max_passes_single_scc,
            iterated_sccs: t.iterated_sccs,
            converged_sccs: t.converged_sccs,
            capped_sccs: t.capped_sccs,
            max_abs_delta_at_stop_bits: t.max_abs_delta_at_stop.to_bits(),
            nan_converged: t.nan_converged,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PublicationSnapshot {
    values: Vec<(String, u32, u32, Option<RawLiteralValue>)>,
    stored_values: Vec<(String, u32, u32, Option<RawLiteralValue>)>,
    effective_formats: Vec<(String, u32, u32, Option<FormatId>)>,
    derived_formats: Vec<(String, u32, u32, Option<FormatId>)>,
    vertex_kinds: Vec<(String, u32, u32, Option<VertexKind>)>,
    attestations: Vec<(String, u32, u32, bool)>,
    spill_registrations: Vec<crate::engine::graph::SpillRegistrationSnapshot>,
    dirty_vertices: Vec<VertexId>,
    deltas: Vec<PackedSheetCell>,
    telemetry: SemanticTelemetry,
}

fn capture_publication<R: EvaluationContext>(
    engine: &Engine<R>,
    cells: &[(&str, u32, u32)],
    mut deltas: Vec<PackedSheetCell>,
) -> PublicationSnapshot {
    deltas.sort_unstable();
    let mut values = Vec::with_capacity(cells.len());
    let mut stored_values = Vec::with_capacity(cells.len());
    let mut effective_formats = Vec::with_capacity(cells.len());
    let mut derived_formats = Vec::with_capacity(cells.len());
    let mut vertex_kinds = Vec::with_capacity(cells.len());
    let mut attestations = Vec::with_capacity(cells.len());
    let host = engine.graph.authority_host();
    for &(sheet, r, c) in cells {
        values.push((
            sheet.to_string(),
            r,
            c,
            engine
                .get_cell_value(sheet, r, c)
                .as_ref()
                .map(RawLiteralValue::from_literal),
        ));
        stored_values.push((
            sheet.to_string(),
            r,
            c,
            engine
                .get_stored_cell_value(sheet, r, c)
                .as_ref()
                .map(RawLiteralValue::from_literal),
        ));
        effective_formats.push((
            sheet.to_string(),
            r,
            c,
            engine.effective_format_id(sheet, r, c),
        ));
        derived_formats.push((
            sheet.to_string(),
            r,
            c,
            engine.debug_derived_format_0based(sheet, r - 1, c - 1),
        ));
        let vid = engine.graph.sheet_id(sheet).and_then(|sid| {
            engine
                .graph
                .get_vertex_id_for_address(&CellRef::new_absolute(sid, r - 1, c - 1))
        });
        vertex_kinds.push((
            sheet.to_string(),
            r,
            c,
            vid.map(|v| engine.graph.get_vertex_kind(v)),
        ));
        attestations.push((
            sheet.to_string(),
            r,
            c,
            vid.is_some_and(|v| host.committed_observed(v).is_some()),
        ));
    }
    PublicationSnapshot {
        values,
        stored_values,
        effective_formats,
        derived_formats,
        vertex_kinds,
        attestations,
        spill_registrations: engine.debug_spill_registrations(),
        dirty_vertices: engine.debug_dirty_vertices(),
        deltas,
        telemetry: SemanticTelemetry::from_cycle(engine.last_cycle_telemetry()),
    }
}

fn assert_publication_parity(
    label: &str,
    cand: &PublicationSnapshot,
    frontier: &PublicationSnapshot,
) {
    assert_eq!(cand.values, frontier.values, "{label}: values mismatch");
    assert_eq!(
        cand.stored_values, frontier.stored_values,
        "{label}: stored/overlay values mismatch"
    );
    assert_eq!(
        cand.effective_formats, frontier.effective_formats,
        "{label}: effective formats mismatch"
    );
    assert_eq!(
        cand.derived_formats, frontier.derived_formats,
        "{label}: derived formats mismatch"
    );
    assert_eq!(
        cand.vertex_kinds, frontier.vertex_kinds,
        "{label}: vertex kinds mismatch"
    );
    assert_eq!(
        cand.attestations, frontier.attestations,
        "{label}: attestation mismatch"
    );
    assert_eq!(
        cand.spill_registrations, frontier.spill_registrations,
        "{label}: spill registrations mismatch"
    );
    assert_eq!(
        cand.dirty_vertices, frontier.dirty_vertices,
        "{label}: dirty vertices mismatch"
    );
    assert_eq!(cand.deltas, frontier.deltas, "{label}: deltas mismatch");
    assert_eq!(
        cand.telemetry, frontier.telemetry,
        "{label}: semantic telemetry mismatch"
    );
}

fn assert_handback_record(
    rec: &TopoSccRecord,
    expected_reason: TopoFallbackReason,
    expect_committed_undone: bool,
    label: &str,
) {
    assert!(rec.eligible, "{label}: expected eligible, got {rec:?}");
    assert!(
        rec.sweep_attempted,
        "{label}: expected sweep_attempted: {rec:?}"
    );
    assert!(
        !rec.sweep_succeeded,
        "{label}: expected hand-back, got sweep_succeeded: {rec:?}"
    );
    assert_eq!(
        rec.fallback_reason,
        Some(expected_reason),
        "{label}: fallback reason mismatch: {rec:?}"
    );
    assert!(
        rec.rollback_oracle_checked,
        "{label}: independent rollback oracle was not checked"
    );
    assert!(
        rec.rollback_oracle_diff.is_none(),
        "{label}: independent rollback oracle FAILED:\n{}",
        rec.rollback_oracle_diff.as_deref().unwrap_or("")
    );
    assert_eq!(rec.folds_during_undo, 0, "{label}: fold during undo");
    if rec.setup_scan_ran {
        assert!(
            rec.sweep_visits >= rec.members,
            "{label}: setup scan ran so charged visits must be >= members (got {} < {}): {rec:?}",
            rec.sweep_visits,
            rec.members
        );
    } else {
        assert_eq!(
            rec.sweep_visits, 0,
            "{label}: setup scan did not run so charged visits must be 0: {rec:?}"
        );
    }
    if expect_committed_undone {
        assert!(
            rec.committed_writes_undone > 0,
            "{label}: expected committed writes to be undone to exercise rollback: {rec:?}"
        );
    }
}

/// Populate an auxiliary sheet so a warming evaluation genuinely warms both
/// `lookup_index_cache` and `criteria_mask_cache` on `WarmAux!$A$1:$B$80`.
fn install_warm_cache_aux<R: EvaluationContext>(engine: &mut Engine<R>) {
    if engine.graph.sheet_id("WarmAux").is_some() {
        return;
    }
    engine.add_sheet("WarmAux").unwrap();
    set_v(engine, "WarmAux", 1, 4, 1.0); // D1 trigger to re-warm WarmAux!C1:C6 on demand
    for r in 1..=80u32 {
        set_v(engine, "WarmAux", r, 1, f64::from(r));
        set_v(engine, "WarmAux", r, 2, f64::from(r * 10));
    }
    for r in 1..=6u32 {
        set_f(
            engine,
            "WarmAux",
            r,
            3,
            "=MATCH(10,$A$1:$A$80,0)+SUMIF($A$1:$A$80,\">50\",$B$1:$B$80)+0*$D$1",
        );
    }
}

/// Zero-valued expression that makes an SCC member actually read the warmed
/// external range `WarmAux!$A$1:$B$80` through both `lookup_index_cache` (`MATCH`)
/// and `criteria_mask_cache` (`SUMIF`) without adding SCC edges or altering values.
const WARM_AUX_SCC_READ_ZERO: &str =
    "+0*(MATCH(10,WarmAux!$A$1:$A$80,0)+SUMIF(WarmAux!$A$1:$A$80,\">50\",WarmAux!$B$1:$B$80))";

/// Warm both `lookup_index_cache` and `criteria_mask_cache` on BOTH engines at the
/// current `snapshot_id` (after any SCC trigger edit), leaving the dirty SCC untouched,
/// and assert phase-local hit deltas > 0 on BOTH engines (never relying on cumulative
/// pre-SCC counters).
fn warm_caches_now<R: EvaluationContext>(
    ep: &mut Engine<R>,
    ef: &mut Engine<R>,
    bump: f64,
    label: &str,
) {
    set_v(ep, "WarmAux", 1, 4, bump);
    set_v(ef, "WarmAux", 1, 4, bump);
    let targets: Vec<(&str, u32, u32)> = (1..=6u32).map(|r| ("WarmAux", r, 3)).collect();
    for (tag, engine) in [("candidate", ep), ("frontier", ef)] {
        let lookup_before = engine.last_lookup_index_cache_report().hits;
        let crit_before = engine.debug_criteria_mask_cache_hits();
        engine.evaluate_cells(&targets).unwrap();
        let lookup_delta = engine
            .last_lookup_index_cache_report()
            .hits
            .saturating_sub(lookup_before);
        let crit_delta = engine
            .debug_criteria_mask_cache_hits()
            .saturating_sub(crit_before);
        assert!(
            lookup_delta > 0,
            "{label} ({tag}): warming pass must produce phase-local lookup_index_cache hits > 0 (got {lookup_delta})"
        );
        assert!(
            crit_delta > 0,
            "{label} ({tag}): warming pass must produce phase-local criteria_mask_cache hits > 0 (got {crit_delta})"
        );
    }
}

fn assert_warm_sweep_cache_hits(rec: &TopoSccRecord, label: &str) {
    assert!(
        rec.sweep_lookup_cache_hits > 0,
        "{label}: expected phase-local lookup_index_cache hits during sweep on SCC read range: {rec:?}"
    );
    assert!(
        rec.sweep_criteria_cache_hits > 0,
        "{label}: expected phase-local criteria_mask_cache hits during sweep on SCC read range: {rec:?}"
    );
}

fn assert_warm_handback_cache_hits(rec: &TopoSccRecord, expect_sweep_hits: bool, label: &str) {
    if expect_sweep_hits {
        assert_warm_sweep_cache_hits(rec, label);
    }
    assert!(
        rec.post_handback_lookup_cache_hits > 0,
        "{label}: expected phase-local lookup_index_cache hits during resumed frontier after hand-back: {rec:?}"
    );
    assert!(
        rec.post_handback_criteria_cache_hits > 0,
        "{label}: expected phase-local criteria_mask_cache hits during resumed frontier after hand-back: {rec:?}"
    );
}

fn col_letters(col1: u32) -> String {
    col_letters_from_1based(col1).expect("valid 1-based column")
}

fn col_a_cells(sheet: &'static str, rows: u32) -> Vec<(&'static str, u32, u32)> {
    (1..=rows).map(|r| (sheet, r, 1)).collect()
}

/* ───────────────────── Custom counting resolvers & functions ───────────────────── */

#[derive(Debug)]
struct CountingFn {
    name: &'static str,
    calls: Arc<AtomicUsize>,
    caps: FnCaps,
}

impl CountingFn {
    fn pure(name: &'static str, calls: Arc<AtomicUsize>) -> Self {
        Self {
            name,
            calls,
            caps: FnCaps::PURE,
        }
    }
}

impl Function for CountingFn {
    fn caps(&self) -> FnCaps {
        self.caps
    }
    fn name(&self) -> &'static str {
        self.name
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let x = if let Some(a) = args.first() {
            match a.value()?.into_literal() {
                LiteralValue::Number(n) => n,
                LiteralValue::Int(i) => i as f64,
                _ => 0.0,
            }
        } else {
            0.0
        };
        Ok(CalcValue::Scalar(LiteralValue::Number(x + 7.0)))
    }
}

#[derive(Debug)]
struct CancelAtFn {
    calls: Arc<AtomicUsize>,
    trip_at: usize,
    flag: Arc<AtomicBool>,
}

impl Function for CancelAtFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE
    }
    fn name(&self) -> &'static str {
        "TRIP_CANCEL"
    }
    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if n >= self.trip_at {
            self.flag.store(true, Ordering::SeqCst);
        }
        Ok(CalcValue::Scalar(LiteralValue::Number(0.0)))
    }
}

struct CountingResolver {
    inner: TestWorkbook,
    named_calls: Arc<AtomicUsize>,
    source_calls: Arc<AtomicUsize>,
    panic_on_source: bool,
}

impl CountingResolver {
    fn new(inner: TestWorkbook) -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let nc = Arc::new(AtomicUsize::new(0));
        let sc = Arc::new(AtomicUsize::new(0));
        (
            Self {
                inner,
                named_calls: Arc::clone(&nc),
                source_calls: Arc::clone(&sc),
                panic_on_source: false,
            },
            nc,
            sc,
        )
    }
}

impl EvaluationContext for CountingResolver {
    fn named_binding_presence(&self, name: &str, current_sheet: &str) -> Option<bool> {
        self.inner.named_binding_presence(name, current_sheet)
    }
    fn cancellation_token(&self) -> Option<crate::engine::CancelToken> {
        self.inner.cancellation_token()
    }
    fn resolve_range_view<'c>(
        &'c self,
        reference: &ReferenceType,
        current_sheet: &str,
    ) -> Result<crate::engine::range_view::RangeView<'c>, ExcelError> {
        self.inner.resolve_range_view(reference, current_sheet)
    }
    fn used_rows_for_columns(&self, s: &str, sc: u32, ec: u32) -> Option<(u32, u32)> {
        self.inner.used_rows_for_columns(s, sc, ec)
    }
    fn used_cols_for_rows(&self, s: &str, sr: u32, er: u32) -> Option<(u32, u32)> {
        self.inner.used_cols_for_rows(s, sr, er)
    }
    fn sheet_bounds(&self, sheet: &str) -> Option<(u32, u32)> {
        self.inner.sheet_bounds(sheet)
    }
    fn backend_caps(&self) -> crate::traits::BackendCaps {
        self.inner.backend_caps()
    }
}

impl ReferenceResolver for CountingResolver {
    fn resolve_cell_reference(
        &self,
        sheet: Option<&str>,
        row: u32,
        col: u32,
    ) -> Result<LiteralValue, ExcelError> {
        self.inner.resolve_cell_reference(sheet, row, col)
    }
}

impl RangeResolver for CountingResolver {
    fn resolve_range_reference(
        &self,
        sheet: Option<&str>,
        sr: Option<u32>,
        sc: Option<u32>,
        er: Option<u32>,
        ec: Option<u32>,
    ) -> Result<Box<dyn Range>, ExcelError> {
        self.inner.resolve_range_reference(sheet, sr, sc, er, ec)
    }
}

impl NamedRangeResolver for CountingResolver {
    fn resolve_named_range_reference(
        &self,
        name: &str,
    ) -> Result<Vec<Vec<LiteralValue>>, ExcelError> {
        self.named_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.resolve_named_range_reference(name)
    }
}

impl TableResolver for CountingResolver {
    fn resolve_table_reference(&self, tref: &TableReference) -> Result<Box<dyn Table>, ExcelError> {
        self.inner.resolve_table_reference(tref)
    }
}

impl SourceResolver for CountingResolver {
    fn resolve_source_scalar(&self, name: &str) -> Result<LiteralValue, ExcelError> {
        self.source_calls.fetch_add(1, Ordering::SeqCst);
        if self.panic_on_source {
            panic!("synthetic source callback panic");
        }
        if name.eq_ignore_ascii_case("ExtScalar") {
            Ok(LiteralValue::Number(42.0))
        } else {
            Err(ExcelError::from(ExcelErrorKind::Name))
        }
    }
}

impl FunctionProvider for CountingResolver {
    fn planning_semantic_revision(&self) -> Option<u64> {
        self.inner.planning_semantic_revision()
    }
    fn get_function(&self, ns: &str, name: &str) -> Option<Arc<dyn Function>> {
        self.inner.get_function(ns, name)
    }
}

impl Resolver for CountingResolver {}

/* ───────────────────── Shared synthetic fixtures ───────────────────── */

fn build_chain_scc(policy: CyclePolicy, family: bool, len: u32) -> Engine<TestWorkbook> {
    let mut e = mk_engine(policy, family);
    set_v(&mut e, "Sheet1", 1, 3, 10.0); // C1 trigger
    for r in 1..len {
        set_f(&mut e, "Sheet1", r, 1, &format!("=A{}+1", r + 1));
    }
    set_f(&mut e, "Sheet1", len, 1, "=IF(TRUE,C1,A1)");
    e
}

/// Wide synthetic chain: 8 rows per period across `periods` periods.
/// Rows 2..=9 form a single phantom SCC reading previous period's row 9 via `HLOOKUP`,
/// aggregating with `SUM`, `MIN`, `MAX`, `SUMIF`, and `IF`/`OR`/`AND` guards that flip
/// toward earlier and later rows during settling.
/// External static tables sit in rows 11..=12 (outside the SCC).
/// `SUMIF` keeps direct ranges in both variants: a `SUMIF` or `AVERAGEIF` whose range
/// argument is a name is dynamic (its projected rectangle is recorded at run time), so the
/// gate bypasses it. The named variant reads `ExtCritVals` through `SUM` instead.
fn populate_wide_chain<R: EvaluationContext>(
    e: &mut Engine<R>,
    periods: u32,
    use_admitted_names: bool,
) {
    install_warm_cache_aux(e);
    let last_col = col_letters(periods);
    let sid = e.graph.sheet_id("Sheet1").unwrap();
    // Row 1: period index 1..=P (headers for SCC HLOOKUP table $A$1:$<last>$9)
    // Rows 11..=12: external static param table outside the SCC
    for p in 1..=periods {
        set_v(e, "Sheet1", 1, p, f64::from(p));
        set_v(e, "Sheet1", 11, p, f64::from(p));
        set_v(e, "Sheet1", 12, p, f64::from((p % 7) + 1));
    }
    // External base rate cell outside the SCC
    let rate_col = periods + 2;
    let rate_col_str = col_letters(rate_col);
    set_v(e, "Sheet1", 1, rate_col, 5.0);

    if use_admitted_names {
        e.define_name(
            "ExtParamTbl",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(sid, Coord::from_excel(11, 1, true, true)),
                CellRef::new(sid, Coord::from_excel(12, periods, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
        e.define_name(
            "ExtCritVals",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(sid, Coord::from_excel(12, 1, true, true)),
                CellRef::new(sid, Coord::from_excel(12, periods, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
        e.define_name(
            "SheetRateCell",
            NamedDefinition::Cell(CellRef::new(
                sid,
                Coord::from_excel(1, rate_col, true, true),
            )),
            NameScope::Sheet(sid),
        )
        .unwrap();
        e.define_name(
            "ScalarBonus",
            NamedDefinition::Literal(LiteralValue::Number(2.0)),
            NameScope::Workbook,
        )
        .unwrap();
    }

    let ext_tbl = if use_admitted_names {
        "ExtParamTbl".to_string()
    } else {
        format!("$A$11:${last_col}$12")
    };
    let ext_crit = if use_admitted_names {
        "ExtCritVals".to_string()
    } else {
        format!("$A$12:${last_col}$12")
    };
    let rate_ref = if use_admitted_names {
        "SheetRateCell".to_string()
    } else {
        format!("${rate_col_str}$1")
    };
    let bonus = if use_admitted_names {
        "ScalarBonus"
    } else {
        "2"
    };
    let scc_hlookup_tbl = format!("$A$1:${last_col}$9");

    for p in 1..=periods {
        let c = col_letters(p);
        // Row 2: reads previous period's Row 9 via HLOOKUP (anti-row-major order: p reads p+1!)
        if p == periods {
            set_f(
                e,
                "Sheet1",
                2,
                p,
                &format!("=IF(TRUE,{rate_ref}+{bonus},HLOOKUP(1,{scc_hlookup_tbl},9,FALSE))"),
            );
        } else {
            set_f(
                e,
                "Sheet1",
                2,
                p,
                &format!(
                    "=HLOOKUP({c}1+1,{scc_hlookup_tbl},9,FALSE)+HLOOKUP({c}1,{ext_tbl},2,FALSE)+{bonus}+0*MATCH(10,WarmAux!$A$1:$A$80,0)"
                ),
            );
        }
        // Row 3: simple carry
        set_f(e, "Sheet1", 3, p, &format!("={c}2+1"));
        // Row 4: SUM over earlier rows in same period
        set_f(e, "Sheet1", 4, p, &format!("=SUM({c}2:{c}3)"));
        // Row 5: MIN/MAX combination
        set_f(
            e,
            "Sheet1",
            5,
            p,
            &format!("=MIN({c}2,{c}3)+MAX({c}3,{c}4)*0.25"),
        );
        // Row 6: SUMIF over external static table + warmed disjoint range + current row
        set_f(
            e,
            "Sheet1",
            6,
            p,
            &format!(
                "={c}5+SUMIF($A$11:${last_col}$11,\"<=\"&{c}1,$A$12:${last_col}$12)*0.1+0*SUM({ext_crit})+0*SUMIF(WarmAux!$A$1:$A$80,\">50\",WarmAux!$B$1:$B$80)"
            ),
        );
        // Row 7: IF/AND/OR guard flipping between earlier rows based on settled value
        set_f(
            e,
            "Sheet1",
            7,
            p,
            &format!("=IF(AND({c}2>0,OR({c}4>10,{c}5>5)),{c}6+1,{c}3+2)"),
        );
        // Row 8: IF guard reading earlier row (forward edge)
        set_f(e, "Sheet1", 8, p, &format!("=IF({c}7>{c}6,{c}7-{c}5,{c}4)"));
        // Row 9: period closing value read by period p-1
        set_f(
            e,
            "Sheet1",
            9,
            p,
            &format!("=IF(OR({c}8<0,{c}7<0),0,{c}2+{c}8*0.01+1)"),
        );
    }
}

fn wide_chain_cells(periods: u32) -> Vec<(&'static str, u32, u32)> {
    let mut cells = Vec::with_capacity((periods * 8) as usize);
    for r in 2..=9 {
        for p in 1..=periods {
            cells.push(("Sheet1", r, p));
        }
    }
    cells
}

/* ═══════════════════════ GROUP A: NEVER ENTERS THE SWEEP (BYPASS) ═══════════════════════ */

#[test]
fn bypass_d2_request_conditions_zero_gate_work_and_eligible_controls() {
    for family in FAMILY_MODES {
        let cells = col_a_cells("Sheet1", 6);
        let frontier_pub = {
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            set_v(&mut ef, "Sheet1", 1, 3, 10.0);
            for r in 1..6 {
                set_f(&mut ef, "Sheet1", r, 1, &format!("=A{}+1", r + 1));
            }
            set_f(&mut ef, "Sheet1", 6, 1, "=IF(TRUE,C1,A1)");
            let (_, d) = ef.evaluate_all_with_delta().unwrap();
            capture_publication(&ef, &cells, d.changed_cells)
        };

        // 1. A cancel token that never trips is admitted: the sweep polls it.
        {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 6);
            let flag = Arc::new(AtomicBool::new(false));
            e.evaluate_all_cancellable(crate::engine::CancelToken::from_flag(flag))
                .unwrap();
            let rec = e.last_topo_scc_record().expect("record");
            assert!(
                !rec.request_bypassed && rec.eligible && rec.sweep_succeeded,
                "untripped_cancel(family={family}): {rec:?}"
            );
            assert_eq!(e.last_cycle_telemetry().topo_settled_sccs, 1);
            assert_eq!(e.last_cycle_telemetry().settle_fallbacks, 0);
            let sp = capture_publication(&e, &cells, Vec::new());
            assert_eq!(sp.values, frontier_pub.values, "untripped_cancel values");
            assert_eq!(
                sp.stored_values, frontier_pub.stored_values,
                "untripped_cancel stored values"
            );
            assert_eq!(
                sp.dirty_vertices, frontier_pub.dirty_vertices,
                "untripped_cancel dirty vertices"
            );
        }

        // 2. Configured deadline
        {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 6);
            let mut b = e.evaluation_resource_budgets().clone();
            b.deadline.max_elapsed = Some(Duration::from_secs(60));
            e.set_evaluation_resource_budgets(b);
            let (_, d) = e.evaluate_all_with_delta().unwrap();
            let rec = e.last_topo_scc_record().expect("record");
            assert!(
                rec.request_bypassed && !rec.format_snapshot_taken && !rec.gate_ran,
                "deadline(family={family}): {rec:?}"
            );
            assert_eq!(
                rec.bypass_reason,
                Some(TopoBypassReason::DeadlineOrWorkLimit)
            );
            assert_publication_parity(
                "deadline",
                &capture_publication(&e, &cells, d.changed_cells),
                &frontier_pub,
            );
        }

        // 3. Configured work budget
        {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 6);
            let mut b = e.evaluation_resource_budgets().clone();
            b.work.max_work_units = Some(100_000);
            e.set_evaluation_resource_budgets(b);
            let (_, d) = e.evaluate_all_with_delta().unwrap();
            let rec = e.last_topo_scc_record().expect("record");
            assert!(
                rec.request_bypassed && !rec.format_snapshot_taken && !rec.gate_ran,
                "work_budget(family={family}): {rec:?}"
            );
            assert_eq!(
                rec.bypass_reason,
                Some(TopoBypassReason::DeadlineOrWorkLimit)
            );
            assert_publication_parity(
                "work_budget",
                &capture_publication(&e, &cells, d.changed_cells),
                &frontier_pub,
            );
        }

        // 4. Diagnostics collector
        {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 6);
            e.enable_operation_diagnostics(16);
            let (_, d) = e.evaluate_all_with_delta().unwrap();
            let rec = e.last_topo_scc_record().expect("record");
            assert!(
                rec.request_bypassed && !rec.format_snapshot_taken && !rec.gate_ran,
                "diag(family={family}): {rec:?}"
            );
            assert_eq!(
                rec.bypass_reason,
                Some(TopoBypassReason::DiagnosticsCollector)
            );
            assert_publication_parity(
                "diag",
                &capture_publication(&e, &cells, d.changed_cells),
                &frontier_pub,
            );
        }

        // 5. Tiny overlay memory cap (overlay_compactions must equal frontier's)
        {
            let mut ep = build_chain_scc(CyclePolicy::Error, family, 6);
            ep.config.max_overlay_memory_bytes = Some(1);
            let mut ef = build_chain_scc(CyclePolicy::Error, family, 6);
            ef.config.max_overlay_memory_bytes = Some(1);
            ef.topo_test_hooks.force_frontier = true;
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                rec.request_bypassed && !rec.format_snapshot_taken && !rec.gate_ran,
                "overlay_cap(family={family}): {rec:?}"
            );
            assert_eq!(rec.bypass_reason, Some(TopoBypassReason::OverlayMemoryCap));
            assert_eq!(
                ep.debug_overlay_compactions(),
                ef.debug_overlay_compactions(),
                "overlay_compactions must equal frontier's"
            );
            assert_publication_parity(
                "overlay_cap",
                &capture_publication(&ep, &cells, dp.changed_cells),
                &capture_publication(&ef, &cells, df.changed_cells),
            );
        }

        // 6. Resumable call WITHOUT saved state (completes in one step)
        {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 6);
            let progress = e
                .evaluate_all_until(EvaluationStop::after(Duration::from_secs(60)))
                .unwrap();
            assert!(matches!(progress, EvaluationProgress::Complete(_)));
            let rec = e.last_topo_scc_record().expect("record");
            assert!(
                rec.request_bypassed && !rec.format_snapshot_taken && !rec.gate_ran,
                "resumable_no_saved_state(family={family}): {rec:?}"
            );
            assert_eq!(rec.bypass_reason, Some(TopoBypassReason::Resumable));
        }

        // 7. Resumable continuation WITH saved state
        {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 6);
            set_f(&mut e, "Sheet1", 1, 4, "=C1+1"); // unit before SCC so stop_after_units pauses with saved state
            e.resumable_stop_after_units_for_test = Some(1);
            let first = e
                .evaluate_all_until(EvaluationStop::after(Duration::from_secs(60)))
                .unwrap();
            assert!(matches!(first, EvaluationProgress::Incomplete(_)));
            e.resumable_stop_after_units_for_test = None;
            let second = e
                .evaluate_all_until(EvaluationStop::after(Duration::from_secs(60)))
                .unwrap();
            assert!(matches!(second, EvaluationProgress::Complete(_)));
            let rec = e.last_topo_scc_record().expect("record");
            assert!(
                rec.request_bypassed && !rec.format_snapshot_taken && !rec.gate_ran,
                "resumable_continuation(family={family}): {rec:?}"
            );
            assert_eq!(rec.bypass_reason, Some(TopoBypassReason::Resumable));
        }

        // 8. Resumable step with zero soft deadline
        {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 6);
            loop {
                match e
                    .evaluate_all_until(EvaluationStop::after(Duration::ZERO))
                    .unwrap()
                {
                    EvaluationProgress::Complete(_) => break,
                    EvaluationProgress::Incomplete(_) => continue,
                }
            }
            let rec = e.last_topo_scc_record().expect("record");
            assert!(
                rec.request_bypassed && !rec.format_snapshot_taken && !rec.gate_ran,
                "resumable_zero_deadline(family={family}): {rec:?}"
            );
            assert_eq!(rec.bypass_reason, Some(TopoBypassReason::Resumable));
        }

        // 9. Eligible controls: plain evaluate_all (ledger present, no configured limits)
        {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 6);
            e.evaluate_all().unwrap();
            let rec = e.last_topo_scc_record().expect("record");
            assert!(
                !rec.request_bypassed && rec.eligible && rec.sweep_succeeded,
                "plain_eligible(family={family}): {rec:?}"
            );
            assert_eq!(e.last_cycle_telemetry().topo_settled_sccs, 1);
            assert_eq!(e.last_cycle_telemetry().settle_fallbacks, 0);
        }

        // 10. Eligible control: no-write mode without a cap
        {
            let mut ep = build_chain_scc(CyclePolicy::Error, family, 6);
            ep.config.write_formula_overlay_enabled = false;
            ep.config.max_overlay_memory_bytes = None;
            let mut ef = build_chain_scc(CyclePolicy::Error, family, 6);
            ef.config.write_formula_overlay_enabled = false;
            ef.config.max_overlay_memory_bytes = None;
            ef.topo_test_hooks.force_frontier = true;
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.request_bypassed && rec.eligible && rec.sweep_succeeded,
                "nowrite_eligible(family={family}): {rec:?}"
            );
            assert_eq!(ep.last_cycle_telemetry().topo_settled_sccs, 1);
            assert_eq!(dp.changed_cells, df.changed_cells);
            for r in 1..=6 {
                assert_eq!(
                    ep.get_cell_value("Sheet1", r, 1),
                    ef.get_cell_value("Sheet1", r, 1)
                );
            }
        }
    }
}

#[test]
fn bypass_d2_real_interruption_outcomes_match_frontier() {
    for family in FAMILY_MODES {
        // 1. Mid-group work/deadline interruption on a long chain
        let run_budget_interrupt = |force_frontier: bool| {
            let mut e = build_chain_scc(CyclePolicy::Error, family, 40);
            e.topo_test_hooks.force_frontier = force_frontier;
            let mut b = e.evaluation_resource_budgets().clone();
            b.work.max_work_units = Some(5);
            e.set_evaluation_resource_budgets(b);
            let res = e.evaluate_all_with_delta();
            let dirty = e.debug_dirty_vertices();
            let vals: Vec<_> = (1..=40)
                .map(|r| {
                    e.get_cell_value("Sheet1", r, 1)
                        .as_ref()
                        .map(RawLiteralValue::from_literal)
                })
                .collect();
            let rec = e.last_topo_scc_record().cloned();
            (res.err().map(|er| er.kind), dirty, vals, rec)
        };
        let (p_err, p_dirty, p_vals, p_rec) = run_budget_interrupt(false);
        let (f_err, f_dirty, f_vals, _) = run_budget_interrupt(true);
        assert!(p_err.is_some(), "expected resource interruption error");
        assert_eq!(p_err, f_err, "interruption error kind mismatch");
        assert_eq!(p_dirty, f_dirty, "dirty state after interruption mismatch");
        assert_eq!(p_vals, f_vals, "values after interruption mismatch");
        if let Some(rec) = p_rec {
            assert!(rec.request_bypassed && !rec.gate_ran);
        }

        // 2. Mid-group cancel token raised by a custom function
        let run_cancel_interrupt = |force_frontier: bool| {
            crate::builtins::load_builtins();
            let calls = Arc::new(AtomicUsize::new(0));
            let flag = Arc::new(AtomicBool::new(false));
            let wb = TestWorkbook::new().with_function(Arc::new(CancelAtFn {
                calls: Arc::clone(&calls),
                trip_at: 2,
                flag: Arc::clone(&flag),
            }));
            let mut e = Engine::new(
                wb,
                base_config(
                    CyclePolicy::Iterate {
                        max_iterations: 20,
                        max_change: 0.001,
                    },
                    family,
                ),
            );
            e.topo_test_hooks.force_frontier = force_frontier;
            set_f(&mut e, "Sheet1", 1, 1, "=A2+1+TRIP_CANCEL()");
            set_f(&mut e, "Sheet1", 2, 1, "=A1+1");
            let err = e
                .evaluate_all_cancellable(crate::engine::CancelToken::from_flag(flag))
                .unwrap_err();
            let dirty = e.debug_dirty_vertices();
            let vals = vec![
                e.get_cell_value("Sheet1", 1, 1),
                e.get_cell_value("Sheet1", 2, 1),
            ];
            let rec = e.last_topo_scc_record().cloned();
            (err.kind, calls.load(Ordering::SeqCst), dirty, vals, rec)
        };
        let (pe, pc, pd, pv, prec) = run_cancel_interrupt(false);
        let (fe, fc, fd, fv, _) = run_cancel_interrupt(true);
        assert_eq!(pe, ExcelErrorKind::Cancelled);
        assert_eq!(pe, fe);
        assert_eq!(pc, fc);
        assert_eq!(pd, fd);
        assert_eq!(pv, fv);
        // The untripped token is admitted; this live cycle bypasses after pass 1.
        let rec = prec.expect("record");
        assert!(!rec.request_bypassed && !rec.gate_ran, "{rec:?}");
        assert_eq!(rec.bypass_reason, Some(TopoBypassReason::Pass1Cyclic));
    }
}

#[test]
fn bypass_group_conditions_member_props_and_prescan_stamp() {
    for family in FAMILY_MODES {
        // 1. Volatile member (NOW())
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_f(e, "Sheet1", 1, 1, "=A2+NOW()*0+1");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::MemberProps),
                "volatile: {rec:?}"
            );
            assert_publication_parity(
                "volatile",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 2. Dynamic member (INDIRECT)
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_f(e, "Sheet1", 1, 1, "=A2+INDIRECT(\"C1\")");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::MemberProps),
                "dynamic: {rec:?}"
            );
            assert_publication_parity(
                "dynamic",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 2b. Dynamic member: SUMIF over a name records its projected range at run time
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                let sid = e.graph.sheet_id("Sheet1").unwrap();
                e.define_name(
                    "CritCell",
                    NamedDefinition::Range(RangeRef::new(
                        CellRef::new(sid, Coord::from_excel(1, 3, true, true)),
                        CellRef::new(sid, Coord::from_excel(1, 3, true, true)),
                    )),
                    NameScope::Workbook,
                )
                .unwrap();
                set_f(e, "Sheet1", 1, 1, "=A2+SUMIF(CritCell,\">0\",CritCell)");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::MemberProps),
                "sumif over name: {rec:?}"
            );
            assert_publication_parity(
                "sumif_over_name",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 3. Already registered 1x1 spill with downstream B1# read, deltas, and warm recalc after edit
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_f(e, "Sheet1", 1, 1, "=IF(TRUE,A3,A2)");
                set_f(e, "Sheet1", 2, 1, "=IF(A1>0,MODE.MULT(C1,C1),1)");
                set_f(e, "Sheet1", 3, 1, "=IF(TRUE,C1,A2)");
                set_f(e, "Sheet1", 1, 2, "=SUM(A2#)"); // downstream # read
            }
            // Initial eval registers 1x1 spill at A2
            ep.evaluate_all().unwrap();
            ef.evaluate_all().unwrap();
            // Warm edit keeps 1x1 spill registered entering the SCC task -> bypasses with MemberProps!
            set_v(&mut ep, "Sheet1", 1, 3, 25.0);
            set_v(&mut ef, "Sheet1", 1, 3, 25.0);
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::MemberProps),
                "registered 1x1 spill: {rec:?}"
            );
            let check = [
                ("Sheet1", 1, 1),
                ("Sheet1", 2, 1),
                ("Sheet1", 3, 1),
                ("Sheet1", 1, 2),
            ];
            assert_publication_parity(
                "registered_1x1_spill",
                &capture_publication(&ep, &check, dp.changed_cells),
                &capture_publication(&ef, &check, df.changed_cells),
            );
            assert_eq!(num(&ep, "Sheet1", 1, 2), 25.0);
        }

        // 4. Multi-cell spill anchor stamped by pre-scan -> StampedOrExcluded
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                // First establish a 2x1 multi-cell spill at A2 (outside any cycle yet)
                set_v(e, "Sheet1", 1, 4, 1.0);
                set_v(e, "Sheet1", 2, 4, 2.0);
                set_f(e, "Sheet1", 2, 1, "=INDEX($D$1:$D$2,0,0)");
                e.evaluate_all().unwrap();
                assert!(!e.debug_spill_registrations().is_empty());
                // Now connect A1 and A2 into a static SCC while A2 holds a registered 2-cell spill
                set_f(e, "Sheet1", 1, 1, "=IF(TRUE,5,A2)");
                set_f(e, "Sheet1", 2, 1, "=IF(FALSE,A1,INDEX($D$1:$D$2,0,0))");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::StampedOrExcluded),
                "prescan_stamp: {rec:?}"
            );
            let check = [("Sheet1", 1, 1), ("Sheet1", 2, 1), ("Sheet1", 3, 1)];
            assert_publication_parity(
                "prescan_stamp",
                &capture_publication(&ep, &check, dp.changed_cells),
                &capture_publication(&ef, &check, df.changed_cells),
            );
        }
    }
}

#[test]
fn bypass_names_pointing_into_group_join_as_non_cell_members() {
    for family in FAMILY_MODES {
        // 1. Cell name on a member
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                let sid = e.graph.sheet_id("Sheet1").unwrap();
                e.define_name(
                    "InSccCell",
                    NamedDefinition::Cell(CellRef::new(sid, Coord::from_excel(2, 1, true, true))),
                    NameScope::Workbook,
                )
                .unwrap();
                set_f(e, "Sheet1", 1, 1, "=InSccCell+1");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::NonCellMembers),
                "in_scc_cell: {rec:?}"
            );
            assert_publication_parity(
                "in_scc_cell",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 2 & 3. Range name over member rows (default range_expansion_limit and lowered below range size)
        for limit in [64usize, 2usize] {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                e.config.range_expansion_limit = limit;
                set_v(e, "Sheet1", 1, 10, 10.0); // J1 seed
                let sid = e.graph.sheet_id("Sheet1").unwrap();
                e.define_name(
                    "MemberRow",
                    NamedDefinition::Range(RangeRef::new(
                        CellRef::new(sid, Coord::from_excel(3, 1, true, true)),
                        CellRef::new(sid, Coord::from_excel(3, 6, true, true)),
                    )),
                    NameScope::Workbook,
                )
                .unwrap();
                // A2 reads MemberRow ($A$3:$F$3), while each cell in A3:F3 has a dead
                // branch back to A2 so {A2, A3..F3, MemberRow} form one acyclic-live static SCC
                // regardless of `range_expansion_limit`.
                set_f(e, "Sheet1", 2, 1, "=SUM(MemberRow)");
                for c in 1..=6u32 {
                    set_f(e, "Sheet1", 3, c, &format!("=IF(TRUE,$J$1+{c},A2)"));
                }
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::NonCellMembers),
                "in_scc_range(limit={limit}): {rec:?}"
            );
            let mut check = vec![("Sheet1", 2, 1)];
            for c in 1..=6 {
                check.push(("Sheet1", 3, c));
            }
            assert_publication_parity(
                &format!("in_scc_range_limit_{limit}"),
                &capture_publication(&ep, &check, dp.changed_cells),
                &capture_publication(&ef, &check, df.changed_cells),
            );
        }
    }
}

#[test]
fn bypass_replay_walk_rejections_preserve_callbacks_and_source_cache() {
    crate::builtins::load_builtins();
    for family in FAMILY_MODES {
        // 1. External source reference with counting source provider (and panicking callback variant)
        for panic_source in [false, true] {
            let run = |force_frontier: bool| {
                let (mut cr, _, src_calls) = CountingResolver::new(TestWorkbook::new());
                cr.panic_on_source = panic_source;
                let mut e = Engine::new(cr, base_config(CyclePolicy::Error, family));
                e.topo_test_hooks.force_frontier = force_frontier;
                set_v(&mut e, "Sheet1", 1, 3, 10.0);
                e.define_source_scalar("ExtScalar", Some(1)).unwrap();
                set_f(&mut e, "Sheet1", 1, 1, "=A2+ExtScalar");
                set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
                let (_, d) = e.evaluate_all_with_delta().unwrap();
                (
                    src_calls.load(Ordering::SeqCst),
                    e.debug_callback_failed(),
                    e.debug_source_cache_counts(),
                    e.last_topo_scc_record().cloned(),
                    capture_publication(&e, &col_a_cells("Sheet1", 2), d.changed_cells),
                )
            };
            let (pc, pfail, pcache, prec, ppub) = run(false);
            let (fc, ffail, fcache, _, fpub) = run(true);
            let rec = prec.expect("record");
            assert!(
                !rec.eligible
                    && matches!(
                        rec.bypass_reason,
                        Some(
                            TopoBypassReason::AstRefExternal
                                | TopoBypassReason::AstRefNamedSourceBacked
                        )
                    ),
                "external_source(panic={panic_source}): {rec:?}"
            );
            assert_eq!(pc, fc, "source provider invocation count mismatch");
            assert_eq!(pfail, ffail, "CallbackState::failed mismatch");
            assert_eq!(pcache, fcache, "source_cache counts mismatch");
            assert_publication_parity("external_source", &ppub, &fpub);
        }

        // 2. Table reference
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                let sid = e.graph.sheet_id("Sheet1").unwrap();
                e.set_cell_value("Sheet1", 1, 4, LiteralValue::Text("Amt".into()))
                    .unwrap();
                set_v(e, "Sheet1", 2, 4, 5.0);
                set_v(e, "Sheet1", 3, 4, 7.0);
                e.define_table(
                    "SalesTbl",
                    RangeRef::new(
                        CellRef::new(sid, Coord::from_excel(1, 4, true, true)),
                        CellRef::new(sid, Coord::from_excel(3, 4, true, true)),
                    ),
                    true,
                    vec!["Amt".into()],
                    false,
                )
                .unwrap();
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_f(e, "Sheet1", 1, 1, "=A2+SUM(SalesTbl[Amt])");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefTable),
                "table: {rec:?}"
            );
            assert_publication_parity(
                "table",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 3. Unresolved sheet
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_f(e, "Sheet1", 1, 1, "=A2+IFERROR(NoSuchSheet!A1,0)");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefUnresolvedSheet),
                "unresolved_sheet: {rec:?}"
            );
            assert_publication_parity(
                "unresolved_sheet",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 4. Open range (A:A) and whole-row range read by ROWS(1:228)
        for (label, formula) in [
            ("open_col", "=A2+SUM(D:D)"),
            ("whole_row_rows", "=A2+ROWS(1:228)"),
        ] {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_v(e, "Sheet1", 1, 4, 3.0);
                set_f(e, "Sheet1", 1, 1, formula);
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefOpenRange),
                "{label}: {rec:?}"
            );
            assert_publication_parity(
                label,
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 5. #CALL and LAMBDA
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_f(e, "Sheet1", 1, 1, "=A2+LAMBDA(x,x+1)(C1)");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstFunctionDisallowed),
                "lambda_call: {rec:?}"
            );
            assert_publication_parity(
                "lambda_call",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 6. Data-table display call
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_f(e, "Sheet1", 1, 1, "=A2+IFERROR(_FZ_XLSX_DATA_TABLE(C1),0)");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstFunctionDisallowed),
                "data_table_display: {rec:?}"
            );
            assert_publication_parity(
                "data_table_display",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }

        // 7. Spill operator (#)
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                set_f(e, "Sheet1", 1, 4, "=MODE.MULT(4,4)");
                set_f(e, "Sheet1", 1, 1, "=A2+SUM(D1#)");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("record");
            assert!(
                !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstSpillOp),
                "spill_op: {rec:?}"
            );
            assert_publication_parity(
                "spill_op",
                &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
            );
        }
    }
}

#[test]
fn bypass_d4_rejected_names_zero_host_calls_in_gate() {
    crate::builtins::load_builtins();

    // Helper: install gate-boundary host-call assertion on an Engine<CountingResolver>.
    let attach_gate_host_check =
        |e: &mut Engine<CountingResolver>,
         named_calls: &Arc<AtomicUsize>,
         source_calls: &Arc<AtomicUsize>| {
            let nc = Arc::clone(named_calls);
            let sc = Arc::clone(source_calls);
            let before = Arc::new(std::sync::Mutex::new(None::<(usize, usize)>));
            let b_ref = Arc::clone(&before);
            let checked = Arc::new(AtomicBool::new(false));
            let chk_ref = Arc::clone(&checked);
            e.topo_test_hooks.on_gate_boundary = Some(Arc::new(move |is_start: bool| {
                let cur = (nc.load(Ordering::SeqCst), sc.load(Ordering::SeqCst));
                if is_start {
                    *b_ref.lock().unwrap() = Some(cur);
                } else {
                    let start = b_ref.lock().unwrap().take().expect("gate start recorded");
                    assert_eq!(
                        cur, start,
                        "gate must never call host resolver (before={start:?}, after={cur:?})"
                    );
                    chk_ref.store(true, Ordering::SeqCst);
                }
            }));
            checked
        };

    // 1. Positive control + unresolved name answered by counting host resolver
    {
        let run = |force_frontier: bool| {
            let wb = TestWorkbook::new()
                .with_named_range("HostOnlyRng", vec![vec![LiteralValue::Number(3.0)]]);
            let (cr, named_calls, source_calls) = CountingResolver::new(wb);
            let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
            e.topo_test_hooks.force_frontier = force_frontier;
            let checked = if !force_frontier {
                Some(attach_gate_host_check(&mut e, &named_calls, &source_calls))
            } else {
                None
            };
            set_v(&mut e, "Sheet1", 1, 3, 10.0);
            set_f(&mut e, "Sheet1", 1, 1, "=A2+SUM(HostOnlyRng)");
            set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            let (_, d) = e.evaluate_all_with_delta().unwrap();
            (
                named_calls.load(Ordering::SeqCst),
                checked.map(|c| c.load(Ordering::SeqCst)),
                e.last_topo_scc_record().cloned(),
                capture_publication(&e, &col_a_cells("Sheet1", 2), d.changed_cells),
            )
        };
        let (p_nc, p_chk, p_rec, p_pub) = run(false);
        let (f_nc, _, _, f_pub) = run(true);
        assert!(
            f_nc > 0,
            "positive control: frontier must call counting host resolver"
        );
        assert_eq!(p_chk, Some(true), "gate boundary check must have executed");
        let rec = p_rec.expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedUnresolved),
            "unresolved name: {rec:?}"
        );
        assert_eq!(p_nc, f_nc);
        assert_publication_parity("unresolved_name", &p_pub, &f_pub);
    }

    // 2. Host custom function behind a Formula name
    {
        let run = |force_frontier: bool| {
            let fn_calls = Arc::new(AtomicUsize::new(0));
            let wb = TestWorkbook::new().with_function(Arc::new(CountingFn::pure(
                "HOST_COUNT",
                Arc::clone(&fn_calls),
            )));
            let (cr, nc, sc) = CountingResolver::new(wb);
            let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
            e.topo_test_hooks.force_frontier = force_frontier;
            let checked = if !force_frontier {
                Some(attach_gate_host_check(&mut e, &nc, &sc))
            } else {
                None
            };
            set_v(&mut e, "Sheet1", 1, 3, 10.0);
            e.define_name(
                "HostFormula",
                NamedDefinition::Formula {
                    ast: parse("=HOST_COUNT(C1)").unwrap(),
                    dependencies: Vec::new(),
                    range_deps: Vec::new(),
                },
                NameScope::Workbook,
            )
            .unwrap();
            set_f(&mut e, "Sheet1", 1, 1, "=A2+SUM(HostFormula)");
            set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            let (_, d) = e.evaluate_all_with_delta().unwrap();
            (
                fn_calls.load(Ordering::SeqCst),
                checked.map(|c| c.load(Ordering::SeqCst)),
                e.last_topo_scc_record().cloned(),
                capture_publication(&e, &col_a_cells("Sheet1", 2), d.changed_cells),
            )
        };
        let (pc, pchk, prec, ppub) = run(false);
        let (fc, _, _, fpub) = run(true);
        assert_eq!(pchk, Some(true));
        let rec = prec.expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedFormula),
            "host fn behind formula name: {rec:?}"
        );
        assert_eq!(pc, fc);
        assert_publication_parity("host_fn_formula_name", &ppub, &fpub);
    }

    // 3. Graph Range name shadowed by a source scalar of the same text
    {
        let (cr, nc, sc) = CountingResolver::new(TestWorkbook::new());
        let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
        let checked = attach_gate_host_check(&mut e, &nc, &sc);
        set_v(&mut e, "Sheet1", 1, 3, 5.0);
        let sid = e.graph.sheet_id("Sheet1").unwrap();
        e.define_name(
            "ExtScalar",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(sid, Coord::from_excel(1, 3, true, true)),
                CellRef::new(sid, Coord::from_excel(1, 3, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
        e.define_source_scalar("ExtScalar", Some(1)).unwrap();
        set_f(&mut e, "Sheet1", 1, 1, "=A2+SUM(ExtScalar)");
        set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
        e.evaluate_all().unwrap();
        assert!(checked.load(Ordering::SeqCst));
        let rec = e.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedSourceBacked),
            "source_backed: {rec:?}"
        );
    }

    // 4. Caller-relative name calling a custom function
    {
        let run = |force_frontier: bool| {
            let calls = Arc::new(AtomicUsize::new(0));
            let wb = TestWorkbook::new()
                .with_function(Arc::new(CountingFn::pure("REL_FN", Arc::clone(&calls))));
            let (cr, nc, sc) = CountingResolver::new(wb);
            let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
            e.topo_test_hooks.force_frontier = force_frontier;
            let checked = if !force_frontier {
                Some(attach_gate_host_check(&mut e, &nc, &sc))
            } else {
                None
            };
            set_v(&mut e, "Sheet1", 1, 3, 5.0);
            e.define_caller_relative_name(
                "RelName",
                parse("=REL_FN(C1)").unwrap(),
                NameScope::Workbook,
            )
            .unwrap();
            set_f(&mut e, "Sheet1", 1, 1, "=A2+RelName");
            set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            let (_, d) = e.evaluate_all_with_delta().unwrap();
            (
                calls.load(Ordering::SeqCst),
                checked.map(|c| c.load(Ordering::SeqCst)),
                e.last_topo_scc_record().cloned(),
                capture_publication(&e, &col_a_cells("Sheet1", 2), d.changed_cells),
            )
        };
        let (pc, pchk, prec, ppub) = run(false);
        let (fc, _, _, fpub) = run(true);
        assert_eq!(pchk, Some(true));
        let rec = prec.expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedCallerRelative),
            "caller_relative: {rec:?}"
        );
        assert!(pc > 0 && pc == fc);
        assert_publication_parity("caller_relative", &ppub, &fpub);
    }

    // 5. Formula name that is exactly one external reference, with counting source provider
    {
        let run = |force_frontier: bool| {
            let (cr, nc, sc) = CountingResolver::new(TestWorkbook::new());
            let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
            e.topo_test_hooks.force_frontier = force_frontier;
            let checked = if !force_frontier {
                Some(attach_gate_host_check(&mut e, &nc, &sc))
            } else {
                None
            };
            set_v(&mut e, "Sheet1", 1, 3, 5.0);
            e.define_source_scalar("ExtScalar", Some(1)).unwrap();
            e.define_name(
                "WrapExt",
                NamedDefinition::Formula {
                    ast: parse("=ExtScalar").unwrap(),
                    dependencies: Vec::new(),
                    range_deps: Vec::new(),
                },
                NameScope::Workbook,
            )
            .unwrap();
            set_f(&mut e, "Sheet1", 1, 1, "=A2+WrapExt");
            set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            let (_, d) = e.evaluate_all_with_delta().unwrap();
            (
                sc.load(Ordering::SeqCst),
                checked.map(|c| c.load(Ordering::SeqCst)),
                e.last_topo_scc_record().cloned(),
                capture_publication(&e, &col_a_cells("Sheet1", 2), d.changed_cells),
            )
        };
        let (psc, pchk, prec, ppub) = run(false);
        let (fsc, _, _, fpub) = run(true);
        assert_eq!(pchk, Some(true));
        let rec = prec.expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedFormula),
            "formula_ext_ref: {rec:?}"
        );
        assert_eq!(psc, fsc);
        assert_publication_parity("formula_ext_ref", &ppub, &fpub);
    }

    // 6. Array literal name
    {
        let (cr, nc, sc) = CountingResolver::new(TestWorkbook::new());
        let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
        let checked = attach_gate_host_check(&mut e, &nc, &sc);
        set_v(&mut e, "Sheet1", 1, 3, 5.0);
        e.define_name(
            "ArrLit",
            NamedDefinition::Literal(LiteralValue::Array(vec![vec![
                LiteralValue::Number(1.0),
                LiteralValue::Number(2.0),
            ]])),
            NameScope::Workbook,
        )
        .unwrap();
        set_f(&mut e, "Sheet1", 1, 1, "=A2+SUM(ArrLit)");
        set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
        e.evaluate_all().unwrap();
        assert!(checked.load(Ordering::SeqCst));
        let rec = e.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedArrayLiteral),
            "array_lit: {rec:?}"
        );
    }

    // 7. Cross-sheet Range name
    {
        let (cr, nc, sc) = CountingResolver::new(TestWorkbook::new());
        let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
        let checked = attach_gate_host_check(&mut e, &nc, &sc);
        e.add_sheet("Sheet2").unwrap();
        let s1 = e.graph.sheet_id("Sheet1").unwrap();
        let s2 = e.graph.sheet_id("Sheet2").unwrap();
        set_v(&mut e, "Sheet1", 1, 3, 5.0);
        e.define_name(
            "CrossRng",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(s1, Coord::from_excel(1, 3, true, true)),
                CellRef::new(s2, Coord::from_excel(1, 3, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
        set_f(&mut e, "Sheet1", 1, 1, "=A2+SUM(CrossRng)");
        set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
        e.evaluate_all().unwrap();
        assert!(checked.load(Ordering::SeqCst));
        let rec = e.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedCrossSheet),
            "cross_sheet: {rec:?}"
        );
    }

    // 8. Cell name on a sheet without grid storage
    {
        let (cr, nc, sc) = CountingResolver::new(TestWorkbook::new());
        let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
        let checked = attach_gate_host_check(&mut e, &nc, &sc);
        e.add_sheet("NoGrid").unwrap();
        let ng_sid = e.graph.sheet_id("NoGrid").unwrap();
        set_v(&mut e, "Sheet1", 1, 3, 5.0);
        e.define_name(
            "MissingGridCell",
            NamedDefinition::Cell(CellRef::new(ng_sid, Coord::from_excel(1, 1, true, true))),
            NameScope::Workbook,
        )
        .unwrap();
        set_f(&mut e, "Sheet1", 1, 1, "=A2+IF(FALSE,MissingGridCell,0)");
        set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
        e.debug_drop_arrow_sheet("NoGrid");
        e.evaluate_all().unwrap();
        assert!(checked.load(Ordering::SeqCst));
        let rec = e.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedNoGridSheet),
            "no_grid_sheet: {rec:?}"
        );
    }

    // 9. Scope shadowing: workbook Range shadowed by sheet-scoped Formula on Sheet2,
    //    with the SAME AstNodeId shared by members on Sheet1 and Sheet2!
    {
        let (cr, nc, sc) = CountingResolver::new(TestWorkbook::new());
        let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
        let checked = attach_gate_host_check(&mut e, &nc, &sc);
        e.add_sheet("Sheet2").unwrap();
        let s1 = e.graph.sheet_id("Sheet1").unwrap();
        let s2 = e.graph.sheet_id("Sheet2").unwrap();
        set_v(&mut e, "Sheet1", 1, 3, 5.0);
        set_v(&mut e, "Sheet2", 1, 3, 9.0);
        e.define_name(
            "SharedNm",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(s1, Coord::from_excel(1, 3, true, true)),
                CellRef::new(s1, Coord::from_excel(1, 3, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
        e.define_name(
            "SharedNm",
            NamedDefinition::Formula {
                ast: parse("=Sheet2!$C$1*2").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Sheet(s2),
        )
        .unwrap();
        // Identical formula text shares the AstNodeId in the arena across Sheet1 and Sheet2.
        set_f(&mut e, "Sheet1", 1, 1, "=SUM(SharedNm)+Sheet2!A2");
        set_f(&mut e, "Sheet2", 1, 1, "=SUM(SharedNm)+Sheet1!A1");
        set_f(&mut e, "Sheet2", 2, 1, "=IF(TRUE,Sheet1!C1,Sheet2!A1)");
        e.evaluate_all().unwrap();
        assert!(checked.load(Ordering::SeqCst));
        let rec = e.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedFormula),
            "shared AST shadowing must check (AstNodeId, SheetId): {rec:?}"
        );
    }

    // 10. Explicit Sheet2!OnlyS2 prefix from Sheet1
    {
        let (cr, nc, sc) = CountingResolver::new(TestWorkbook::new());
        let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
        let checked = attach_gate_host_check(&mut e, &nc, &sc);
        e.add_sheet("Sheet2").unwrap();
        let s2 = e.graph.sheet_id("Sheet2").unwrap();
        set_v(&mut e, "Sheet1", 1, 3, 5.0);
        set_v(&mut e, "Sheet2", 1, 3, 9.0);
        e.define_name(
            "OnlyS2",
            NamedDefinition::Formula {
                ast: parse("=Sheet2!$C$1+1").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Sheet(s2),
        )
        .unwrap();
        set_f(&mut e, "Sheet1", 1, 1, "=A2+Sheet2!OnlyS2");
        set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
        e.evaluate_all().unwrap();
        assert!(checked.load(Ordering::SeqCst));
        let rec = e.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstRefNamedFormula),
            "explicit sheet prefix: {rec:?}"
        );
    }

    // 11. Admitted Range name with force_materialize_range_views = true
    {
        let (cr, nc, sc) = CountingResolver::new(TestWorkbook::new());
        let mut e = Engine::new(cr, base_config(CyclePolicy::Error, false));
        e.force_materialize_range_views = true;
        let checked = attach_gate_host_check(&mut e, &nc, &sc);
        let s1 = e.graph.sheet_id("Sheet1").unwrap();
        set_v(&mut e, "Sheet1", 1, 3, 5.0);
        e.define_name(
            "GoodRng",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(s1, Coord::from_excel(1, 3, true, true)),
                CellRef::new(s1, Coord::from_excel(1, 3, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
        set_f(&mut e, "Sheet1", 1, 1, "=A2+SUM(GoodRng)");
        set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
        e.evaluate_all().unwrap();
        assert!(checked.load(Ordering::SeqCst));
        let rec = e.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::RangeViewsMaterialized),
            "force_materialize_range_views: {rec:?}"
        );
    }
}

#[test]
fn bypass_captured_override_ignores_live_provider_revert() {
    crate::builtins::load_builtins();

    // Custom SUM that reverts the live provider back to builtin SUM on its very first call!
    #[derive(Debug)]
    struct SelfRevertingSum {
        override_live: Arc<AtomicBool>,
        calls: Arc<AtomicUsize>,
    }

    impl Function for SelfRevertingSum {
        fn caps(&self) -> FnCaps {
            FnCaps::PURE
        }
        fn name(&self) -> &'static str {
            "SUM"
        }
        fn eval<'a, 'b, 'c>(
            &self,
            args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // Revert live provider to builtin SUM before the SCC gate runs!
            self.override_live.store(false, Ordering::SeqCst);
            let mut acc = 100.0;
            for a in args {
                if let LiteralValue::Number(n) = a.value()?.into_literal() {
                    acc += n;
                }
            }
            Ok(CalcValue::Scalar(LiteralValue::Number(acc)))
        }
    }

    struct SwitchingProvider {
        inner: TestWorkbook,
        override_live: Arc<AtomicBool>,
        custom_sum: Arc<dyn Function>,
    }
    impl EvaluationContext for SwitchingProvider {}
    impl ReferenceResolver for SwitchingProvider {
        fn resolve_cell_reference(
            &self,
            s: Option<&str>,
            r: u32,
            c: u32,
        ) -> Result<LiteralValue, ExcelError> {
            self.inner.resolve_cell_reference(s, r, c)
        }
    }
    impl RangeResolver for SwitchingProvider {
        fn resolve_range_reference(
            &self,
            s: Option<&str>,
            sr: Option<u32>,
            sc: Option<u32>,
            er: Option<u32>,
            ec: Option<u32>,
        ) -> Result<Box<dyn Range>, ExcelError> {
            self.inner.resolve_range_reference(s, sr, sc, er, ec)
        }
    }
    impl NamedRangeResolver for SwitchingProvider {
        fn resolve_named_range_reference(
            &self,
            n: &str,
        ) -> Result<Vec<Vec<LiteralValue>>, ExcelError> {
            self.inner.resolve_named_range_reference(n)
        }
    }
    impl TableResolver for SwitchingProvider {
        fn resolve_table_reference(
            &self,
            t: &TableReference,
        ) -> Result<Box<dyn Table>, ExcelError> {
            self.inner.resolve_table_reference(t)
        }
    }
    impl SourceResolver for SwitchingProvider {}
    impl FunctionProvider for SwitchingProvider {
        fn get_function(&self, ns: &str, name: &str) -> Option<Arc<dyn Function>> {
            if ns.is_empty()
                && name.eq_ignore_ascii_case("SUM")
                && self.override_live.load(Ordering::SeqCst)
            {
                return Some(Arc::clone(&self.custom_sum));
            }
            self.inner.get_function(ns, name)
        }
    }
    impl Resolver for SwitchingProvider {}

    let run = |force_frontier: bool| {
        let override_live = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let custom_sum: Arc<dyn Function> = Arc::new(SelfRevertingSum {
            override_live: Arc::clone(&override_live),
            calls: Arc::clone(&calls),
        });
        let provider = SwitchingProvider {
            inner: TestWorkbook::new(),
            override_live: Arc::clone(&override_live),
            custom_sum,
        };
        let mut e = Engine::new(provider, base_config(CyclePolicy::Error, false));
        e.topo_test_hooks.force_frontier = force_frontier;
        set_v(&mut e, "Sheet1", 1, 3, 10.0);
        set_f(&mut e, "Sheet1", 1, 1, "=SUM(A2)");
        set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
        let (_, d) = e.evaluate_all_with_delta().unwrap();
        assert!(
            !override_live.load(Ordering::SeqCst),
            "live provider must have reverted to builtin SUM before gate ran"
        );
        (
            calls.load(Ordering::SeqCst),
            e.last_topo_scc_record().cloned(),
            capture_publication(&e, &col_a_cells("Sheet1", 2), d.changed_cells),
        )
    };
    let (pc, prec, ppub) = run(false);
    let (fc, _, fpub) = run(true);
    let rec = prec.expect("record");
    assert!(
        !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstFunctionDisallowed),
        "captured custom SUM must reject even after live provider reverted: {rec:?}"
    );
    assert_eq!(pc, fc);
    assert_publication_parity("captured_override", &ppub, &fpub);
}

#[test]
fn bypass_overlay_not_in_place_after_pass1_fold() {
    // Warm chunk: dense fragment over rows 0..64. Shadow 30 non-member points (rows 30..60).
    // Members sit at rows 0, 1, 2 (A1, A2, A3). Pass 1 writes row 0 (shadowed=31),
    // then row 1 (shadowed=32 -> FOLD! moves row 0 and row 1 points into fragment!),
    // then row 2 (shadowed=1). After Pass 1, row 0 and row 1 have NO points -> OverlayNotInPlace!
    for family in FAMILY_MODES {
        let setup = |force_frontier: bool| {
            let mut e = mk_engine(CyclePolicy::Error, family);
            e.topo_test_hooks.force_frontier = force_frontier;
            set_v(&mut e, "Sheet1", 1, 3, 10.0);
            set_f(&mut e, "Sheet1", 1, 1, "=A2+1");
            set_f(&mut e, "Sheet1", 2, 1, "=A3+1");
            set_f(&mut e, "Sheet1", 3, 1, "=IF(TRUE,C1,A1)");
            // Install dense computed fragment covering rows 0..64 in column 0
            e.debug_install_computed_dense_fragment(
                "Sheet1",
                0,
                0,
                (0..64).map(|i| OverlayValue::Number(i as f64)).collect(),
            );
            // Shadow 30 non-member offsets (rows 30..60) so Pass 1's 2nd member write hits threshold 32
            for row0 in 30..60 {
                e.debug_set_computed_overlay_scalar("Sheet1", row0, 0, OverlayValue::Number(99.0));
            }
            e
        };
        let mut ep = setup(false);
        let mut ef = setup(true);
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        let rec = ep.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::OverlayNotInPlace),
            "fold during pass 1 must bypass with OverlayNotInPlace: {rec:?}"
        );
        assert_publication_parity(
            "overlay_not_in_place",
            &capture_publication(&ep, &col_a_cells("Sheet1", 3), dp.changed_cells),
            &capture_publication(&ef, &col_a_cells("Sheet1", 3), df.changed_cells),
        );
    }
}

#[test]
fn bypass_format_only_stale_after_pass1() {
    for family in FAMILY_MODES {
        let setup = |force_frontier: bool| {
            let mut e = mk_engine(CyclePolicy::Error, family);
            set_v(&mut e, "Sheet1", 1, 3, 0.0);
            set_f(&mut e, "Sheet1", 1, 1, "=IF(TRUE,A2,A2)");
            set_f(
                &mut e,
                "Sheet1",
                2,
                1,
                "=IF(C1=1,DATE(2024,1,1),45292)+IF(FALSE,A1,0)",
            );
            e.topo_test_hooks.force_frontier = true;
            e.evaluate_all().unwrap();
            e.topo_test_hooks.force_frontier = force_frontier;
            set_v(&mut e, "Sheet1", 1, 3, 1.0);
            e
        };
        let mut ep = setup(false);
        let mut ef = setup(true);
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        let rec = ep.last_topo_scc_record().expect("record");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::FormatOnlyStale),
            "format_only_stale: {rec:?}"
        );
        assert_publication_parity(
            "format_only_stale",
            &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
            &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
        );
    }
}

/// Format-only fixture: `A1` reads `A2` before `A2` runs in pass 1; `A2`
/// yields 45292 either way, as a `DATE` when `C1 = 1` and unformatted
/// otherwise. `A2`'s untaken `A1` branch closes the static cycle.
fn build_format_only_group(policy: CyclePolicy, family: bool, c1: f64) -> Engine<TestWorkbook> {
    let mut e = mk_engine(policy, family);
    set_v(&mut e, "Sheet1", 1, 3, c1);
    set_f(&mut e, "Sheet1", 1, 1, "=IF(TRUE,A2,A2)");
    set_f(
        &mut e,
        "Sheet1",
        2,
        1,
        "=IF(C1=1,DATE(2024,1,1),45292)+IF(FALSE,A1,0)",
    );
    e
}

/// Sets a format point on `Sheet1!A2`: in the computed overlay (`explicit ==
/// false`) or in the user overlay, as an explicit format (`explicit == true`).
fn set_a2_format_point<R: EvaluationContext>(e: &mut Engine<R>, format: FormatId, explicit: bool) {
    let sid = e.graph.sheet_id("Sheet1").unwrap();
    let asheet = e.arrow_sheet_by_id_mut(sid).expect("arrow sheet");
    let (chunk_idx, in_off) = asheet.chunk_of_row(1).expect("A2 chunk");
    let chunk = asheet.columns[0].chunk_mut(chunk_idx).expect("A2 chunk");
    if explicit {
        chunk.overlay.set_format(in_off, Some(format));
    } else {
        chunk.computed_overlay.set_format(in_off, Some(format));
    }
}

fn mark_a1_a2_dirty<R: EvaluationContext>(e: &mut Engine<R>) {
    let sid = e.graph.sheet_id("Sheet1").unwrap();
    for row0 in 0..2 {
        let v = e
            .graph
            .get_vertex_id_for_address(&CellRef::new_absolute(sid, row0, 0))
            .expect("member vertex");
        e.graph.debug_mark_dirty(v);
    }
}

#[test]
fn bypass_format_only_stale_when_stored_format_disagrees_with_derived() {
    // A cancelled ordinary unit can record a new derived format and then have
    // its overlay write refused, leaving `A2`'s stored point at `TIME` while
    // the derived map says `DATE`. Pass 1 then mirrors `DATE` with the same
    // value: the derived map does not change, but what `A1` read (`TIME`)
    // does, so the group must bypass as format-only stale.
    for family in FAMILY_MODES {
        let setup = |force_frontier: bool| {
            let mut e = build_format_only_group(CyclePolicy::Error, family, 1.0);
            e.topo_test_hooks.force_frontier = true;
            e.evaluate_all().unwrap();
            e.topo_test_hooks.force_frontier = force_frontier;
            e.topo_test_hooks.verify_rollback_oracle = !force_frontier;
            assert_eq!(
                e.debug_derived_format_0based("Sheet1", 1, 0),
                Some(FormatId::DATE)
            );
            set_a2_format_point(&mut e, FormatId::TIME, false);
            assert_eq!(e.effective_format_id("Sheet1", 2, 1), Some(FormatId::TIME));
            mark_a1_a2_dirty(&mut e);
            e
        };
        let mut ep = setup(false);
        let mut ef = setup(true);
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        let rec = ep.last_topo_scc_record().expect("record");
        assert!(
            rec.bypass_reason == Some(TopoBypassReason::FormatOnlyStale),
            "stored/derived mismatch(family={family}): {rec:?}"
        );
        assert_eq!(ep.effective_format_id("Sheet1", 2, 1), Some(FormatId::DATE));
        assert_publication_parity(
            "stored_derived_mismatch",
            &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
            &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
        );
    }
}

#[test]
fn explicit_format_masking_a_derived_change_is_not_format_only_stale() {
    // An explicit `TIME` format on `A2` masks its derived change to `DATE`:
    // what `A1` read does not change, so nothing is stale after pass 1 and
    // the group is already settled, without a format-only bypass.
    for family in FAMILY_MODES {
        let setup = |force_frontier: bool| {
            let mut e = build_format_only_group(CyclePolicy::Error, family, 0.0);
            e.topo_test_hooks.force_frontier = true;
            e.evaluate_all().unwrap();
            e.topo_test_hooks.force_frontier = force_frontier;
            e.topo_test_hooks.verify_rollback_oracle = !force_frontier;
            set_a2_format_point(&mut e, FormatId::TIME, true);
            set_v(&mut e, "Sheet1", 1, 3, 1.0);
            e
        };
        let mut ep = setup(false);
        let mut ef = setup(true);
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        assert_eq!(
            ep.debug_derived_format_0based("Sheet1", 1, 0),
            Some(FormatId::DATE)
        );
        assert_eq!(ep.effective_format_id("Sheet1", 2, 1), Some(FormatId::TIME));
        let rec = ep.last_topo_scc_record().expect("record");
        assert!(
            rec.already_settled && rec.bypass_reason.is_none(),
            "masked derived change(family={family}): {rec:?}"
        );
        assert_publication_parity(
            "masked_derived_change",
            &capture_publication(&ep, &col_a_cells("Sheet1", 2), dp.changed_cells),
            &capture_publication(&ef, &col_a_cells("Sheet1", 2), df.changed_cells),
        );
    }
}

#[test]
fn bypass_cyclic_after_pass1_never_reaches_gate() {
    for family in FAMILY_MODES {
        // Spill-identity iteration fixture (scc_runtime_cycles.rs L1433) starts with live cycle after pass 1
        let mut ep = mk_engine(
            CyclePolicy::Iterate {
                max_iterations: 10,
                max_change: 0.001,
            },
            family,
        );
        let mut ef = mk_frontier_engine(
            CyclePolicy::Iterate {
                max_iterations: 10,
                max_change: 0.001,
            },
            family,
        );
        for e in [&mut ep, &mut ef] {
            set_f(e, "Sheet1", 1, 1, "=SUM(B1#)");
            set_f(e, "Sheet1", 1, 2, "=IF(C1>=2,MODE.MULT(42,42),42)");
            set_f(e, "Sheet1", 1, 3, "=IF(C1>=2,2,C1+1)+IF(ISERROR(A1),0,0)");
            set_f(e, "Sheet1", 1, 4, "=SUM(B1#)");
        }
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        let rec = ep.last_topo_scc_record().expect("record");
        assert!(
            !rec.gate_ran
                && !rec.format_snapshot_taken
                && rec.bypass_reason == Some(TopoBypassReason::Pass1Cyclic),
            "cyclic after pass 1 must never reach gate or snapshot formats: {rec:?}"
        );
        assert_eq!(ep.last_cycle_telemetry().settle_passes_total, 5);
        assert_eq!(ep.last_cycle_telemetry().topo_settled_sccs, 0);
        assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 0);
        let check = [
            ("Sheet1", 1, 1),
            ("Sheet1", 1, 2),
            ("Sheet1", 1, 3),
            ("Sheet1", 1, 4),
        ];
        assert_publication_parity(
            "cyclic_after_pass1",
            &capture_publication(&ep, &check, dp.changed_cells),
            &capture_publication(&ef, &check, df.changed_cells),
        );
    }
}

#[test]
fn settled_after_pass1_skips_the_group_gate_and_plan() {
    for family in FAMILY_MODES {
        // Pass 1 runs A1 (reads C1), then A2 (reads A1), then A3 (reads A2):
        // member order is already topological, so nothing is stale after it.
        // `A1`'s untaken `A3` branch closes the static cycle.
        let build = || {
            let mut e = mk_engine(CyclePolicy::Error, family);
            set_v(&mut e, "Sheet1", 1, 3, 10.0);
            set_f(&mut e, "Sheet1", 1, 1, "=IF(TRUE,C1,A3)");
            set_f(&mut e, "Sheet1", 2, 1, "=A1+1");
            set_f(&mut e, "Sheet1", 3, 1, "=A2+1");
            e
        };
        let mut ep = build();
        let gate_entries = Arc::new(AtomicUsize::new(0));
        let entries = Arc::clone(&gate_entries);
        ep.topo_test_hooks.on_gate_boundary = Some(Arc::new(move |entering| {
            if entering {
                entries.fetch_add(1, Ordering::SeqCst);
            }
        }));
        let mut ef = build();
        ef.topo_test_hooks.force_frontier = true;
        ef.topo_test_hooks.verify_rollback_oracle = false;
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();

        let rec = ep.last_topo_scc_record().expect("record");
        let label = format!("settled(family={family})");
        assert!(
            rec.already_settled
                && !rec.gate_ran
                && !rec.format_snapshot_taken
                && !rec.sweep_attempted
                && rec.bypass_reason.is_none(),
            "{label}: an already-settled group must skip the gate: {rec:?}"
        );
        assert_eq!(
            gate_entries.load(Ordering::SeqCst),
            0,
            "{label}: gate entered"
        );
        let t = ep.last_cycle_telemetry();
        assert_eq!(t.phantom_sccs, 1, "{label}: {t:?}");
        assert_eq!(t.settle_passes_total, 1, "{label}: {t:?}");
        assert_eq!(t.topo_settled_sccs, 0, "{label}: {t:?}");
        assert_eq!(t.settle_fallbacks, 0, "{label}: {t:?}");
        assert_eq!(num(&ep, "Sheet1", 3, 1), 12.0);
        let cells = col_a_cells("Sheet1", 3);
        assert_publication_parity(
            &label,
            &capture_publication(&ep, &cells, dp.changed_cells),
            &capture_publication(&ef, &cells, df.changed_cells),
        );
    }
}

/* ═══════════════════════ GROUP B: FORCED HAND-BACK ═══════════════════════ */

fn build_r1(policy: CyclePolicy, family: bool, external_cell_name: bool) -> Engine<TestWorkbook> {
    let mut e = mk_engine(policy, family);
    install_warm_cache_aux(&mut e);
    set_v(&mut e, "Sheet1", 1, 3, 100.0); // C1 trigger
    if external_cell_name {
        let sid = e.graph.sheet_id("Sheet1").unwrap();
        e.define_name(
            "TriggerC1",
            NamedDefinition::Cell(CellRef::new(sid, Coord::from_excel(1, 3, true, true))),
            NameScope::Workbook,
        )
        .unwrap();
    }
    set_f(
        &mut e,
        "Sheet1",
        1,
        1,
        &format!("=IF(TRUE,A5,A2){WARM_AUX_SCC_READ_ZERO}"),
    );
    set_f(
        &mut e,
        "Sheet1",
        2,
        1,
        if external_cell_name {
            "=IF(A1=TriggerC1,A4,A1+1)"
        } else {
            "=IF(A1=C1,A4,A1+1)"
        },
    );
    set_f(&mut e, "Sheet1", 3, 1, "=IF(TRUE,A1*5,A2)");
    set_f(&mut e, "Sheet1", 4, 1, "=IF(A3=0,A2,50)");
    set_f(
        &mut e,
        "Sheet1",
        5,
        1,
        if external_cell_name {
            "=IF(TRUE,TriggerC1,A3)"
        } else {
            "=IF(TRUE,C1,A3)"
        },
    );
    e
}

fn build_r2(policy: CyclePolicy, family: bool) -> Engine<TestWorkbook> {
    let mut e = mk_engine(policy, family);
    install_warm_cache_aux(&mut e);
    set_v(&mut e, "Sheet1", 1, 3, 100.0);
    set_f(
        &mut e,
        "Sheet1",
        1,
        1,
        &format!("=IF(TRUE,A5,A2){WARM_AUX_SCC_READ_ZERO}"),
    );
    set_f(&mut e, "Sheet1", 2, 1, "=IF(A1=C1,A4,A1+1)");
    set_f(&mut e, "Sheet1", 3, 1, "=IF(TRUE,A2+10,A4)");
    set_f(&mut e, "Sheet1", 4, 1, "=IF(TRUE,A3+1,A5)");
    set_f(&mut e, "Sheet1", 5, 1, "=IF(TRUE,C1,A3)");
    e
}

fn build_late_k_hop_cycle(policy: CyclePolicy, family: bool, hops: u32) -> Engine<TestWorkbook> {
    // Pass 1 is acyclic (all 0s until the last cell reads C1=100).
    // Chain propagates upward through `hops` cells before flipping A1 onto A_{hops+2},
    // closing a real non-convergent live cycle A1 <-> A_{hops+2}.
    let mut e = mk_engine(policy, family);
    install_warm_cache_aux(&mut e);
    set_v(&mut e, "Sheet1", 1, 3, 100.0);
    // Row 1: flips into cycle once Row 2 reaches 100
    set_f(
        &mut e,
        "Sheet1",
        1,
        1,
        &format!("=IF(A2=100,A{}+1,A2)", hops + 2),
    );
    // Rows 2..=hops: hop chain upward from Row hops+1
    for r in 2..=hops {
        if r == hops {
            set_f(
                &mut e,
                "Sheet1",
                r,
                1,
                &format!("=A{}{WARM_AUX_SCC_READ_ZERO}", r + 1),
            );
        } else {
            set_f(&mut e, "Sheet1", r, 1, &format!("=A{}", r + 1));
        }
    }
    // Row hops+1: reads C1 (with dead branch back to A1 to form one SCC)
    set_f(&mut e, "Sheet1", hops + 1, 1, "=IF(TRUE,C1,A1)");
    // Row hops+2: cycle partner of A1
    set_f(&mut e, "Sheet1", hops + 2, 1, "=IF(TRUE,A1+1,A2)");
    e
}

#[test]
fn handback_back_edge_cycles_r1_r2_late_cycle_cold_and_warm() {
    for family in FAMILY_MODES {
        // 1. R1 direct and R1 with external Cell name, Error & Iterate, cold & proven-warm
        for ext_name in [false, true] {
            for policy in [
                CyclePolicy::Error,
                CyclePolicy::Iterate {
                    max_iterations: 4,
                    max_change: 0.001,
                },
            ] {
                let mut ep = build_r1(policy, family, ext_name);
                let mut ef = build_r1(policy, family, ext_name);
                ef.topo_test_hooks.force_frontier = true;
                ef.topo_test_hooks.verify_rollback_oracle = false;
                install_warm_cache_aux(&mut ep);
                install_warm_cache_aux(&mut ef);

                let cells = col_a_cells("Sheet1", 5);
                for phase in ["cold", "warm"] {
                    if phase == "warm" {
                        set_v(&mut ep, "Sheet1", 1, 3, 0.0);
                        set_v(&mut ef, "Sheet1", 1, 3, 0.0);
                        ep.topo_test_hooks.force_frontier = true;
                        ep.evaluate_all().unwrap();
                        ef.evaluate_all().unwrap();
                        ep.topo_test_hooks.force_frontier = false;
                        set_v(&mut ep, "Sheet1", 1, 3, 100.0);
                        set_v(&mut ef, "Sheet1", 1, 3, 100.0);
                        warm_caches_now(&mut ep, &mut ef, 2.0, "R1_warm");
                    }
                    let (_, dp) = ep.evaluate_all_with_delta().unwrap();
                    let (_, df) = ef.evaluate_all_with_delta().unwrap();
                    let rec = ep.last_topo_scc_record().expect("rec");
                    let lbl = format!("R1(family={family},ext={ext_name},{policy:?},{phase})");
                    assert_handback_record(rec, TopoFallbackReason::LiveCycleMidSweep, true, &lbl);
                    if phase == "warm" {
                        assert_warm_handback_cache_hits(rec, true, &lbl);
                    }
                    assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
                    assert_eq!(ep.last_cycle_telemetry().topo_settled_sccs, 0, "{lbl}");
                    assert_publication_parity(
                        &lbl,
                        &capture_publication(&ep, &cells, dp.changed_cells),
                        &capture_publication(&ef, &cells, df.changed_cells),
                    );
                    if matches!(policy, CyclePolicy::Error) && phase == "cold" {
                        assert_eq!(ep.last_cycle_telemetry().settle_passes_total, 4, "{lbl}");
                        assert_eq!(ep.last_cycle_telemetry().circ_cells_stamped, 2, "{lbl}");
                    }
                }
            }
        }

        // 2. R2 capped Iterate (caps 4 and 100), cold & proven-warm
        for max_iter in [4u32, 100u32] {
            let policy = CyclePolicy::Iterate {
                max_iterations: max_iter,
                max_change: 0.001,
            };
            let mut ep = build_r2(policy, family);
            let mut ef = build_r2(policy, family);
            ef.topo_test_hooks.force_frontier = true;
            ef.topo_test_hooks.verify_rollback_oracle = false;
            install_warm_cache_aux(&mut ep);
            install_warm_cache_aux(&mut ef);

            let cells = col_a_cells("Sheet1", 5);
            for phase in ["cold", "warm"] {
                if phase == "warm" {
                    set_v(&mut ep, "Sheet1", 1, 3, 50.0);
                    set_v(&mut ef, "Sheet1", 1, 3, 50.0);
                    ep.topo_test_hooks.force_frontier = true;
                    ep.evaluate_all().unwrap();
                    ef.evaluate_all().unwrap();
                    ep.topo_test_hooks.force_frontier = false;
                    set_v(&mut ep, "Sheet1", 1, 3, 100.0);
                    set_v(&mut ef, "Sheet1", 1, 3, 100.0);
                    warm_caches_now(&mut ep, &mut ef, 2.0, "R2_warm");
                }
                let (_, dp) = ep.evaluate_all_with_delta().unwrap();
                let (_, df) = ef.evaluate_all_with_delta().unwrap();
                let rec = ep.last_topo_scc_record().expect("rec");
                let lbl = format!("R2(family={family},cap={max_iter},{phase})");
                assert_handback_record(rec, TopoFallbackReason::LiveCycleMidSweep, true, &lbl);
                if phase == "warm" {
                    assert_warm_handback_cache_hits(rec, true, &lbl);
                }
                assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
                assert_publication_parity(
                    &lbl,
                    &capture_publication(&ep, &cells, dp.changed_cells),
                    &capture_publication(&ef, &cells, df.changed_cells),
                );
                if max_iter == 4 && phase == "cold" {
                    assert_eq!(num(&ep, "Sheet1", 2, 1), 12.0);
                    assert_eq!(num(&ep, "Sheet1", 3, 1), 22.0);
                    assert_eq!(num(&ep, "Sheet1", 4, 1), 23.0);
                    assert_eq!(ep.last_cycle_telemetry().settle_passes_total, 4);
                }
            }
        }

        // 3. L2829 live-cycle flip (Error & Iterate) and L748 branch_flip_during_settle
        for policy in [
            CyclePolicy::Error,
            CyclePolicy::Iterate {
                max_iterations: 100,
                max_change: 0.001,
            },
        ] {
            let mut ep = mk_engine(policy, family);
            let mut ef = mk_frontier_engine(policy, family);
            for e in [&mut ep, &mut ef] {
                set_f(e, "Sheet1", 1, 1, "=IF(TRUE,A5,A2)");
                set_f(e, "Sheet1", 2, 1, "=IF(A1=100,A4,A1+1)");
                set_f(e, "Sheet1", 3, 1, "=IF(TRUE,A2+10,A4)");
                set_f(e, "Sheet1", 4, 1, "=IF(TRUE,A3*0+50,A5)");
                set_f(e, "Sheet1", 5, 1, "=IF(TRUE,100,A3)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            let lbl = format!("L2829_live(family={family},{policy:?})");
            assert_handback_record(rec, TopoFallbackReason::LiveCycleMidSweep, true, &lbl);
            assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1);
            assert_publication_parity(
                &lbl,
                &capture_publication(&ep, &col_a_cells("Sheet1", 5), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 5), df.changed_cells),
            );
        }
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_f(e, "Sheet1", 1, 1, "=IF(A2=999,A3,7)");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,999,A1)");
                set_f(e, "Sheet1", 3, 1, "=IF(TRUE,A1,8)");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            assert_handback_record(rec, TopoFallbackReason::LiveCycleMidSweep, false, "L748");
            assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1);
            assert_publication_parity(
                "L748",
                &capture_publication(&ep, &col_a_cells("Sheet1", 3), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 3), df.changed_cells),
            );
        }

        // 4. Late k-hop cycle (k = 4) with max_iterations = k+1, k+2, k+5 (cold & proven-warm)
        let k = 4u32;
        for max_iter in [k + 1, k + 2, k + 5] {
            let policy = CyclePolicy::Iterate {
                max_iterations: max_iter,
                max_change: 0.001,
            };
            let mut ep = build_late_k_hop_cycle(policy, family, k);
            let mut ef = build_late_k_hop_cycle(policy, family, k);
            ef.topo_test_hooks.force_frontier = true;
            ef.topo_test_hooks.verify_rollback_oracle = false;
            install_warm_cache_aux(&mut ep);
            install_warm_cache_aux(&mut ef);
            let cells = col_a_cells("Sheet1", k + 2);
            for phase in ["cold", "warm"] {
                if phase == "warm" {
                    set_v(&mut ep, "Sheet1", 1, 3, 1.0);
                    set_v(&mut ef, "Sheet1", 1, 3, 1.0);
                    ep.topo_test_hooks.force_frontier = true;
                    ep.evaluate_all().unwrap();
                    ef.evaluate_all().unwrap();
                    ep.topo_test_hooks.force_frontier = false;
                    set_v(&mut ep, "Sheet1", 1, 3, 100.0);
                    set_v(&mut ef, "Sheet1", 1, 3, 100.0);
                    warm_caches_now(&mut ep, &mut ef, 2.0, "late_k_hop_warm");
                }
                let (_, dp) = ep.evaluate_all_with_delta().unwrap();
                let (_, df) = ef.evaluate_all_with_delta().unwrap();
                let rec = ep.last_topo_scc_record().expect("rec");
                let lbl = format!("late_k_hop(family={family},cap={max_iter},{phase})");
                assert_handback_record(rec, TopoFallbackReason::LiveCycleMidSweep, true, &lbl);
                if phase == "warm" {
                    assert_warm_handback_cache_hits(rec, true, &lbl);
                }
                assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
                assert_publication_parity(
                    &lbl,
                    &capture_publication(&ep, &cells, dp.changed_cells),
                    &capture_publication(&ef, &cells, df.changed_cells),
                );
            }
        }
    }
}

fn build_pr820(policy: CyclePolicy, family: bool, real_cycle: bool) -> Engine<TestWorkbook> {
    let mut e = mk_engine(policy, family);
    install_warm_cache_aux(&mut e);
    set_v(&mut e, "Sheet1", 1, 3, 1.0); // C1 trigger
    set_f(
        &mut e,
        "Sheet1",
        1,
        1,
        &format!("=IF(A5>0,1,0){WARM_AUX_SCC_READ_ZERO}"),
    );
    set_f(
        &mut e,
        "Sheet1",
        2,
        1,
        if real_cycle {
            "=IF(A1>0,IF(A4=2,A3,1),1)"
        } else {
            "=IF(A1>0,IF(A4=1,A3,1),1)"
        },
    );
    set_f(&mut e, "Sheet1", 3, 1, "=A2");
    set_f(&mut e, "Sheet1", 4, 1, "=IF(A5>0,2,1)");
    set_f(&mut e, "Sheet1", 5, 1, "=IF(TRUE,C1,A3)");
    e
}

#[test]
fn handback_pr820_lazy_provisional_reads_cold_warm_and_targeted() {
    for family in FAMILY_MODES {
        for real_cycle in [false, true] {
            for targeted in [false, true] {
                let mut ep = build_pr820(CyclePolicy::Error, family, real_cycle);
                let mut ef = build_pr820(CyclePolicy::Error, family, real_cycle);
                ef.topo_test_hooks.force_frontier = true;
                ef.topo_test_hooks.verify_rollback_oracle = false;
                install_warm_cache_aux(&mut ep);
                install_warm_cache_aux(&mut ef);
                let cells = col_a_cells("Sheet1", 5);
                for phase in ["cold", "warm"] {
                    if phase == "warm" {
                        set_v(&mut ep, "Sheet1", 1, 3, 0.0);
                        set_v(&mut ef, "Sheet1", 1, 3, 0.0);
                        ep.topo_test_hooks.force_frontier = true;
                        ep.evaluate_all().unwrap();
                        ef.evaluate_all().unwrap();
                        ep.topo_test_hooks.force_frontier = false;
                        set_v(&mut ep, "Sheet1", 1, 3, 1.0);
                        set_v(&mut ef, "Sheet1", 1, 3, 1.0);
                        warm_caches_now(&mut ep, &mut ef, 2.0, "pr820_warm");
                    }
                    let (dp, df) = if targeted {
                        ep.evaluate_cell("Sheet1", 2, 1).unwrap();
                        ef.evaluate_cell("Sheet1", 2, 1).unwrap();
                        (Vec::new(), Vec::new())
                    } else {
                        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
                        let (_, df) = ef.evaluate_all_with_delta().unwrap();
                        (dp.changed_cells, df.changed_cells)
                    };
                    let rec = ep.last_topo_scc_record().expect("rec");
                    let lbl = format!(
                        "pr820(family={family},real={real_cycle},targeted={targeted},{phase})"
                    );
                    assert_handback_record(rec, TopoFallbackReason::LiveCycleMidSweep, true, &lbl);
                    if phase == "warm" {
                        assert_warm_handback_cache_hits(rec, true, &lbl);
                    }
                    assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
                    assert_publication_parity(
                        &lbl,
                        &capture_publication(&ep, &cells, dp),
                        &capture_publication(&ef, &cells, df),
                    );
                    if !real_cycle {
                        assert_eq!(num(&ep, "Sheet1", 1, 1), 1.0);
                        assert_eq!(num(&ep, "Sheet1", 2, 1), 1.0);
                        assert_eq!(num(&ep, "Sheet1", 3, 1), 1.0);
                        assert_eq!(num(&ep, "Sheet1", 4, 1), 2.0);
                        assert_eq!(num(&ep, "Sheet1", 5, 1), 1.0);
                        assert_eq!(ep.last_cycle_telemetry().phantom_sccs, 1);
                    } else {
                        assert_eq!(ep.last_cycle_telemetry().circ_cells_stamped, 2);
                    }
                }
            }
        }
    }
}

#[test]
fn handback_array_mid_sweep_multi_and_1x1_cold_and_warm() {
    for family in FAMILY_MODES {
        for single_cell in [false, true] {
            let build = || {
                let mut e = mk_engine(CyclePolicy::Error, family);
                install_warm_cache_aux(&mut e);
                set_v(&mut e, "Sheet1", 1, 3, 10.0); // C1 trigger
                set_v(&mut e, "Sheet1", 1, 4, 1.0);
                set_v(&mut e, "Sheet1", 1, 5, 2.0);
                set_v(&mut e, "Sheet1", 2, 4, 3.0);
                set_v(&mut e, "Sheet1", 2, 5, 4.0);
                set_f(
                    &mut e,
                    "Sheet1",
                    1,
                    1,
                    &format!("=IF(TRUE,A3,A2){WARM_AUX_SCC_READ_ZERO}"),
                );
                set_f(
                    &mut e,
                    "Sheet1",
                    2,
                    1,
                    if single_cell {
                        "=IF(A1=10,MODE.MULT(99,99),1)"
                    } else {
                        "=IFERROR(1/(A1-10),INDEX($D$1:$E$2,0,0))"
                    },
                );
                set_f(&mut e, "Sheet1", 3, 1, "=IF(TRUE,C1,A2)");
                if single_cell {
                    set_f(&mut e, "Sheet1", 1, 2, "=A2#"); // downstream # reader
                }
                install_warm_cache_aux(&mut e);
                e
            };
            let check = if single_cell {
                vec![
                    ("Sheet1", 1, 1),
                    ("Sheet1", 2, 1),
                    ("Sheet1", 3, 1),
                    ("Sheet1", 1, 2),
                ]
            } else {
                col_a_cells("Sheet1", 3)
            };
            for phase in ["cold", "warm"] {
                let mut ep = build();
                let mut ef = build();
                ef.topo_test_hooks.force_frontier = true;
                ef.topo_test_hooks.verify_rollback_oracle = false;
                if phase == "warm" {
                    set_v(&mut ep, "Sheet1", 1, 3, 5.0);
                    set_v(&mut ef, "Sheet1", 1, 3, 5.0);
                    ep.topo_test_hooks.force_frontier = true;
                    ep.evaluate_all().unwrap();
                    ef.evaluate_all().unwrap();
                    ep.topo_test_hooks.force_frontier = false;
                    set_v(&mut ep, "Sheet1", 1, 3, 10.0);
                    set_v(&mut ef, "Sheet1", 1, 3, 10.0);
                    warm_caches_now(&mut ep, &mut ef, 2.0, "array_mid_sweep_warm");
                }
                let (_, dp) = ep.evaluate_all_with_delta().unwrap();
                let (_, df) = ef.evaluate_all_with_delta().unwrap();
                let rec = ep.last_topo_scc_record().expect("rec");
                let lbl = format!("array_mid_sweep(family={family},1x1={single_cell},{phase})");
                assert_handback_record(rec, TopoFallbackReason::ArrayResult, true, &lbl);
                if phase == "warm" {
                    assert_warm_handback_cache_hits(rec, true, &lbl);
                }
                assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
                assert_publication_parity(
                    &lbl,
                    &capture_publication(&ep, &check, dp.changed_cells),
                    &capture_publication(&ef, &check, df.changed_cells),
                );
                if single_cell {
                    assert_eq!(num(&ep, "Sheet1", 1, 2), 99.0);
                    // Subsequent warm edit after 1x1 spill is registered
                    set_v(&mut ep, "Sheet1", 1, 3, 5.0);
                    set_v(&mut ef, "Sheet1", 1, 3, 5.0);
                    let (_, dp2) = ep.evaluate_all_with_delta().unwrap();
                    let (_, df2) = ef.evaluate_all_with_delta().unwrap();
                    assert_publication_parity(
                        &format!("{lbl}_after_edit"),
                        &capture_publication(&ep, &check, dp2.changed_cells),
                        &capture_publication(&ef, &check, df2.changed_cells),
                    );
                }
            }
        }
    }
}

#[test]
fn handback_format_only_mid_sweep_and_format_map_drop_cold_and_warm() {
    for family in FAMILY_MODES {
        let build = || {
            let mut e = mk_engine(CyclePolicy::Error, family);
            install_warm_cache_aux(&mut e);
            set_v(&mut e, "Sheet1", 1, 3, 10.0);
            set_f(
                &mut e,
                "Sheet1",
                1,
                1,
                &format!("=IF(TRUE,A3,A2){WARM_AUX_SCC_READ_ZERO}"),
            );
            set_f(&mut e, "Sheet1", 2, 1, "=IF(A1=10,DATE(2024,1,1),45292)");
            set_f(&mut e, "Sheet1", 3, 1, "=IF(TRUE,C1,A1)");
            e
        };
        let cells = col_a_cells("Sheet1", 3);
        let mut ep = build();
        let mut ef = build();
        ef.topo_test_hooks.force_frontier = true;
        ef.topo_test_hooks.verify_rollback_oracle = false;

        for phase in ["cold", "warm"] {
            if phase == "warm" {
                set_v(&mut ep, "Sheet1", 1, 3, 0.0);
                set_v(&mut ef, "Sheet1", 1, 3, 0.0);
                ep.topo_test_hooks.force_frontier = true;
                ep.evaluate_all().unwrap();
                ef.evaluate_all().unwrap();
                ep.topo_test_hooks.force_frontier = false;
                set_v(&mut ep, "Sheet1", 1, 3, 10.0);
                set_v(&mut ef, "Sheet1", 1, 3, 10.0);
                warm_caches_now(&mut ep, &mut ef, 2.0, "format_only_warm");
            }
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            let lbl = format!("format_only_mid_sweep(family={family},{phase})");
            assert_handback_record(rec, TopoFallbackReason::FormatOnlyChange, true, &lbl);
            if phase == "warm" {
                assert_warm_handback_cache_hits(rec, true, &lbl);
            }
            assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
            assert_publication_parity(
                &lbl,
                &capture_publication(&ep, &cells, dp.changed_cells),
                &capture_publication(&ef, &cells, df.changed_cells),
            );
        }

        // Dedicated format-map allocation/drop check: after Pass 1 the chunk has NO format_points map;
        // the sweep sets DATE format on A2 (allocating format_points) and hands back on A2;
        // the independent oracle asserts `format_map_allocated == false` after undo!
        let mut em = mk_engine(CyclePolicy::Error, family);
        set_v(&mut em, "Sheet1", 1, 3, 10.0);
        set_f(&mut em, "Sheet1", 1, 1, "=IF(TRUE,A3,A2)");
        set_f(&mut em, "Sheet1", 2, 1, "=IF(A1=10,DATE(2024,1,1),45292)");
        set_f(&mut em, "Sheet1", 3, 1, "=IF(TRUE,C1,A1)");
        em.evaluate_all().unwrap();
        let rec = em.last_topo_scc_record().expect("rec");
        assert_handback_record(
            rec,
            TopoFallbackReason::FormatOnlyChange,
            true,
            "fmt_map_drop",
        );
    }
}

#[test]
fn handback_fault_injection_missing_point_no_insert_and_exact_undo() {
    for family in FAMILY_MODES {
        let mut ep = build_chain_scc(CyclePolicy::Error, family, 6);
        let mut ef = build_chain_scc(CyclePolicy::Error, family, 6);
        ef.topo_test_hooks.force_frontier = true;
        ef.topo_test_hooks.verify_rollback_oracle = false;

        // Remove the 3rd sweep write's point (after 2 earlier sweep writes committed!)
        // right before `replace_point` executes.
        ep.topo_test_hooks.inject_missing_point_before_write_idx = Some(2);
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        let rec = ep.last_topo_scc_record().expect("rec");
        let lbl = format!("missing_point_fault(family={family})");
        assert_handback_record(rec, TopoFallbackReason::OverlayPointMissing, true, &lbl);
        assert_eq!(
            rec.committed_writes_undone, 2,
            "{lbl}: 2 earlier committed writes must be undone"
        );
        assert_eq!(
            rec.evaluated_entries_undone, 3,
            "{lbl}: 3rd member's evaluated state must also be undone"
        );
        assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
        assert_publication_parity(
            &lbl,
            &capture_publication(&ep, &col_a_cells("Sheet1", 6), dp.changed_cells),
            &capture_publication(&ef, &col_a_cells("Sheet1", 6), df.changed_cells),
        );
    }
}

#[test]
fn handback_fault_injection_refused_undo_write_poisons_engine() {
    let mut e = build_chain_scc(CyclePolicy::Error, false, 6);
    e.topo_test_hooks.force_handback_after = Some(3);
    e.topo_test_hooks.inject_refuse_undo_write_idx = Some(1);

    // The hook only removes the entry's overlay point; the refusal and the
    // panic come from the real undo branch (`replace_point` → `NotReplaceable`).
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = e.evaluate_all();
    }));
    let payload = unwind.expect_err("refused undo write must raise an internal invariant failure");
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("<non-string panic payload>");
    assert_eq!(
        message,
        "internal invariant failure: refused undo write during SCC topological sweep rollback",
        "the panic must come from the real refused-undo branch"
    );
    assert!(
        e.is_poisoned(),
        "UnwindPoisonGuard must poison the engine when undo fails"
    );
    // Today's frontier loop must NOT have completed and published settled values (A1 == 15)
    assert_ne!(
        e.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(15.0)),
        "frontier loop must never resume after an unrestorable undo failure"
    );
    // Subsequent calls return the typed EnginePoisoned error
    let err = e.evaluate_all().unwrap_err();
    assert_eq!(err.extra(), &ExcelErrorExtra::EnginePoisoned);
}

#[test]
fn handback_fault_injection_fold_with_replaceable_points_poisons_and_never_resumes_frontier() {
    // Helper: 6-cell phantom SCC at A1:A6 (rows 0..6), with a dense non-member computed
    // fragment covering rows 20..84 (outside the members!) and 31 non-member shadowed points
    // at rows 20..51 (`shadowed == 31 == threshold(32) - 1`). Pass 1 writes A1:A6 outside the
    // fragment, so `fold_due()` remains false and the gate admits the group. Injecting ONE
    // more shadowed non-member point at row 51 during the sweep forces a REAL fold
    // (`fold_count: 0 -> 1`) that rewrites the fragment while leaving ALL logged member
    // points (rows 0..6) present and replaceable by `replace_point`.
    let build_with_non_member_fragment = || {
        let mut e = build_chain_scc(CyclePolicy::Error, false, 6);
        e.debug_install_computed_dense_fragment(
            "Sheet1",
            0,
            20,
            (0..64)
                .map(|i| OverlayValue::Number((i + 1000) as f64))
                .collect(),
        );
        for row0 in 20..51 {
            e.debug_set_computed_overlay_scalar("Sheet1", row0, 0, OverlayValue::Number(77.0));
        }
        assert_eq!(e.debug_chunk_fold_count("Sheet1", 0, 0), Some(0));
        e
    };

    // 1. Real fold with replaceable member points reaching the release end check:
    //    MUST poison the engine and NEVER hand back or resume the frontier.
    {
        let mut e = build_with_non_member_fragment();
        e.topo_test_hooks.inject_fold_non_member_after_write = Some((1, 51));
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = e.evaluate_all();
        }));
        assert!(
            unwind.is_err(),
            "detected fold at release end check must panic/poison rather than hand back"
        );
        assert!(e.is_poisoned(), "engine must be poisoned on detected fold");
        assert_eq!(
            e.debug_chunk_fold_count("Sheet1", 0, 0),
            Some(1),
            "injected non-member write must have triggered a real fold"
        );
        for row0 in 0..6 {
            assert_eq!(
                e.debug_chunk_has_point("Sheet1", row0, 0),
                Some(true),
                "logged member point at row0={row0} remained replaceable despite fold"
            );
        }
        assert_eq!(
            e.last_cycle_telemetry().settle_fallbacks,
            0,
            "frontier must never resume after fold mismatch"
        );
        let err = e.evaluate_all().unwrap_err();
        assert_eq!(err.extra(), &ExcelErrorExtra::EnginePoisoned);
    }

    // 2. Real fold with replaceable member points on an EARLY hand-back exit (ForcedHandback):
    //    MUST poison at the pre-undo hand-back guard and NEVER resume the frontier.
    {
        let mut e = build_with_non_member_fragment();
        e.topo_test_hooks.force_handback_after = Some(2);
        e.topo_test_hooks.inject_fold_non_member_after_write = Some((0, 51));
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = e.evaluate_all();
        }));
        assert!(
            unwind.is_err(),
            "detected fold on early hand-back exit must panic/poison"
        );
        assert!(
            e.is_poisoned(),
            "engine must be poisoned on early hand-back fold"
        );
        assert_eq!(e.debug_chunk_fold_count("Sheet1", 0, 0), Some(1));
        for row0 in 0..6 {
            assert_eq!(
                e.debug_chunk_has_point("Sheet1", row0, 0),
                Some(true),
                "logged member point at row0={row0} remained replaceable despite early fold"
            );
        }
        // Frontier must NOT have resumed and published settled A1 == 15.0
        assert_ne!(
            e.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Number(15.0)),
            "frontier loop must not resume after fold mismatch"
        );
        assert_eq!(e.last_cycle_telemetry().settle_fallbacks, 0);
        let err = e.evaluate_all().unwrap_err();
        assert_eq!(err.extra(), &ExcelErrorExtra::EnginePoisoned);
    }

    // 3. Decreased fold counter (`fold_count_before == 1` -> `0`) on an early hand-back exit:
    //    exact equality fails and poisons rather than reading as "no increase".
    {
        let mut e = build_with_non_member_fragment();
        // Trigger one fold BEFORE pass 1 so `fold_count_before == 1` at the gate.
        e.debug_set_computed_overlay_scalar("Sheet1", 51, 0, OverlayValue::Number(88.0));
        assert_eq!(e.debug_chunk_fold_count("Sheet1", 0, 0), Some(1));
        e.topo_test_hooks.force_handback_after = Some(2);
        e.topo_test_hooks.inject_decrease_fold_count_before_handback = true;
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = e.evaluate_all();
        }));
        assert!(
            unwind.is_err(),
            "decreased fold counter on hand-back exit must poison"
        );
        assert!(e.is_poisoned());
        assert_ne!(
            e.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Number(15.0))
        );
        let err = e.evaluate_all().unwrap_err();
        assert_eq!(err.extra(), &ExcelErrorExtra::EnginePoisoned);
    }

    // 4. Missing touched chunk on an early hand-back exit:
    //    missing chunk is a mismatch (not 0 folds) and poisons rather than resuming.
    {
        let mut e = build_with_non_member_fragment();
        e.topo_test_hooks.force_handback_after = Some(2);
        e.topo_test_hooks
            .inject_remove_touched_chunk_before_handback = true;
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = e.evaluate_all();
        }));
        assert!(
            unwind.is_err(),
            "missing touched chunk on hand-back exit must poison"
        );
        assert!(e.is_poisoned());
        assert_eq!(e.last_cycle_telemetry().settle_fallbacks, 0);
        let err = e.evaluate_all().unwrap_err();
        assert_eq!(err.extra(), &ExcelErrorExtra::EnginePoisoned);
    }

    // 5. Contrast: plain remaining staleness with intact chunks and unchanged fold_count
    //    continues to roll back cleanly, match the raw oracle, and resume the frontier.
    {
        let mut e = build_with_non_member_fragment();
        e.topo_test_hooks.verify_rollback_oracle = true;
        e.topo_test_hooks.inject_real_staleness_before_end_check = true;
        e.evaluate_all().unwrap();
        assert!(
            !e.is_poisoned(),
            "plain remaining staleness must not poison"
        );
        let rec = e.last_topo_scc_record().expect("rec");
        assert_handback_record(
            rec,
            TopoFallbackReason::EndCheckFailed,
            true,
            "plain_staleness_contrast",
        );
        assert!(rec.stale_remaining > 0);
        assert_eq!(rec.folds_during_sweep, 0);
        assert_eq!(e.last_cycle_telemetry().settle_fallbacks, 1);
        assert_eq!(num(&e, "Sheet1", 1, 1), 15.0);
    }
}

fn build_acyclic_flip_scc(family: bool) -> Engine<TestWorkbook> {
    let mut e = mk_engine(CyclePolicy::Error, family);
    set_v(&mut e, "Sheet1", 1, 3, 10.0);
    set_f(&mut e, "Sheet1", 1, 1, "=IF(TRUE,A5,A2)");
    set_f(&mut e, "Sheet1", 2, 1, "=IF(A1=10,A4,A3)");
    set_f(&mut e, "Sheet1", 3, 1, "=IF(TRUE,1,A2)");
    set_f(&mut e, "Sheet1", 4, 1, "=IF(TRUE,A1+5,A2)");
    set_f(&mut e, "Sheet1", 5, 1, "=IF(TRUE,C1,A4)");
    e
}

#[test]
fn handback_all_budgets_exact_stopping_points_cold_and_warm() {
    // Measure uncapped sweep visits for 6-cell chain (n=6, E=5 from pass-1 edges_buf, touched_chunks=1):
    //   setup (single-pass timestamp seeding; E_1 is O(1) from pass-1 edges_buf) = n = 6
    //   rank_build = 6
    //   for each of 6 members: 1 (visit) + out_edges.len() (staleness) + if stale: out_edges.len() (rank)
    //   final_end_check (staleness + touched chunks) = n + E + touched_chunks = 6 + 5 + 1 = 12
    let chain_uncapped = {
        let mut e = build_chain_scc(CyclePolicy::Error, false, 6);
        e.evaluate_all().unwrap();
        let rec = e.last_topo_scc_record().expect("rec").clone();
        assert!(rec.sweep_succeeded, "chain must sweep cleanly: {rec:?}");
        assert_eq!(rec.sweep_evals, 5);
        rec
    };

    // Measure visits for acyclic_flip_scc (n=5):
    // Find exact visit budget right before the Tarjan n+E charge by running with sweep_cap = 1
    // (or measuring uncapped visits vs pre-Tarjan visits).
    let flip_uncapped = {
        let mut e = build_acyclic_flip_scc(false);
        e.evaluate_all().unwrap();
        let rec = e.last_topo_scc_record().expect("rec").clone();
        assert!(
            rec.sweep_succeeded,
            "acyclic_flip must sweep cleanly: {rec:?}"
        );
        assert_eq!(rec.reclassifications, 1, "expected 1 reclass: {rec:?}");
        rec
    };
    let flip_cap1_visits = {
        let mut e = build_acyclic_flip_scc(false);
        e.topo_test_hooks.sweep_cap_override = Some(1);
        e.evaluate_all().unwrap();
        let rec = e.last_topo_scc_record().expect("rec").clone();
        assert_eq!(rec.fallback_reason, Some(TopoFallbackReason::SweepCap));
        assert_eq!(
            rec.reclassifications, 1,
            "sweep_cap=1 ran Tarjan once before refusing sweep 2"
        );
        rec.sweep_visits
    };

    struct BudgetCase {
        name: &'static str,
        acyclic_flip: bool,
        expected_reason: TopoFallbackReason,
        expect_committed: bool,
        eval_cap: Option<usize>,
        visit_cap: Option<usize>,
        undo_cap: Option<usize>,
        sweep_cap: Option<usize>,
    }

    // For 6-cell chain: final end-check scan charges n + E + touched_chunks = 6 + 5 + 1 = 12 visits.
    // Just before final end-check scan: chain_uncapped.sweep_visits - 12.
    // Just before last member's rank scan (1 edge): chain_uncapped.sweep_visits - 13.
    let before_end_scan = chain_uncapped.sweep_visits - 12;
    // For acyclic flip (n=5, E_after_flip=4 -> Tarjan charges 5+4=9 visits):
    // flip_cap1_visits includes that Tarjan charge of 9, so cap = flip_cap1_visits - 1
    // reaches the back-edge AND fails right at the pre-Tarjan charge!
    let pre_tarjan_cap = flip_cap1_visits - 1;

    let cases = vec![
        BudgetCase {
            name: "eval_budget",
            acyclic_flip: false,
            expected_reason: TopoFallbackReason::EvalBudget,
            expect_committed: true,
            eval_cap: Some(2),
            visit_cap: None,
            undo_cap: None,
            sweep_cap: None,
        },
        BudgetCase {
            name: "undo_budget",
            acyclic_flip: false,
            expected_reason: TopoFallbackReason::UndoBudget,
            expect_committed: true,
            eval_cap: None,
            visit_cap: None,
            undo_cap: Some(200),
            sweep_cap: None,
        },
        BudgetCase {
            name: "sweep_cap",
            acyclic_flip: true,
            expected_reason: TopoFallbackReason::SweepCap,
            expect_committed: true,
            eval_cap: None,
            visit_cap: None,
            undo_cap: None,
            sweep_cap: Some(1),
        },
        BudgetCase {
            name: "visit_budget_setup",
            acyclic_flip: false,
            expected_reason: TopoFallbackReason::VisitBudget,
            expect_committed: false,
            eval_cap: None,
            visit_cap: Some(5), // < n=6: stops before any setup scan runs!
            undo_cap: None,
            sweep_cap: None,
        },
        BudgetCase {
            name: "visit_budget_rank_build",
            acyclic_flip: false,
            expected_reason: TopoFallbackReason::VisitBudget,
            expect_committed: false,
            eval_cap: None,
            visit_cap: Some(11), // >= setup(6), < setup(6)+rank_build(6)=12: stops before rank build!
            undo_cap: None,
            sweep_cap: None,
        },
        BudgetCase {
            name: "visit_budget_staleness_scan",
            acyclic_flip: false,
            expected_reason: TopoFallbackReason::VisitBudget,
            expect_committed: true,
            eval_cap: None,
            // setup(6) + rank_build(6) + A6 scan(1) + A5 scan(2) + A5 raw edge(1)
            // + A5 rank check(1) = 17: stops at A4's staleness scan after 1 eval.
            visit_cap: Some(17),
            undo_cap: None,
            sweep_cap: None,
        },
        BudgetCase {
            name: "visit_budget_final_rank_scan",
            acyclic_flip: false,
            expected_reason: TopoFallbackReason::VisitBudget,
            expect_committed: true,
            eval_cap: None,
            visit_cap: Some(before_end_scan - 1), // all 5 evals ran, stops at last rank check!
            undo_cap: None,
            sweep_cap: None,
        },
        BudgetCase {
            name: "visit_budget_final_release_staleness_scan",
            acyclic_flip: false,
            expected_reason: TopoFallbackReason::VisitBudget,
            expect_committed: true,
            eval_cap: None,
            visit_cap: Some(chain_uncapped.sweep_visits - 1), // all evals+rank checks done, stops at end-check scan!
            undo_cap: None,
            sweep_cap: None,
        },
        BudgetCase {
            name: "visit_budget_pre_tarjan",
            acyclic_flip: true,
            expected_reason: TopoFallbackReason::VisitBudget,
            expect_committed: true,
            eval_cap: None,
            visit_cap: Some(pre_tarjan_cap), // reaches back-edge, Tarjan pre-charge refuses, reclass == 0!
            undo_cap: None,
            sweep_cap: None,
        },
    ];

    for c in cases {
        let rows = if c.acyclic_flip { 5 } else { 6 };
        let cells = col_a_cells("Sheet1", rows);
        let mut ep = if c.acyclic_flip {
            build_acyclic_flip_scc(false)
        } else {
            build_chain_scc(CyclePolicy::Error, false, 6)
        };
        let mut ef = if c.acyclic_flip {
            build_acyclic_flip_scc(false)
        } else {
            build_chain_scc(CyclePolicy::Error, false, 6)
        };
        ef.topo_test_hooks.force_frontier = true;
        ef.topo_test_hooks.verify_rollback_oracle = false;
        install_warm_cache_aux(&mut ep);
        install_warm_cache_aux(&mut ef);
        for e in [&mut ep, &mut ef] {
            if c.acyclic_flip {
                set_f(
                    e,
                    "Sheet1",
                    1,
                    1,
                    &format!("=IF(TRUE,A5,A2){WARM_AUX_SCC_READ_ZERO}"),
                );
            } else {
                set_f(e, "Sheet1", 5, 1, &format!("=A6+1{WARM_AUX_SCC_READ_ZERO}"));
            }
        }

        for phase in ["cold", "warm"] {
            if phase == "warm" {
                set_v(&mut ep, "Sheet1", 1, 3, 2.0);
                set_v(&mut ef, "Sheet1", 1, 3, 2.0);
                ep.topo_test_hooks.force_frontier = true;
                ep.evaluate_all().unwrap();
                ef.evaluate_all().unwrap();
                ep.topo_test_hooks.force_frontier = false;
                set_v(&mut ep, "Sheet1", 1, 3, 10.0);
                set_v(&mut ef, "Sheet1", 1, 3, 10.0);
                warm_caches_now(&mut ep, &mut ef, 2.0, c.name);
            }
            ep.topo_test_hooks.eval_budget_override = c.eval_cap;
            ep.topo_test_hooks.visit_budget_override = c.visit_cap;
            ep.topo_test_hooks.undo_budget_override = c.undo_cap;
            ep.topo_test_hooks.sweep_cap_override = c.sweep_cap;

            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            let lbl = format!("{}({phase})", c.name);
            assert_handback_record(rec, c.expected_reason, c.expect_committed, &lbl);
            if phase == "warm" {
                assert_warm_handback_cache_hits(rec, rec.sweep_evals > 0, &lbl);
            }
            assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
            assert_publication_parity(
                &lbl,
                &capture_publication(&ep, &cells, dp.changed_cells),
                &capture_publication(&ef, &cells, df.changed_cells),
            );
            match c.name {
                "eval_budget" => assert_eq!(rec.sweep_evals, 2, "{lbl}"),
                "undo_budget" => assert!(rec.peak_undo_bytes <= 200, "{lbl}: {rec:?}"),
                "sweep_cap" => assert_eq!(rec.sweeps, 1, "{lbl}"),
                "visit_budget_setup" => {
                    assert!(
                        !rec.setup_scan_ran,
                        "{lbl}: pre-charged setup rejected so no setup scan may have run"
                    );
                    assert_eq!(rec.sweep_evals, 0, "{lbl}: must stop before any eval");
                    assert_eq!(rec.sweeps, 0, "{lbl}: must stop before any sweep");
                    assert_eq!(rec.sweep_visits, 0, "{lbl}: pre-charged setup rejected");
                }
                "visit_budget_rank_build" => {
                    assert!(
                        rec.setup_scan_ran,
                        "{lbl}: setup scan ran and must be charged before rank build refusal"
                    );
                    assert_eq!(rec.sweep_evals, 0, "{lbl}: must stop before any eval");
                    assert_eq!(rec.sweeps, 0, "{lbl}: must stop before any sweep");
                    assert_eq!(
                        rec.sweep_visits, 6,
                        "{lbl}: setup(n=6) charged, pre-charged rank build rejected"
                    );
                }
                "visit_budget_final_rank_scan" => {
                    assert_eq!(
                        rec.sweep_evals, 5,
                        "{lbl}: all 5 evals ran before final rank scan"
                    );
                    assert!(rec.sweep_visits < before_end_scan, "{lbl}");
                }
                "visit_budget_final_release_staleness_scan" => {
                    assert_eq!(
                        rec.sweep_evals, 5,
                        "{lbl}: all 5 evals ran before end check scan"
                    );
                    assert_eq!(
                        rec.sweep_visits, before_end_scan,
                        "{lbl}: stopped exactly before end check scan"
                    );
                }
                "visit_budget_pre_tarjan" => {
                    assert_eq!(rec.reclassifications, 0, "{lbl}: Tarjan must NOT run");
                    assert!(
                        rec.sweep_evals >= 2,
                        "{lbl}: must have reached the back-edge member"
                    );
                    assert!(rec.sweep_visits <= pre_tarjan_cap, "{lbl}");
                }
                _ => {}
            }
        }
    }
    assert!(flip_uncapped.sweep_visits > flip_cap1_visits);
}

/// Chain `A1..A8` (`A_r = A_{r+1}+1`, `A8 = IF(TRUE,C1,A1+B1)`) plus `B1`, whose
/// branch reads `A2:A8` `reads` times once `A1 > 15`. Pass 1 sees `A1 = 1`, so
/// its graph is sparse (9 members, 8 edges); the branch opens only during the
/// sweep, after `A1` settles to 17, and its reads all target members earlier
/// in the topological order (no back edge, so no reclassification).
fn build_duplicate_read_scc(family: bool, reads: usize) -> Engine<TestWorkbook> {
    let mut e = mk_engine(CyclePolicy::Error, family);
    set_v(&mut e, "Sheet1", 1, 3, 10.0);
    for r in 1..8 {
        set_f(&mut e, "Sheet1", r, 1, &format!("=A{}+1", r + 1));
    }
    set_f(&mut e, "Sheet1", 8, 1, "=IF(TRUE,C1,A1+B1)");
    let sums = vec!["SUM(A2:A8)"; reads].join("+");
    set_f(
        &mut e,
        "Sheet1",
        1,
        2,
        &format!("=IF(A1>15,({sums})/{reads},0)"),
    );
    e
}

#[test]
fn handback_raw_duplicate_reads_charged_against_visit_budget() {
    for family in FAMILY_MODES {
        let mut cells = col_a_cells("Sheet1", 8);
        cells.push(("Sheet1", 1, 2));

        // Control: a few duplicate reads stay within the budget and settle.
        {
            let mut e = build_duplicate_read_scc(family, 2);
            e.evaluate_all().unwrap();
            let rec = e.last_topo_scc_record().expect("rec");
            assert!(rec.sweep_succeeded, "control(family={family}): {rec:?}");
            assert_eq!(rec.pass1_edges, 8, "control(family={family}): {rec:?}");
            assert_eq!(num(&e, "Sheet1", 1, 1), 17.0);
            assert_eq!(num(&e, "Sheet1", 1, 2), 91.0, "SUM(A2:A8) = 10+11+..+16");
        }

        // 80 reads of 7 members (560 raw records) exceed the visit budget
        // of 32 * (9 + 8) = 544 before deduplication: hand back.
        let label = format!("duplicate_reads(family={family})");
        let mut ep = build_duplicate_read_scc(family, 80);
        let mut ef = build_duplicate_read_scc(family, 80);
        ef.topo_test_hooks.force_frontier = true;
        ef.topo_test_hooks.verify_rollback_oracle = false;
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        let rec = ep.last_topo_scc_record().expect("rec");
        assert_handback_record(rec, TopoFallbackReason::VisitBudget, true, &label);
        assert_eq!(rec.pass1_edges, 8, "{label}: {rec:?}");
        assert!(
            rec.sweep_visits <= 32 * (9 + 8),
            "{label}: charged visits must stay within the budget: {rec:?}"
        );
        assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{label}");
        assert_publication_parity(
            &label,
            &capture_publication(&ep, &cells, dp.changed_cells),
            &capture_publication(&ef, &cells, df.changed_cells),
        );
        assert_eq!(num(&ep, "Sheet1", 1, 2), 91.0, "{label}: frontier result");
    }
}

#[test]
fn handback_failed_end_check_real_staleness_cold_and_warm() {
    for family in FAMILY_MODES {
        let mut ep = build_chain_scc(CyclePolicy::Error, family, 6);
        let mut ef = build_chain_scc(CyclePolicy::Error, family, 6);
        ef.topo_test_hooks.force_frontier = true;
        ef.topo_test_hooks.verify_rollback_oracle = false;
        install_warm_cache_aux(&mut ep);
        install_warm_cache_aux(&mut ef);
        for e in [&mut ep, &mut ef] {
            set_f(e, "Sheet1", 5, 1, &format!("=A6+1{WARM_AUX_SCC_READ_ZERO}"));
        }
        let cells = col_a_cells("Sheet1", 6);

        for phase in ["cold", "warm"] {
            if phase == "warm" {
                set_v(&mut ep, "Sheet1", 1, 3, 2.0);
                set_v(&mut ef, "Sheet1", 1, 3, 2.0);
                ep.topo_test_hooks.force_frontier = true;
                ep.evaluate_all().unwrap();
                ef.evaluate_all().unwrap();
                ep.topo_test_hooks.force_frontier = false;
                set_v(&mut ep, "Sheet1", 1, 3, 10.0);
                set_v(&mut ef, "Sheet1", 1, 3, 10.0);
                warm_caches_now(&mut ep, &mut ef, 2.0, "real_staleness_warm");
            }
            ep.topo_test_hooks.inject_real_staleness_before_end_check = true;
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            let lbl = format!("real_staleness(family={family},{phase})");
            assert_handback_record(rec, TopoFallbackReason::EndCheckFailed, true, &lbl);
            if phase == "warm" {
                assert_warm_handback_cache_hits(rec, true, &lbl);
            }
            assert!(
                rec.stale_remaining > 0,
                "{lbl}: final release staleness scan must detect genuine stale member: {rec:?}"
            );
            assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
            assert_publication_parity(
                &lbl,
                &capture_publication(&ep, &cells, dp.changed_cells),
                &capture_publication(&ef, &cells, df.changed_cells),
            );
        }
    }
}

#[test]
fn handback_forced_after_k_small_and_large_on_wide_chain_cold_and_warm() {
    let periods = 16u32;
    let cells = wide_chain_cells(periods);
    for k in [5usize, 80usize] {
        let mut ep = mk_engine(CyclePolicy::Error, false);
        let mut ef = mk_frontier_engine(CyclePolicy::Error, false);
        populate_wide_chain(&mut ep, periods, true);
        populate_wide_chain(&mut ef, periods, true);
        install_warm_cache_aux(&mut ep);
        install_warm_cache_aux(&mut ef);

        for phase in ["cold", "warm"] {
            if phase == "warm" {
                set_v(&mut ep, "Sheet1", 1, periods + 2, 3.0);
                set_v(&mut ef, "Sheet1", 1, periods + 2, 3.0);
                ep.topo_test_hooks.force_frontier = true;
                ep.topo_test_hooks.force_handback_after = None;
                ep.evaluate_all().unwrap();
                ef.evaluate_all().unwrap();
                ep.topo_test_hooks.force_frontier = false;
                set_v(&mut ep, "Sheet1", 1, periods + 2, 9.0);
                set_v(&mut ef, "Sheet1", 1, periods + 2, 9.0);
                warm_caches_now(&mut ep, &mut ef, 2.0, "forced_k_wide");
            }
            ep.topo_test_hooks.force_handback_after = Some(k);
            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            let lbl = format!("forced_handback(k={k},{phase})");
            assert_handback_record(rec, TopoFallbackReason::ForcedHandback, true, &lbl);
            if phase == "warm" {
                assert_warm_handback_cache_hits(rec, true, &lbl);
            }
            assert_eq!(rec.sweep_evals, k, "{lbl}: must stop at exact k");
            assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 1, "{lbl}");
            assert_publication_parity(
                &lbl,
                &capture_publication(&ep, &cells, dp.changed_cells),
                &capture_publication(&ef, &cells, df.changed_cells),
            );
        }
    }
}

#[test]
fn handback_fold_threshold_one_below_never_folds_and_preserves_fragment() {
    // Warm chunk: dense computed fragment covering rows 0..64 (members at rows 0..5,
    // non-member cells at rows 10..64). Shadow 26 non-member offsets (rows 30..56) so
    // after Pass 1 writes the 5 members (rows 0..5), shadowed == 31 == threshold(32) - 1!
    // Sweep re-runs members via replace_point and hands back; fold_count stays 0 and
    // the raw oracle verifies exact fragment encoding and non-member offset!
    let setup = |force_frontier: bool| {
        let mut e = mk_engine(CyclePolicy::Error, false);
        e.topo_test_hooks.force_frontier = force_frontier;
        e.topo_test_hooks.verify_rollback_oracle = !force_frontier;
        if !force_frontier {
            e.topo_test_hooks.force_handback_after = Some(3);
        }
        set_v(&mut e, "Sheet1", 1, 3, 10.0);
        for r in 1..5 {
            set_f(&mut e, "Sheet1", r, 1, &format!("=A{}+1", r + 1));
        }
        set_f(&mut e, "Sheet1", 5, 1, "=IF(TRUE,C1,A1)");
        e.debug_install_computed_dense_fragment(
            "Sheet1",
            0,
            0,
            (0..64)
                .map(|i| OverlayValue::Number((i + 1000) as f64))
                .collect(),
        );
        // 26 non-member shadowed points + 5 member points in Pass 1 = 31 (threshold - 1)
        for row0 in 30..56 {
            e.debug_set_computed_overlay_scalar("Sheet1", row0, 0, OverlayValue::Number(77.0));
        }
        e
    };
    let mut ep = setup(false);
    let mut ef = setup(true);
    let (_, dp) = ep.evaluate_all_with_delta().unwrap();
    let (_, df) = ef.evaluate_all_with_delta().unwrap();
    let rec = ep.last_topo_scc_record().expect("rec");
    assert_handback_record(
        rec,
        TopoFallbackReason::ForcedHandback,
        true,
        "fold_threshold",
    );
    assert_eq!(rec.folds_during_sweep, 0);
    assert_eq!(rec.folds_during_undo, 0);
    assert_eq!(ep.debug_chunk_fold_count("Sheet1", 0, 0), Some(0));
    // Verify non-member cell inside fragment (row 15, col 0 -> Excel row 16, col 1) is intact
    assert_eq!(
        ep.get_stored_cell_value("Sheet1", 16, 1),
        Some(LiteralValue::Number(1015.0))
    );
    assert_publication_parity(
        "fold_threshold",
        &capture_publication(&ep, &col_a_cells("Sheet1", 5), dp.changed_cells),
        &capture_publication(&ef, &col_a_cells("Sheet1", 5), df.changed_cells),
    );
}

#[test]
fn handback_fold_counter_isolated_across_engines() {
    // During the sweep of engine 1, trigger a real overlay fold inside a SECOND independent Engine.
    // Engine 1's per-overlay fold counter must NOT move, so engine 1's sweep succeeds cleanly!
    let other_folded = Arc::new(AtomicBool::new(false));
    let other_folded_hook = Arc::clone(&other_folded);

    let mut e1 = build_chain_scc(CyclePolicy::Error, false, 6);
    e1.topo_test_hooks.on_after_member_commit = Some(Arc::new(move |commit_idx: usize| {
        if commit_idx == 1 {
            let mut e2 = mk_engine(CyclePolicy::Error, false);
            e2.debug_install_computed_dense_fragment(
                "Sheet1",
                0,
                0,
                (0..64).map(|i| OverlayValue::Number(i as f64)).collect(),
            );
            for row0 in 0..32 {
                e2.debug_set_computed_overlay_scalar("Sheet1", row0, 0, OverlayValue::Number(5.0));
            }
            assert_eq!(e2.debug_chunk_fold_count("Sheet1", 0, 0), Some(1));
            other_folded_hook.store(true, Ordering::SeqCst);
        }
    }));

    e1.evaluate_all().unwrap();
    assert!(
        other_folded.load(Ordering::SeqCst),
        "other engine must have folded during e1's sweep"
    );
    let rec = e1.last_topo_scc_record().expect("rec");
    assert!(
        rec.sweep_succeeded && rec.folds_during_sweep == 0,
        "other engine's fold must not trip this engine's per-overlay fold check: {rec:?}"
    );
    assert_eq!(e1.last_cycle_telemetry().topo_settled_sccs, 1);
    assert_eq!(e1.last_cycle_telemetry().settle_fallbacks, 0);
}

#[test]
fn handback_undo_completeness_derived_format_growing_value_error_meta_and_attestation() {
    let rich_err = ExcelError::new(ExcelErrorKind::Div)
        .with_message("seeded div metadata")
        .with_location(3, 4)
        .with_origin(Some("Sheet1".to_string()), 3, 4)
        .with_extra(ExcelErrorExtra::Spill {
            expected_rows: 2,
            expected_cols: 3,
        });
    // Positive control: RawLiteralValue::Error preserves message, context, and extra metadata.
    assert_ne!(
        RawLiteralValue::from_literal(&LiteralValue::Error(rich_err.clone())),
        RawLiteralValue::from_literal(&LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)))
    );

    for family in FAMILY_MODES {
        for graph_value_cache in [false, true] {
            let build = |force_frontier: bool| {
                let mut e = mk_engine(CyclePolicy::Error, family);
                e.graph.debug_set_value_cache_enabled(graph_value_cache);
                e.topo_test_hooks.force_frontier = force_frontier;
                e.topo_test_hooks.verify_rollback_oracle = !force_frontier;
                set_v(&mut e, "Sheet1", 1, 3, 0.0); // C1 starts 0 for initial Ready sync
                // A1: derived DATE format that changes value and keeps derived DATE format
                set_f(&mut e, "Sheet1", 1, 1, "=DATE(2024,1,1+LEN(A2))");
                // A2: value grows in size (small number 1 in Pass 1 -> 144-byte text when A3 settles)
                set_f(
                    &mut e,
                    "Sheet1",
                    2,
                    1,
                    "=IF(IFERROR(A3,0)=10,REPT(\"long-growth-\",12),1)",
                );
                // A3: Pass 1 produces #DIV/0! (enriched with non-default context/extra before
                // sweep via test hook); sweep replaces it with Number(10.0)
                set_f(&mut e, "Sheet1", 3, 1, "=IF(A4=0,1/0,A4)");
                // A4: chain to A5
                set_f(&mut e, "Sheet1", 4, 1, "=A5");
                // A5: seed with dead edge back to A1
                set_f(&mut e, "Sheet1", 5, 1, "=IF(TRUE,C1,A1)");
                e
            };
            let mut ep = build(false);
            let mut ef = build(true);

            // Run an initial frontier pass so the authority host is `HostState::Ready`, then
            // re-dirty the SCC and seed a REAL pre-pass attestation on A2 (disjoint from A3's
            // rich-error injection so the injection hook cannot itself satisfy attestation
            // withdrawal; A2 is evaluated in Pass 1 and rewritten by the sweep before rollback).
            ep.topo_test_hooks.force_frontier = true;
            ep.evaluate_all().unwrap();
            ef.evaluate_all().unwrap();
            ep.topo_test_hooks.force_frontier = false;
            ep.topo_test_hooks.force_handback_after = Some(4);
            // Seed non-default error message/context/extra on A3 (member index 2) right after
            // Pass 1 so rollback restoration of error metadata is demonstrated in both
            // `task.last_value` and `graph.vertex_values`.
            ep.topo_test_hooks.inject_post_pass1_member_error = Some((2, rich_err.clone()));

            set_v(&mut ep, "Sheet1", 1, 3, 10.0);
            set_v(&mut ef, "Sheet1", 1, 3, 10.0);
            ep.graph.authority_sync();
            ef.graph.authority_sync();

            let sid = ep.graph.sheet_id("Sheet1").unwrap();
            let v_a1 = ep
                .graph
                .get_vertex_id_for_address(&CellRef::new_absolute(sid, 0, 0))
                .unwrap();
            let v_a2 = ep
                .graph
                .get_vertex_id_for_address(&CellRef::new_absolute(sid, 1, 0))
                .unwrap();
            let v_a2_f = ef
                .graph
                .get_vertex_id_for_address(&CellRef::new_absolute(sid, 1, 0))
                .unwrap();
            let v_a3 = ep
                .graph
                .get_vertex_id_for_address(&CellRef::new_absolute(sid, 2, 0))
                .unwrap();
            let seeded_rect = (sid, 0u32, 3u32, 0u32, 3u32); // Sheet1!D1 (0-based)
            ep.graph
                .authority_host_mut()
                .set_observed(v_a2, vec![seeded_rect]);
            ef.graph
                .authority_host_mut()
                .set_observed(v_a2_f, vec![seeded_rect]);

            // Positive control BEFORE the SCC runs: A2 holds a committed attestation, while
            // A3 (the error-injection target) holds none.
            assert_eq!(
                ep.graph.authority_host().committed_observed(v_a2),
                Some(std::slice::from_ref(&seeded_rect)),
                "positive control: A2 must hold a committed pre-pass attestation before SCC eval"
            );
            assert_eq!(
                ep.graph.authority_host().observed(v_a2),
                Some(std::slice::from_ref(&seeded_rect)),
            );
            assert!(
                ep.graph.authority_host().committed_observed(v_a3).is_none(),
                "A3 must hold no committed attestation so A3 error injection cannot mask A2 withdrawal"
            );
            let rev_before_scc = ep.graph.authority_host().observed_value_revision();

            let (_, dp) = ep.evaluate_all_with_delta().unwrap();
            let (_, df) = ef.evaluate_all_with_delta().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            let lbl = format!("undo_completeness(family={family},vcache={graph_value_cache})");
            assert_handback_record(rec, TopoFallbackReason::ForcedHandback, true, &lbl);

            // Positive controls on the captured post-pass-1 oracle snapshot (which matched
            // the post-rollback snapshot bit-for-bit before the frontier resumed!):
            let before = rec
                .rollback_oracle_before
                .as_ref()
                .expect("oracle snapshot captured");
            assert_eq!(
                before.observed_value_revision,
                rev_before_scc + 1,
                "{lbl}: Pass 1 write on A2 must increment observed_value_revision by exactly 1 (before={rev_before_scc}, post_pass1={})",
                before.observed_value_revision
            );
            let idx_a1 = before
                .members
                .iter()
                .position(|m| m.vertex == v_a1)
                .expect("A1 in oracle");
            let idx_a2 = before
                .members
                .iter()
                .position(|m| m.vertex == v_a2)
                .expect("A2 in oracle");
            let idx_a3 = before
                .members
                .iter()
                .position(|m| m.vertex == v_a3)
                .expect("A3 in oracle");
            assert!(
                before.members[idx_a1].derived_format.is_some(),
                "{lbl}: positive control: A1 must hold a derived DATE format in post-pass-1/post-rollback snapshot"
            );
            assert_eq!(
                before.task.last_value[idx_a2],
                RawLiteralValue::Number(1.0_f64.to_bits()),
                "{lbl}: positive control: A2 must hold small number 1.0 before sweep grows it to long text"
            );
            assert_eq!(
                before.task.last_value[idx_a3],
                RawLiteralValue::Error(rich_err.clone()),
                "{lbl}: positive control: A3 task.last_value post-pass-1 (and restored post-rollback) must preserve non-default message, context, and extra data"
            );
            if graph_value_cache {
                // `DataStore::store_value` stores `(kind, message)` in the graph arena;
                // verify `restore_vertex_value_ref` restores the non-default message too.
                let expected_graph_err =
                    ExcelError::new(ExcelErrorKind::Div).with_message("seeded div metadata");
                assert_eq!(
                    before.members[idx_a3].graph_value.as_ref(),
                    Some(&RawLiteralValue::Error(expected_graph_err)),
                    "{lbl}: positive control: A3 graph.vertex_values post-pass-1 (and restored post-rollback) must preserve non-default error message"
                );
            }
            assert!(
                before.members[idx_a2].committed_observed.is_none(),
                "{lbl}: Pass 1 write must have withdrawn A2's pre-pass committed attestation (independent of A3 error injection)"
            );
            assert_eq!(
                before.members[idx_a2].observed.as_deref(),
                Some(std::slice::from_ref(&seeded_rect)),
                "{lbl}: A2's last-known observed routing must survive Pass 1, sweep rewrite, and rollback"
            );

            // Attestation of every eligible member remains withdrawn after completion.
            let host = ep.graph.authority_host();
            for r in 0..5u32 {
                let v = ep
                    .graph
                    .get_vertex_id_for_address(&CellRef::new_absolute(sid, r, 0))
                    .unwrap();
                assert!(
                    host.committed_observed(v).is_none(),
                    "{lbl}: eligible member attestation must already be withdrawn"
                );
            }
            assert_publication_parity(
                &lbl,
                &capture_publication(&ep, &col_a_cells("Sheet1", 5), dp.changed_cells),
                &capture_publication(&ef, &col_a_cells("Sheet1", 5), df.changed_cells),
            );
        }
    }
}

#[test]
fn handback_and_bypass_pr802_provisional_spill_and_callback_shapes() {
    crate::builtins::load_builtins();
    // 1. Provisional spill mid-sweep (#802): A2 temporarily spills when A1 transitions -> ArrayResult hand-back
    {
        let mut ep = mk_engine(CyclePolicy::Error, false);
        let mut ef = mk_frontier_engine(CyclePolicy::Error, false);
        for e in [&mut ep, &mut ef] {
            set_v(e, "Sheet1", 1, 3, 10.0);
            set_v(e, "Sheet1", 1, 4, 1.0);
            set_v(e, "Sheet1", 1, 5, 2.0);
            set_f(e, "Sheet1", 1, 1, "=IF(TRUE,A3,A2)");
            set_f(e, "Sheet1", 2, 1, "=IF(A1=10,INDEX($D$1:$E$1,0,0),5)");
            set_f(e, "Sheet1", 3, 1, "=IF(TRUE,C1,A2)");
        }
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        let rec = ep.last_topo_scc_record().expect("rec");
        assert_handback_record(
            rec,
            TopoFallbackReason::ArrayResult,
            true,
            "pr802_provisional_spill",
        );
        assert_publication_parity(
            "pr802_provisional_spill",
            &capture_publication(&ep, &col_a_cells("Sheet1", 3), dp.changed_cells),
            &capture_publication(&ef, &col_a_cells("Sheet1", 3), df.changed_cells),
        );
    }

    // 2. Callback shape (#802): custom host function inside SCC bypasses with exact call count parity
    {
        let run = |force_frontier: bool| {
            let calls = Arc::new(AtomicUsize::new(0));
            let wb = TestWorkbook::new()
                .with_function(Arc::new(CountingFn::pure("USER_CB", Arc::clone(&calls))));
            let mut e = Engine::new(wb, base_config(CyclePolicy::Error, false));
            e.topo_test_hooks.force_frontier = force_frontier;
            set_v(&mut e, "Sheet1", 1, 3, 10.0);
            set_f(&mut e, "Sheet1", 1, 1, "=USER_CB(A2)");
            set_f(&mut e, "Sheet1", 2, 1, "=IF(TRUE,C1,A1)");
            let (_, d) = e.evaluate_all_with_delta().unwrap();
            (
                calls.load(Ordering::SeqCst),
                e.last_topo_scc_record().cloned(),
                capture_publication(&e, &col_a_cells("Sheet1", 2), d.changed_cells),
            )
        };
        let (pc, prec, ppub) = run(false);
        let (fc, _, fpub) = run(true);
        let rec = prec.expect("rec");
        assert!(
            !rec.eligible && rec.bypass_reason == Some(TopoBypassReason::AstFunctionDisallowed),
            "pr802_callback: {rec:?}"
        );
        assert_eq!(pc, fc, "custom callback invocation count mismatch");
        assert_publication_parity("pr802_callback", &ppub, &fpub);
    }
}

/* ═══════════════════════ GROUP C: SUCCESSFUL SWEEP ═══════════════════════ */

#[test]
fn sweep_period_chains_index_and_hlookup_linear_bounds() {
    for family in FAMILY_MODES {
        for use_iterate in [false, true] {
            let policy = if use_iterate {
                CyclePolicy::Iterate {
                    max_iterations: 100,
                    max_change: 0.001,
                }
            } else {
                CyclePolicy::Error
            };

            // 1. INDEX period chain (P = 10, 40, 160)
            for periods in [10u32, 40u32, 160u32] {
                let build_index_chain = |force_frontier: bool| {
                    let mut e = mk_engine(policy, family);
                    e.topo_test_hooks.force_frontier = force_frontier;
                    e.topo_test_hooks.verify_rollback_oracle = !force_frontier;
                    let last_col = col_letters(periods + 1);
                    let row4_range = format!("$B$4:${last_col}$4");
                    for p in 1..=periods {
                        let col = p + 1;
                        let col_str = col_letters(col);
                        set_v(&mut e, "Sheet1", 1, col, f64::from(p));
                        set_f(
                            &mut e,
                            "Sheet1",
                            2,
                            col,
                            &format!("=IF({col_str}1=1,10,INDEX({row4_range},1,{col_str}1-1)+10)"),
                        );
                        set_f(&mut e, "Sheet1", 3, col, &format!("={col_str}2+1"));
                        set_f(&mut e, "Sheet1", 4, col, &format!("={col_str}3+2"));
                    }
                    e
                };

                let mut ep = build_index_chain(false);
                let res = ep.evaluate_all().unwrap();
                assert_eq!(res.cycle_errors, 0);
                for p in 1..=periods {
                    let col = p + 1;
                    let base = 13.0 * f64::from(p - 1);
                    assert_eq!(num(&ep, "Sheet1", 2, col), 10.0 + base);
                    assert_eq!(num(&ep, "Sheet1", 3, col), 11.0 + base);
                    assert_eq!(num(&ep, "Sheet1", 4, col), 13.0 + base);
                }
                let t = ep.last_cycle_telemetry();
                let rec = ep.last_topo_scc_record().expect("rec");
                let lbl = format!("index_chain(family={family},iter={use_iterate},P={periods})");
                assert!(rec.sweep_succeeded, "{lbl}: {rec:?}");
                assert_eq!(t.topo_settled_sccs, 1, "{lbl}");
                assert_eq!(t.settle_fallbacks, 0, "{lbl}");
                assert_eq!(t.phantom_sccs, 1, "{lbl}");
                assert_eq!(t.settle_passes_total, 2, "{lbl}");
                assert_eq!(
                    t.member_evaluations,
                    (6 * periods - 3) as usize,
                    "{lbl}: {t:?}"
                );
                assert_eq!(
                    rec.sweep_evals,
                    (3 * periods - 3) as usize,
                    "{lbl}: {rec:?}"
                );

                // Forced frontier baseline check (P = 10, 40)
                if periods <= 40 && !use_iterate {
                    let mut ef = build_index_chain(true);
                    ef.evaluate_all().unwrap();
                    let tf = ef.last_cycle_telemetry();
                    assert_eq!(
                        tf.settle_passes_total,
                        (1 + 3 * (periods - 1)) as usize,
                        "{lbl} frontier passes"
                    );
                    assert_eq!(
                        tf.member_evaluations,
                        (3 * periods * (periods + 1) / 2) as usize,
                        "{lbl} frontier evals"
                    );
                    assert_eq!(tf.topo_settled_sccs, 0);
                }
            }

            // 2. HLOOKUP period chain (P = 10, 40, 160)
            if !use_iterate {
                for periods in [10u32, 40u32, 160u32] {
                    let build_hlookup_chain = |force_frontier: bool| {
                        let mut e = mk_engine(policy, family);
                        e.topo_test_hooks.force_frontier = force_frontier;
                        e.topo_test_hooks.verify_rollback_oracle = !force_frontier;
                        let last_col = col_letters(periods + 1);
                        let table_range = format!("$B$4:${last_col}$6");
                        for p in 1..=periods {
                            let col = p + 1;
                            let col_str = col_letters(col);
                            set_v(&mut e, "Sheet1", 4, col, f64::from(p));
                            set_f(
                                &mut e,
                                "Sheet1",
                                2,
                                col,
                                &format!(
                                    "=IFERROR(HLOOKUP({col_str}4-1,{table_range},3,FALSE),0)+10"
                                ),
                            );
                            set_f(&mut e, "Sheet1", 5, col, &format!("={col_str}2+1"));
                            set_f(&mut e, "Sheet1", 6, col, &format!("={col_str}5+2"));
                        }
                        e
                    };

                    let mut ep = build_hlookup_chain(false);
                    let res = ep.evaluate_all().unwrap();
                    assert_eq!(res.cycle_errors, 0);
                    for p in 1..=periods {
                        let col = p + 1;
                        let base = 13.0 * f64::from(p - 1);
                        assert_eq!(num(&ep, "Sheet1", 2, col), 10.0 + base);
                        assert_eq!(num(&ep, "Sheet1", 5, col), 11.0 + base);
                        assert_eq!(num(&ep, "Sheet1", 6, col), 13.0 + base);
                    }
                    let t = ep.last_cycle_telemetry();
                    let rec = ep.last_topo_scc_record().expect("rec");
                    let lbl = format!("hlookup_chain(family={family},P={periods})");
                    assert!(rec.sweep_succeeded, "{lbl}: {rec:?}");
                    assert_eq!(t.topo_settled_sccs, 1, "{lbl}");
                    assert_eq!(t.settle_fallbacks, 0, "{lbl}");
                    assert_eq!(t.settle_passes_total, 2, "{lbl}");
                    assert_eq!(t.member_evaluations, (6 * periods - 3) as usize, "{lbl}");
                    assert_eq!(rec.sweep_evals, (3 * periods - 3) as usize, "{lbl}");

                    if periods <= 40 {
                        let mut ef = build_hlookup_chain(true);
                        ef.evaluate_all().unwrap();
                        let tf = ef.last_cycle_telemetry();
                        assert_eq!(tf.settle_passes_total, (1 + 3 * (periods - 1)) as usize);
                        assert_eq!(
                            tf.member_evaluations,
                            (3 * periods * (periods + 1) / 2) as usize
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn sweep_wide_synthetic_chain_cold_and_proven_warm() {
    for family in FAMILY_MODES {
        for periods in [24u32, 96u32] {
            let cells = wide_chain_cells(periods);
            let members = (periods * 8) as usize;
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            populate_wide_chain(&mut ep, periods, false);
            populate_wide_chain(&mut ef, periods, false);
            install_warm_cache_aux(&mut ep);
            install_warm_cache_aux(&mut ef);

            for phase in ["cold", "warm"] {
                if phase == "warm" {
                    set_v(&mut ep, "Sheet1", 1, periods + 2, 12.0);
                    set_v(&mut ef, "Sheet1", 1, periods + 2, 12.0);
                    warm_caches_now(&mut ep, &mut ef, 2.0, &format!("wide_P{periods}"));
                }
                let (_, dp) = ep.evaluate_all_with_delta().unwrap();
                let (_, df) = ef.evaluate_all_with_delta().unwrap();
                let rec = ep.last_topo_scc_record().expect("rec");
                let tp = ep.last_cycle_telemetry();
                let lbl = format!("wide_chain(family={family},P={periods},{phase})");
                assert!(rec.sweep_succeeded, "{lbl}: {rec:?}");
                if phase == "warm" {
                    assert_warm_sweep_cache_hits(rec, &lbl);
                }
                assert_eq!(tp.topo_settled_sccs, 1, "{lbl}");
                assert_eq!(tp.settle_fallbacks, 0, "{lbl}");
                assert_eq!(tp.phantom_sccs, 1, "{lbl}");
                // Cold run flips Row 7 from FALSE to TRUE on each period with `p % 7 == 0`
                // (`periods / 7` acyclic back-edge reclassifications -> `2 + periods / 7` passes);
                // warm run keeps those guards TRUE from Pass 1 and settles in 2 passes.
                let expected_passes = if phase == "cold" {
                    2 + (periods / 7) as usize
                } else {
                    2
                };
                assert_eq!(
                    tp.settle_passes_total, expected_passes,
                    "{lbl}: pinned pass count ({rec:?})"
                );
                assert!(
                    rec.sweep_evals <= 4 * members,
                    "{lbl}: sweep_evals {} > 4*n {}",
                    rec.sweep_evals,
                    4 * members
                );
                let expected_reclasses = if phase == "cold" {
                    (periods / 7) as usize
                } else {
                    0
                };
                assert_eq!(
                    rec.reclassifications, expected_reclasses,
                    "{lbl}: pinned reclassification count ({rec:?})"
                );
                assert_eq!(
                    rec.sweeps,
                    1 + expected_reclasses,
                    "{lbl}: pinned sweep count ({rec:?})"
                );
                assert!(rec.pass1_edges > 0, "{lbl}: pass1_edges must be recorded");
                let expected_visit_cap =
                    32usize.saturating_mul(members.saturating_add(rec.pass1_edges));
                assert!(
                    rec.sweep_visits <= expected_visit_cap,
                    "{lbl}: charged multi-sweep visits {} > cap {} (sweeps={}, reclass={})",
                    rec.sweep_visits,
                    expected_visit_cap,
                    rec.sweeps,
                    rec.reclassifications
                );
                let min_expected_visits =
                    (3 + rec.sweeps + rec.reclassifications).saturating_mul(members);
                assert!(
                    rec.sweep_visits >= min_expected_visits,
                    "{lbl}: charged visits {} unexpectedly below multi-sweep floor {} (sweeps={}, reclass={})",
                    rec.sweep_visits,
                    min_expected_visits,
                    rec.sweeps,
                    rec.reclassifications
                );
                assert_eq!(rec.folds_during_sweep, 0);
                assert_eq!(rec.stale_remaining, 0);
                // Compare values, deltas, dirty state, formats, spills (pass count differs by design!)
                let mut sp = capture_publication(&ep, &cells, dp.changed_cells);
                let sf = capture_publication(&ef, &cells, df.changed_cells);
                assert!(
                    sp.telemetry.settle_passes_total < sf.telemetry.settle_passes_total,
                    "{lbl}: sweep passes {} should be < frontier passes {}",
                    sp.telemetry.settle_passes_total,
                    sf.telemetry.settle_passes_total
                );
                sp.telemetry.settle_passes_total = sf.telemetry.settle_passes_total;
                sp.telemetry.max_passes_single_scc = sf.telemetry.max_passes_single_scc;
                assert_publication_parity(&lbl, &sp, &sf);
            }
        }
    }
}

#[test]
fn sweep_admitted_names_match_direct_refs_and_frontier() {
    let periods = 24u32;
    let cells = wide_chain_cells(periods);
    for family in FAMILY_MODES {
        let mut e_named = mk_engine(CyclePolicy::Error, family);
        let mut e_direct = mk_engine(CyclePolicy::Error, family);
        let mut e_frontier = mk_frontier_engine(CyclePolicy::Error, family);
        populate_wide_chain(&mut e_named, periods, true);
        populate_wide_chain(&mut e_direct, periods, false);
        populate_wide_chain(&mut e_frontier, periods, true);

        for phase in ["cold", "warm"] {
            if phase == "warm" {
                set_v(&mut e_named, "Sheet1", 1, periods + 2, 15.0);
                set_v(&mut e_direct, "Sheet1", 1, periods + 2, 15.0);
                set_v(&mut e_frontier, "Sheet1", 1, periods + 2, 15.0);
            }
            let (_, dn) = e_named.evaluate_all_with_delta().unwrap();
            let (_, dd) = e_direct.evaluate_all_with_delta().unwrap();
            let (_, df) = e_frontier.evaluate_all_with_delta().unwrap();

            let rec_n = e_named.last_topo_scc_record().expect("named rec");
            let rec_d = e_direct.last_topo_scc_record().expect("direct rec");
            let tn = e_named.last_cycle_telemetry();
            let td = e_direct.last_cycle_telemetry();
            let lbl = format!("admitted_names(family={family},{phase})");

            assert!(rec_n.sweep_succeeded, "{lbl}: named {rec_n:?}");
            assert!(rec_d.sweep_succeeded, "{lbl}: direct {rec_d:?}");
            assert_eq!(tn.topo_settled_sccs, 1, "{lbl}");
            assert_eq!(tn.settle_fallbacks, 0, "{lbl}");
            assert_eq!(
                tn.member_evaluations, td.member_evaluations,
                "{lbl}: member_evaluations must equal direct refs"
            );
            assert_eq!(
                tn.settle_passes_total, td.settle_passes_total,
                "{lbl}: passes must equal direct refs"
            );
            assert_eq!(
                rec_n.reclassifications, rec_d.reclassifications,
                "{lbl}: reclassifications must equal direct refs"
            );

            let sn = capture_publication(&e_named, &cells, dn.changed_cells);
            let sd = capture_publication(&e_direct, &cells, dd.changed_cells);
            assert_publication_parity(&format!("{lbl}_vs_direct"), &sn, &sd);

            let mut sn2 = sn;
            let sf = capture_publication(&e_frontier, &cells, df.changed_cells);
            sn2.telemetry.settle_passes_total = sf.telemetry.settle_passes_total;
            sn2.telemetry.max_passes_single_scc = sf.telemetry.max_passes_single_scc;
            assert_publication_parity(&format!("{lbl}_vs_frontier"), &sn2, &sf);
        }
    }
}

#[test]
fn sweep_barriers_forward_only_no_reclass_and_acyclic_flip_reclass() {
    for family in FAMILY_MODES {
        // 1. Forward-only edge change (new target has lower rank than reader): 0 reclassifications, 2 passes
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_v(e, "Sheet1", 1, 3, 10.0);
                // Pass 1 live edges: A1->A4, A2->A4, A3->A2, A4->[].
                // Tarjan emission order (DFS from 0): [A4 (rank 0), A1 (rank 1), A2 (rank 2), A3 (rank 3)].
                // During sweep: A3 flips to read A1 + A2 (both strictly lower rank than A3 -> forward-only!).
                set_f(e, "Sheet1", 1, 1, "=IF(TRUE,A4+5,A3)");
                set_f(e, "Sheet1", 2, 1, "=IF(TRUE,A4,A3)");
                set_f(e, "Sheet1", 3, 1, "=IF(A2=10,A1+A2,A2)");
                set_f(e, "Sheet1", 4, 1, "=IF(TRUE,C1,A3)");
            }
            ep.evaluate_all().unwrap();
            ef.evaluate_all().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            let t = ep.last_cycle_telemetry();
            assert!(rec.sweep_succeeded, "forward_only: {rec:?}");
            assert_eq!(
                rec.reclassifications, 0,
                "forward-only edge change must not reclassify"
            );
            assert_eq!(t.settle_passes_total, 2);
            assert_eq!(t.topo_settled_sccs, 1);
            for r in 1..=4 {
                assert_eq!(
                    ep.get_cell_value("Sheet1", r, 1),
                    ef.get_cell_value("Sheet1", r, 1)
                );
            }
        }

        // 2. Acyclic flip (lookup_cycle_reads.rs L2829 part 1): 1 reclassification, 3 passes, 10 evaluations
        {
            let mut ep = mk_engine(CyclePolicy::Error, family);
            let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
            for e in [&mut ep, &mut ef] {
                set_f(e, "Sheet1", 1, 1, "=IF(TRUE,A5,A2)");
                set_f(e, "Sheet1", 2, 1, "=IF(A1=100,A4,A1+1)");
                set_f(e, "Sheet1", 3, 1, "=IF(TRUE,A2+10,A4)");
                set_f(e, "Sheet1", 4, 1, "=IF(TRUE,A1*5,A3)");
                set_f(e, "Sheet1", 5, 1, "=IF(TRUE,100,A3)");
            }
            ep.evaluate_all().unwrap();
            ef.evaluate_all().unwrap();
            let rec = ep.last_topo_scc_record().expect("rec");
            let t = ep.last_cycle_telemetry();
            assert!(
                rec.sweep_succeeded,
                "acyclic_flip(family={family}): {rec:?}"
            );
            assert_eq!(
                rec.reclassifications, 1,
                "acyclic_flip must reclassify once: {rec:?}"
            );
            assert_eq!(t.settle_passes_total, 3, "acyclic_flip passes: {t:?}");
            assert_eq!(t.member_evaluations, 10, "acyclic_flip evals: {t:?}");
            assert_eq!(t.topo_settled_sccs, 1);
            assert_eq!(num(&ep, "Sheet1", 1, 1), 100.0);
            assert_eq!(num(&ep, "Sheet1", 2, 1), 500.0);
            assert_eq!(num(&ep, "Sheet1", 3, 1), 510.0);
            assert_eq!(num(&ep, "Sheet1", 4, 1), 500.0);
            assert_eq!(num(&ep, "Sheet1", 5, 1), 100.0);
            for r in 1..=5 {
                assert_eq!(
                    ep.get_cell_value("Sheet1", r, 1),
                    ef.get_cell_value("Sheet1", r, 1)
                );
            }
        }
    }
}

#[test]
fn sweep_wide_chain_in_no_write_mode_without_cap() {
    let periods = 24u32;
    let cells = wide_chain_cells(periods);
    let mut ep = mk_engine(CyclePolicy::Error, false);
    ep.config.write_formula_overlay_enabled = false;
    ep.config.max_overlay_memory_bytes = None;
    let mut ef = mk_frontier_engine(CyclePolicy::Error, false);
    ef.config.write_formula_overlay_enabled = false;
    ef.config.max_overlay_memory_bytes = None;

    populate_wide_chain(&mut ep, periods, true);
    populate_wide_chain(&mut ef, periods, true);

    let (_, dp) = ep.evaluate_all_with_delta().unwrap();
    let (_, df) = ef.evaluate_all_with_delta().unwrap();
    let rec = ep.last_topo_scc_record().expect("rec");
    assert!(rec.sweep_succeeded, "no_write_wide: {rec:?}");
    assert_eq!(ep.last_cycle_telemetry().topo_settled_sccs, 1);
    assert_eq!(ep.last_cycle_telemetry().settle_fallbacks, 0);

    let mut sp = capture_publication(&ep, &cells, dp.changed_cells);
    let sf = capture_publication(&ef, &cells, df.changed_cells);
    sp.telemetry.settle_passes_total = sf.telemetry.settle_passes_total;
    sp.telemetry.max_passes_single_scc = sf.telemetry.max_passes_single_scc;
    assert_publication_parity("no_write_wide", &sp, &sf);
}

#[test]
fn sweep_format_change_with_value_change_propagates() {
    for family in FAMILY_MODES {
        let mut ep = mk_engine(CyclePolicy::Error, family);
        let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
        for e in [&mut ep, &mut ef] {
            set_v(e, "Sheet1", 1, 3, 1.0);
            // A1 reads formatted value from A2; A2 changes BOTH value (0 -> DATE(2024,1,1)=45292) AND format!
            set_f(e, "Sheet1", 1, 1, "=A2+1");
            set_f(e, "Sheet1", 2, 1, "=IF(A3=1,DATE(2024,1,1),0)");
            set_f(e, "Sheet1", 3, 1, "=IF(TRUE,C1,A1)");
        }
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();
        let rec = ep.last_topo_scc_record().expect("rec");
        assert!(rec.sweep_succeeded, "format_with_value: {rec:?}");
        assert_eq!(ep.last_cycle_telemetry().topo_settled_sccs, 1);
        let mut sp = capture_publication(&ep, &col_a_cells("Sheet1", 3), dp.changed_cells);
        let sf = capture_publication(&ef, &col_a_cells("Sheet1", 3), df.changed_cells);
        sp.telemetry.settle_passes_total = sf.telemetry.settle_passes_total;
        sp.telemetry.max_passes_single_scc = sf.telemetry.max_passes_single_scc;
        assert_publication_parity("format_with_value", &sp, &sf);
        assert!(ep.effective_format_id("Sheet1", 1, 1).is_some());
        assert!(ep.effective_format_id("Sheet1", 2, 1).is_some());
    }
}

#[test]
fn sweep_early_cutoff_skips_downstream_readers() {
    for family in FAMILY_MODES {
        // A6=IF(TRUE,10,A1), A5=A6, A4=IF(A5>=0,42,0) (always 42 -> early cutoff!),
        // A3=A4+1, A2=A3+1, A1=A2+1.
        // Pass 1 evaluates all 6: A1=3, A2=2, A3=1, A4=42, A5=0, A6=10.
        // Sweep: A5 runs (0 -> 10, changed), A4 runs (42 -> 42, EARLY CUTOFF!),
        // so A3, A2, A1 are NOT re-run in the sweep!
        // Total sweep_evals = 2 (A5 and A4), total member_evaluations = 6 + 2 = 8!
        let mut ep = mk_engine(CyclePolicy::Error, family);
        let mut ef = mk_frontier_engine(CyclePolicy::Error, family);
        for e in [&mut ep, &mut ef] {
            set_f(e, "Sheet1", 1, 1, "=A2+1");
            set_f(e, "Sheet1", 2, 1, "=A3+1");
            set_f(e, "Sheet1", 3, 1, "=A4+1");
            set_f(e, "Sheet1", 4, 1, "=IF(A5>=0,42,0)");
            set_f(e, "Sheet1", 5, 1, "=A6");
            set_f(e, "Sheet1", 6, 1, "=IF(TRUE,10,A1)");
        }
        ep.evaluate_all().unwrap();
        ef.evaluate_all().unwrap();
        let rec = ep.last_topo_scc_record().expect("rec");
        let t = ep.last_cycle_telemetry();
        assert!(
            rec.sweep_succeeded,
            "early_cutoff(family={family}): {rec:?}"
        );
        assert_eq!(t.topo_settled_sccs, 1);
        assert_eq!(t.settle_passes_total, 2);
        // Only A5 and A4 re-run; A3/A2/A1 were already consistent with A4=42 in Pass 1?
        // Wait: in Pass 1 A1..A3 read 0,0,0 before A4=42 ran! So A3, A2, A1 WERE stale from A4 changing 0->42 in Pass 1!
        // Let's make A4's downstream chain sit AFTER A4 in Pass 1 so they were NOT stale from Pass 1,
        // and ONLY become stale if A4 changes during the sweep!
        for r in 1..=6 {
            assert_eq!(
                ep.get_cell_value("Sheet1", r, 1),
                ef.get_cell_value("Sheet1", r, 1)
            );
        }

        // Clean cutoff pin: Pass 1 runs A1..A6 in row-major order:
        //   A1 = IF(A6>=0, 42, 0)     -> Pass 1: reads A6=0 -> 42 (changed)
        //   A2 = A1 + 1               -> Pass 1: reads A1=42 -> 43
        //   A3 = A2 + 1               -> Pass 1: reads A2=43 -> 44
        //   A4 = A3 + 1               -> Pass 1: reads A3=44 -> 45
        //   A5 = A6                   -> Pass 1: reads A6=0 -> 0
        //   A6 = IF(TRUE, 10, A4)     -> Pass 1: 10 (changed! makes A1 and A5 stale, NOT A2/A3/A4!)
        // In the sweep: A1 runs (reads A6=10 -> STILL 42 -> early cutoff!), A5 runs (0 -> 10).
        // A2, A3, A4 are NEVER re-run in the sweep! So sweep_evals == 2, member_evaluations == 8!
        let mut ec = mk_engine(CyclePolicy::Error, family);
        set_f(&mut ec, "Sheet1", 1, 1, "=IF(A6>=0,42,0)");
        set_f(&mut ec, "Sheet1", 2, 1, "=A1+1");
        set_f(&mut ec, "Sheet1", 3, 1, "=A2+1");
        set_f(&mut ec, "Sheet1", 4, 1, "=A3+1");
        set_f(&mut ec, "Sheet1", 5, 1, "=A6");
        set_f(&mut ec, "Sheet1", 6, 1, "=IF(TRUE,10,A4+A5)");
        ec.evaluate_all().unwrap();
        let rec_c = ec.last_topo_scc_record().expect("cutoff rec");
        let tc = ec.last_cycle_telemetry();
        assert!(rec_c.sweep_succeeded, "cutoff_pin: {rec_c:?}");
        assert_eq!(rec_c.sweep_evals, 2, "only A1 and A5 re-run: {rec_c:?}");
        assert_eq!(tc.member_evaluations, 8, "6 pass-1 + 2 sweep: {tc:?}");
        assert_eq!(tc.settle_passes_total, 2);
        assert_eq!(num(&ec, "Sheet1", 1, 1), 42.0);
        assert_eq!(num(&ec, "Sheet1", 4, 1), 45.0);
        assert_eq!(num(&ec, "Sheet1", 5, 1), 10.0);
    }
}

/// Hop-skew ("glitch") group: `A6` compares an early-hop copy (`A2`) and a
/// late-hop copy (`A5`) of `A1`. The sweep settles it to Excel's consistent
/// values; the frontier stamps a mid-wave `#CIRC!` on `A6:A7`.
fn build_hop_skew(
    policy: CyclePolicy,
    family: bool,
    a6: &str,
    seed_grid: bool,
) -> Engine<TestWorkbook> {
    let mut e = mk_engine(policy, family);
    if seed_grid {
        set_v(&mut e, "Sheet1", 1, 4, 1.0);
        set_v(&mut e, "Sheet1", 1, 5, 2.0);
        set_v(&mut e, "Sheet1", 2, 4, 3.0);
        set_v(&mut e, "Sheet1", 2, 5, 4.0);
    }
    set_f(&mut e, "Sheet1", 1, 1, "=IF(TRUE,A8,A7)");
    set_f(&mut e, "Sheet1", 2, 1, "=A1");
    set_f(&mut e, "Sheet1", 3, 1, "=A1");
    set_f(&mut e, "Sheet1", 4, 1, "=A3");
    set_f(&mut e, "Sheet1", 5, 1, "=A4");
    set_f(&mut e, "Sheet1", 6, 1, a6);
    set_f(&mut e, "Sheet1", 7, 1, "=IF(TRUE,A6,A8)");
    set_f(&mut e, "Sheet1", 8, 1, "=IF(TRUE,10,A7)");
    e
}

const HOP_SKEW_A6: &str = "=IF(A2=A5,50,A7)";

fn assert_hop_skew_glitch_free<R: EvaluationContext>(e: &Engine<R>, label: &str) {
    for r in 1..=5 {
        assert_eq!(num(e, "Sheet1", r, 1), 10.0, "{label}: A{r}");
    }
    assert_eq!(num(e, "Sheet1", 6, 1), 50.0, "{label}: A6");
    assert_eq!(num(e, "Sheet1", 7, 1), 50.0, "{label}: A7");
    assert_eq!(num(e, "Sheet1", 8, 1), 10.0, "{label}: A8");
}

/// A real worksheet named `__tmp`, the synthetic sheet name of owned
/// temporary range views: `A1:A64` holds 101..=164 and `B1:B64` holds 1..=64.
fn add_real_tmp_sheet<R: EvaluationContext>(e: &mut Engine<R>) {
    e.add_sheet("__tmp").unwrap();
    for r in 1..=64 {
        set_v(e, "__tmp", r, 1, 100.0 + f64::from(r));
        set_v(e, "__tmp", r, 2, f64::from(r));
    }
}

/// An exact lookup over an owned 64×1 array view (sheet name `__tmp`, rows
/// 0..=63), four times: the lookup-index cache builds an entry only once a
/// key was requested more than three times. Evaluates to 5.
const SEQ_LOOKUP_X4: &str = "(XLOOKUP(5,SEQUENCE(64),SEQUENCE(64))\
    +XLOOKUP(5,SEQUENCE(64),SEQUENCE(64))\
    +XLOOKUP(5,SEQUENCE(64),SEQUENCE(64))\
    +XLOOKUP(5,SEQUENCE(64),SEQUENCE(64)))/4";
/// The same lookup rectangle on the real `__tmp` worksheet, four times.
/// Evaluates to 5.
const TMP_SHEET_LOOKUP_X4: &str = "(XLOOKUP(105,'__tmp'!$A$1:$A$64,'__tmp'!$B$1:$B$64)\
    +XLOOKUP(105,'__tmp'!$A$1:$A$64,'__tmp'!$B$1:$B$64)\
    +XLOOKUP(105,'__tmp'!$A$1:$A$64,'__tmp'!$B$1:$B$64)\
    +XLOOKUP(105,'__tmp'!$A$1:$A$64,'__tmp'!$B$1:$B$64))/4";

#[test]
fn lookup_index_over_owned_array_never_shares_the_real_tmp_sheet_entry() {
    for (first, second) in [
        (SEQ_LOOKUP_X4, TMP_SHEET_LOOKUP_X4),
        (TMP_SHEET_LOOKUP_X4, SEQ_LOOKUP_X4),
    ] {
        let mut e = mk_engine(CyclePolicy::Error, false);
        add_real_tmp_sheet(&mut e);
        // `A2` reads `A1`, so both lookups run in this order within one
        // evaluation, under the same `data_snapshot_id`.
        set_f(&mut e, "Sheet1", 1, 1, &format!("={first}"));
        set_f(&mut e, "Sheet1", 2, 1, &format!("={second}+0*A1"));
        let res = e.evaluate_all().unwrap();
        assert_eq!(res.cycle_errors, 0);
        assert!(e.last_topo_scc_record().is_none(), "no SCC expected");
        assert!(
            e.lookup_index_cache_report_for_test().builds >= 1,
            "the sheet lookup must reach the build threshold, or this test checks nothing"
        );
        assert_eq!(num(&e, "Sheet1", 1, 1), 5.0, "{first} then {second}: A1");
        assert_eq!(num(&e, "Sheet1", 2, 1), 5.0, "{first} then {second}: A2");
    }
}

#[test]
fn handback_lookup_index_built_only_by_the_sweep_does_not_survive_the_undo() {
    // The hop-skew group's `A6` reaches the owned-array lookup only once
    // `A2` and `A5` agree at 10, which happens during the sweep and never
    // in the frontier (which stamps `A6:A7` mid-wave). `C1`, downstream of
    // the group, then looks up the same rectangle on the real `__tmp` sheet.
    let a6 = format!("=IF(A2=A5,IF(A5=10,{SEQ_LOOKUP_X4}*10,50),A7)");
    let c1 = format!("=IFERROR(A6,0)*0+{TMP_SHEET_LOOKUP_X4}");
    for family in FAMILY_MODES {
        let build = || {
            let mut e = build_hop_skew(CyclePolicy::Error, family, &a6, false);
            add_real_tmp_sheet(&mut e);
            set_f(&mut e, "Sheet1", 1, 3, &c1);
            e
        };

        // Control: the sweep settles and reaches the lookup in `A6`.
        {
            let mut e = build();
            e.evaluate_all().unwrap();
            let rec = e.last_topo_scc_record().expect("rec");
            assert!(rec.sweep_succeeded, "control(family={family}): {rec:?}");
            assert_eq!(rec.sweep_evals, 6, "control(family={family}): {rec:?}");
            assert_hop_skew_glitch_free(&e, "control");
            assert_eq!(num(&e, "Sheet1", 1, 3), 5.0, "control(family={family}): C1");
        }

        // Forced hand-back right after `A6`, the sixth sweep evaluation.
        let mut e = build();
        e.topo_test_hooks.force_handback_after = Some(6);
        e.evaluate_all().unwrap();
        let rec = e.last_topo_scc_record().expect("rec");
        let label = format!("handback(family={family})");
        assert_handback_record(rec, TopoFallbackReason::ForcedHandback, true, &label);
        assert_eq!(rec.sweep_evals, 6, "{label}: {rec:?}");
        assert!(is_circ(&e, "Sheet1", 6, 1), "{label}: frontier stamps A6");
        assert!(is_circ(&e, "Sheet1", 7, 1), "{label}: frontier stamps A7");
        assert_eq!(
            num(&e, "Sheet1", 1, 3),
            5.0,
            "{label}: C1 must not be served an index built from the sweep's owned array"
        );
    }
}

#[test]
fn sweep_d1_glitch_free_with_untripped_cancel_token_matches_evaluate_all() {
    for family in FAMILY_MODES {
        let cells = col_a_cells("Sheet1", 8);
        let mut plain = build_hop_skew(CyclePolicy::Error, family, HOP_SKEW_A6, false);
        let plain_res = plain.evaluate_all().unwrap();
        assert_eq!(plain_res.cycle_errors, 0);
        let plain_pub = capture_publication(&plain, &cells, Vec::new());

        let mut e = build_hop_skew(CyclePolicy::Error, family, HOP_SKEW_A6, false);
        let flag = Arc::new(AtomicBool::new(false));
        let res = e
            .evaluate_all_cancellable(crate::engine::CancelToken::from_flag(flag))
            .unwrap();
        let rec = e.last_topo_scc_record().expect("rec");
        assert!(
            !rec.request_bypassed && rec.sweep_succeeded,
            "untripped_token(family={family}): {rec:?}"
        );
        assert_eq!(res.cycle_errors, 0);
        assert_eq!(e.last_cycle_telemetry().topo_settled_sccs, 1);
        assert_hop_skew_glitch_free(&e, "untripped_token");
        assert_publication_parity(
            &format!("untripped_token(family={family})"),
            &capture_publication(&e, &cells, Vec::new()),
            &plain_pub,
        );
    }
}

#[test]
fn handback_cancel_token_tripped_mid_sweep_returns_cancelled_with_pass1_state() {
    for family in FAMILY_MODES {
        for trip_at in [1usize, 2] {
            let label = format!("trip_at={trip_at}(family={family})");
            let mut e = build_hop_skew(CyclePolicy::Error, family, HOP_SKEW_A6, false);
            let flag = Arc::new(AtomicBool::new(false));
            let hook_flag = Arc::clone(&flag);
            let evaluated_after_trip = Arc::new(AtomicUsize::new(0));
            let after_trip = Arc::clone(&evaluated_after_trip);
            e.topo_test_hooks.on_sweep_member_evaluated = Some(Arc::new(move |k| {
                if k == trip_at {
                    hook_flag.store(true, Ordering::SeqCst);
                } else if k > trip_at {
                    after_trip.fetch_add(1, Ordering::SeqCst);
                }
            }));
            let commits = Arc::new(AtomicUsize::new(0));
            let commits_seen = Arc::clone(&commits);
            e.topo_test_hooks.on_after_member_commit = Some(Arc::new(move |n| {
                commits_seen.store(n, Ordering::SeqCst);
            }));

            let err = e
                .evaluate_all_cancellable(crate::engine::CancelToken::from_flag(Arc::clone(&flag)))
                .unwrap_err();
            assert_eq!(err.kind, ExcelErrorKind::Cancelled, "{label}: {err:?}");

            let rec = e.last_topo_scc_record().expect("rec").clone();
            assert_handback_record(&rec, TopoFallbackReason::Cancelled, trip_at > 1, &label);
            assert_eq!(rec.sweep_evals, trip_at, "{label}: {rec:?}");
            assert_eq!(
                commits.load(Ordering::SeqCst),
                trip_at - 1,
                "{label}: the member evaluated across the trip must not commit"
            );
            assert_eq!(
                evaluated_after_trip.load(Ordering::SeqCst),
                0,
                "{label}: no sweep evaluation after the trip"
            );
            // The frontier's first cancellation check failed the request
            // before any settle pass: pass 1's values stand (the rollback
            // oracle above checks the full post-pass-1 state).
            for r in 1..=5 {
                assert_ne!(
                    e.get_cell_value("Sheet1", r, 1),
                    Some(LiteralValue::Number(10.0)),
                    "{label}: A{r} must keep its post-pass-1 value"
                );
            }
            assert_eq!(num(&e, "Sheet1", 6, 1), 50.0, "{label}: A6 post-pass-1");
            assert_eq!(num(&e, "Sheet1", 7, 1), 50.0, "{label}: A7 post-pass-1");
            assert_eq!(num(&e, "Sheet1", 8, 1), 10.0, "{label}: A8 post-pass-1");

            // Members stay dirty: a retry without a token settles normally.
            // (It starts from the post-pass-1 values, so its own pass 1 may
            // already be consistent and need no sweep.)
            e.topo_test_hooks.on_sweep_member_evaluated = None;
            e.topo_test_hooks.on_after_member_commit = None;
            let res = e.evaluate_all().unwrap();
            assert_eq!(res.cycle_errors, 0, "{label}: retry");
            let retry = e.last_topo_scc_record().expect("retry rec");
            assert!(
                retry.bypass_reason.is_none() && retry.fallback_reason.is_none(),
                "{label}: retry must neither bypass nor hand back: {retry:?}"
            );
            assert_hop_skew_glitch_free(&e, &format!("{label}: retry"));
        }
    }
}

/// Vertex ids of the hop-skew group's members `A1:A8`.
fn hop_skew_member_vertices<R: EvaluationContext>(e: &Engine<R>) -> Vec<VertexId> {
    let sid = e.graph.sheet_id("Sheet1").unwrap();
    (0..8)
        .map(|r| {
            e.graph
                .get_vertex_id_for_address(&CellRef::new_absolute(sid, r, 0))
                .expect("member vertex")
        })
        .collect()
}

#[test]
fn sweep_cancel_after_last_member_poll_keeps_settled_values_like_completed_frontier_passes() {
    // The token trips from the commit hook of the sixth and last sweep
    // evaluation (`A6`), after the sweep's last cancellation poll. The sweep
    // settles and drops its undo log; the post-work boundary then fails the
    // request with the settled values standing and the group unfinalised,
    // which is the state a frontier leaves when cancellation arrives after
    // its last completed pass.
    for family in FAMILY_MODES {
        let label = format!("final_commit_trip(family={family})");
        let mut e = build_hop_skew(CyclePolicy::Error, family, HOP_SKEW_A6, false);
        let members = hop_skew_member_vertices(&e);
        let flag = Arc::new(AtomicBool::new(false));
        let hook_flag = Arc::clone(&flag);
        e.topo_test_hooks.on_after_member_commit = Some(Arc::new(move |n| {
            if n == 6 {
                hook_flag.store(true, Ordering::SeqCst);
            }
        }));

        let err = e
            .evaluate_all_cancellable(crate::engine::CancelToken::from_flag(Arc::clone(&flag)))
            .unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Cancelled, "{label}: {err:?}");
        let rec = e.last_topo_scc_record().expect("rec");
        assert!(rec.sweep_succeeded, "{label}: {rec:?}");
        assert_eq!(
            rec.sweep_evals, 6,
            "{label}: the trip follows the last evaluation"
        );

        // Completed work stands: the sweep's settled values are published.
        assert_hop_skew_glitch_free(&e, &label);
        // The group is not finalised: every member stays dirty for the retry
        // and none holds a current-value attestation.
        let dirty = e.debug_dirty_vertices();
        let host = e.graph.authority_host();
        for v in &members {
            assert!(dirty.contains(v), "{label}: member {v:?} must stay dirty");
            assert!(
                host.committed_observed(*v).is_none(),
                "{label}: member {v:?} must not be attested"
            );
        }

        // The retry re-evaluates the group and publishes the same values.
        e.topo_test_hooks.on_after_member_commit = None;
        let res = e.evaluate_all().unwrap();
        assert_eq!(res.cycle_errors, 0, "{label}: retry");
        assert_hop_skew_glitch_free(&e, &format!("{label}: retry"));
        let dirty = e.debug_dirty_vertices();
        assert!(
            members.iter().all(|v| !dirty.contains(v)),
            "{label}: the retry finalises the group"
        );
    }
}

#[test]
fn handback_targeted_active_token_cancel_returns_at_once_with_pass1_state() {
    // A targeted request carries its token only in the engine's active token
    // and hands the SCC task no flag of its own, so the frontier's
    // pass-boundary check cannot see it. A trip during the sweep must still
    // fail the request at once, with the post-pass-1 state standing: no
    // settle pass, and no `#CIRC!` on the hop-skew group's `A6:A7`.
    for family in FAMILY_MODES {
        let label = format!("targeted_trip(family={family})");
        let mut e = build_hop_skew(CyclePolicy::Error, family, HOP_SKEW_A6, false);
        let members = hop_skew_member_vertices(&e);
        let token = crate::engine::CancelToken::new();
        let hook_token = token.clone();
        e.topo_test_hooks.on_sweep_member_evaluated = Some(Arc::new(move |k| {
            if k == 2 {
                hook_token.cancel();
            }
        }));
        let target = crate::engine::EvaluationTarget::Cell {
            sheet: "Sheet1".to_string(),
            row: 7,
            col: 1,
        };
        let err = e
            .evaluate_targets_with_options(
                std::slice::from_ref(&target),
                crate::engine::TargetEvalOptions {
                    cancel: Some(token),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Cancelled, "{label}: {err:?}");

        let rec = e.last_topo_scc_record().expect("rec").clone();
        assert_handback_record(&rec, TopoFallbackReason::Cancelled, true, &label);
        // Against the post-pass-1 oracle: every member still holds its
        // pass-1 value after the request returned.
        let oracle = rec.rollback_oracle_before.as_ref().expect("oracle");
        for (r, expected) in oracle.task.last_value.iter().enumerate() {
            let stored = e
                .get_stored_cell_value("Sheet1", r as u32 + 1, 1)
                .as_ref()
                .map(RawLiteralValue::from_literal);
            assert_eq!(
                stored.as_ref(),
                Some(expected),
                "{label}: A{} must keep its post-pass-1 value",
                r + 1
            );
        }
        assert!(
            !is_circ(&e, "Sheet1", 6, 1),
            "{label}: no settle pass may stamp A6"
        );
        assert!(
            !is_circ(&e, "Sheet1", 7, 1),
            "{label}: no settle pass may stamp A7"
        );
        let dirty = e.debug_dirty_vertices();
        assert!(
            members.iter().all(|v| dirty.contains(v)),
            "{label}: members stay dirty for the retry"
        );
    }
}

#[test]
fn handback_for_a_live_cycle_after_a_targeted_trip_returns_cancelled_with_pass1_state() {
    // R2: during the sweep, `A2`'s commit (the second) opens a back edge
    // `A2 -> A4`, and reclassification finds the live cycle `A2 -> A4 -> A3`.
    // The active-only token of a targeted request trips from that commit
    // hook, after the member poll, so the sweep hands back for the live
    // cycle, not for the cancellation. The request must still fail at once
    // with the post-pass-1 state standing: no frontier pass, no `#CIRC!`.
    for family in FAMILY_MODES {
        let label = format!("live_cycle_after_trip(family={family})");
        let mut e = build_r2(CyclePolicy::Error, family);
        let sid = e.graph.sheet_id("Sheet1").unwrap();
        let members: Vec<VertexId> = (0..5)
            .map(|r| {
                e.graph
                    .get_vertex_id_for_address(&CellRef::new_absolute(sid, r, 0))
                    .expect("member vertex")
            })
            .collect();
        let token = crate::engine::CancelToken::new();
        let hook_token = token.clone();
        e.topo_test_hooks.on_after_member_commit = Some(Arc::new(move |n| {
            if n == 2 {
                hook_token.cancel();
            }
        }));
        let target = crate::engine::EvaluationTarget::Cell {
            sheet: "Sheet1".to_string(),
            row: 4,
            col: 1,
        };
        let err = e
            .evaluate_targets_with_options(
                std::slice::from_ref(&target),
                crate::engine::TargetEvalOptions {
                    cancel: Some(token),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Cancelled, "{label}: {err:?}");

        let rec = e.last_topo_scc_record().expect("rec").clone();
        assert_handback_record(&rec, TopoFallbackReason::LiveCycleMidSweep, true, &label);
        assert_eq!(
            rec.sweep_evals, 2,
            "{label}: the trip followed A2's commit: {rec:?}"
        );
        let oracle = rec.rollback_oracle_before.as_ref().expect("oracle");
        for (r, expected) in oracle.task.last_value.iter().enumerate() {
            let stored = e
                .get_stored_cell_value("Sheet1", r as u32 + 1, 1)
                .as_ref()
                .map(RawLiteralValue::from_literal);
            assert_eq!(
                stored.as_ref(),
                Some(expected),
                "{label}: A{} must keep its post-pass-1 value",
                r + 1
            );
        }
        for r in 1..=5 {
            assert!(
                !is_circ(&e, "Sheet1", r, 1),
                "{label}: no frontier pass may stamp A{r}"
            );
        }
        let dirty = e.debug_dirty_vertices();
        assert!(
            members.iter().all(|v| dirty.contains(v)),
            "{label}: members stay dirty for the retry"
        );
    }
}

#[test]
fn handback_discards_a_function_limit_trip_latched_only_by_the_sweep() {
    // With a caller token, `REGEXEXTRACT` refuses an oversized search and
    // latches a work-limit trip although the token itself never trips. The
    // hop-skew group's `A6` reaches that search only once `A2` and `A5`
    // agree at 10, which only the sweep sees; the frontier stamps `A6:A7`
    // mid-wave and never makes the call. The sweep hands back on the trip,
    // and the trip must not survive the rollback to fail the request.
    const A6: &str = r#"=IF(A2=A5,IF(A5=10,LEN(REGEXEXTRACT(REPT("a",32767),"(?:a{1,100}){1,100}b"))*0+50,50),A7)"#;
    for family in FAMILY_MODES {
        let label = format!("sweep_only_regex(family={family})");
        let cells = col_a_cells("Sheet1", 8);
        let mut e = build_hop_skew(CyclePolicy::Error, family, A6, false);
        let token = crate::engine::CancelToken::new();
        let res = e
            .evaluate_all_cancellable(token.clone())
            .unwrap_or_else(|err| panic!("{label}: the request must not fail: {err:?}"));
        assert!(!token.is_cancelled(), "{label}");
        let rec = e.last_topo_scc_record().expect("rec");
        assert_handback_record(rec, TopoFallbackReason::EvalBudget, true, &label);
        assert_eq!(
            rec.sweep_evals, 6,
            "{label}: the refused search ran in A6: {rec:?}"
        );

        // The frontier's own result, as with a forced frontier.
        assert_eq!(res.cycle_errors, 1, "{label}");
        assert!(is_circ(&e, "Sheet1", 6, 1), "{label}: A6");
        assert!(is_circ(&e, "Sheet1", 7, 1), "{label}: A7");
        let mut f = build_hop_skew(CyclePolicy::Error, family, A6, false);
        f.topo_test_hooks.force_frontier = true;
        f.topo_test_hooks.verify_rollback_oracle = false;
        f.evaluate_all_cancellable(crate::engine::CancelToken::new())
            .unwrap();
        assert_eq!(
            capture_publication(&e, &cells, Vec::new()).values,
            capture_publication(&f, &cells, Vec::new()).values,
            "{label}: values must equal the forced frontier"
        );
    }
}

#[test]
fn bypass_deadline_budget_keeps_frontier_result_on_glitch_shape() {
    for family in FAMILY_MODES {
        let mut e = build_hop_skew(CyclePolicy::Error, family, HOP_SKEW_A6, false);
        let mut b = e.evaluation_resource_budgets().clone();
        b.deadline.max_elapsed = Some(Duration::from_secs(60));
        e.set_evaluation_resource_budgets(b);
        let res = e.evaluate_all().unwrap();
        let rec = e.last_topo_scc_record().expect("rec");
        assert!(
            rec.request_bypassed && !rec.gate_ran,
            "deadline(family={family}): {rec:?}"
        );
        assert_eq!(
            rec.bypass_reason,
            Some(TopoBypassReason::DeadlineOrWorkLimit)
        );
        assert_eq!(e.last_cycle_telemetry().topo_settled_sccs, 0);
        // The frontier's mid-wave verdict, as before the sweep existed.
        assert_eq!(res.cycle_errors, 1);
        assert!(is_circ(&e, "Sheet1", 6, 1));
        assert!(is_circ(&e, "Sheet1", 7, 1));

        let mut f = build_hop_skew(CyclePolicy::Error, family, HOP_SKEW_A6, false);
        f.topo_test_hooks.force_frontier = true;
        f.evaluate_all().unwrap();
        let cells = col_a_cells("Sheet1", 8);
        assert_eq!(
            capture_publication(&e, &cells, Vec::new()).values,
            capture_publication(&f, &cells, Vec::new()).values,
            "deadline(family={family}): values must equal the forced frontier"
        );
    }
}

#[test]
fn sweep_d1_glitch_free_matches_excel_while_forced_frontier_stamps_circ() {
    for family in FAMILY_MODES {
        // 1. Hop-skew cycle under Error & Iterate: sweep -> Excel glitch-free (50, 50), phantom, not redirtied!
        for policy in [
            CyclePolicy::Error,
            CyclePolicy::Iterate {
                max_iterations: 4,
                max_change: 0.001,
            },
            CyclePolicy::Iterate {
                max_iterations: 100,
                max_change: 0.001,
            },
        ] {
            let mut e = build_hop_skew(policy, family, HOP_SKEW_A6, false);
            let res = e.evaluate_all().unwrap();
            let t = e.last_cycle_telemetry();
            let rec = e.last_topo_scc_record().expect("rec");
            assert!(rec.sweep_succeeded, "hop_skew({policy:?}): {rec:?}");
            assert_eq!(res.cycle_errors, 0);
            assert_eq!(t.topo_settled_sccs, 1);
            assert_eq!(t.phantom_sccs, 1);
            assert_eq!(t.iterated_sccs, 0);
            assert!(!e.debug_has_pending_iterative_redirty());
            for r in 1..=5 {
                assert_eq!(num(&e, "Sheet1", r, 1), 10.0);
            }
            assert_eq!(num(&e, "Sheet1", 6, 1), 50.0);
            assert_eq!(num(&e, "Sheet1", 7, 1), 50.0);
            assert_eq!(num(&e, "Sheet1", 8, 1), 10.0);
        }
        // Forced frontier control still gives #CIRC! under Error
        {
            let mut f = build_hop_skew(CyclePolicy::Error, family, HOP_SKEW_A6, false);
            f.topo_test_hooks.force_frontier = true;
            let fres = f.evaluate_all().unwrap();
            assert_eq!(fres.cycle_errors, 1);
            assert!(is_circ(&f, "Sheet1", 6, 1));
            assert!(is_circ(&f, "Sheet1", 7, 1));
        }

        // 2. Hop-skew IFERROR spill: sweep -> Excel glitch-free (1, 1), zero spills; forced frontier -> #CIRC!
        {
            let mut e = build_hop_skew(
                CyclePolicy::Error,
                family,
                "=IFERROR(1/(1-(A2-A5)/10),INDEX($D$1:$E$2,0,0))",
                true,
            );
            let res = e.evaluate_all().unwrap();
            let rec = e.last_topo_scc_record().expect("rec");
            assert!(rec.sweep_succeeded, "hop_skew_spill: {rec:?}");
            assert_eq!(res.cycle_errors, 0);
            assert_eq!(e.last_cycle_telemetry().topo_settled_sccs, 1);
            assert_eq!(num(&e, "Sheet1", 6, 1), 1.0);
            assert_eq!(num(&e, "Sheet1", 7, 1), 1.0);
            assert!(e.debug_spill_registrations().is_empty());

            let mut f = build_hop_skew(
                CyclePolicy::Error,
                family,
                "=IFERROR(1/(1-(A2-A5)/10),INDEX($D$1:$E$2,0,0))",
                true,
            );
            f.topo_test_hooks.force_frontier = true;
            let fres = f.evaluate_all().unwrap();
            assert_eq!(fres.cycle_errors, 1);
            assert!(is_circ(&f, "Sheet1", 6, 1));
            assert!(is_circ(&f, "Sheet1", 7, 1));
        }
    }
}

struct XorShift64(u64);

impl XorShift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn usize_below(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

#[test]
fn sweep_differential_corpus_200_seeded_groups() {
    let mut swept_identical = 0usize;
    let mut handed_back_identical = 0usize;
    let mut bypassed_identical = 0usize;
    let mut glitch_only_diffs = 0usize;

    for seed in 1..=200u64 {
        let mut rng = XorShift64(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5_5A5A);
        let n = 4 + rng.usize_below(4); // 4..=7 members
        let policy = if seed % 4 == 0 {
            CyclePolicy::Iterate {
                max_iterations: 20,
                max_change: 0.001,
            }
        } else {
            CyclePolicy::Error
        };

        let mut formulas = Vec::with_capacity(n);
        for i in 0..n {
            let next = ((i + 1) % n) + 1;
            let other = ((i + 2 + rng.usize_below(n - 1)) % n) + 1;
            let other = if other == i + 1 { next } else { other };
            let kind = rng.usize_below(6);
            let f = match kind {
                // Static cycle link with guarded branch onto constant or another member
                0 => format!("=IF(A{next}>0,A{other}+1,{})", (seed % 5) + 1),
                1 => format!("=IF(TRUE,A{next}+1,A{other})"),
                2 => format!("=IF(A{next}=A{other},10,A{other}+2)"),
                3 => format!("=IF(TRUE,{},A{next})", (i as u64 + 1) * 3),
                4 => format!("=IF(A{next}>5,A{other},A{next}+1)"),
                _ => format!("=IF(A{next}=0,A{other},A{next}+{})", (i % 3) + 1),
            };
            formulas.push(f);
        }

        let build = |force_frontier: bool| {
            let mut e = mk_engine(policy, false);
            e.topo_test_hooks.force_frontier = force_frontier;
            e.topo_test_hooks.verify_rollback_oracle = !force_frontier;
            for (idx, f) in formulas.iter().enumerate() {
                set_f(&mut e, "Sheet1", (idx + 1) as u32, 1, f);
            }
            e
        };

        let cells = col_a_cells("Sheet1", n as u32);
        let mut ep = build(false);
        let mut ef = build(true);
        let (_, dp) = ep.evaluate_all_with_delta().unwrap();
        let (_, df) = ef.evaluate_all_with_delta().unwrap();

        let sp = capture_publication(&ep, &cells, dp.changed_cells);
        let sf = capture_publication(&ef, &cells, df.changed_cells);

        let rec = ep.last_topo_scc_record();
        match rec {
            Some(r) if r.sweep_attempted && !r.sweep_succeeded => {
                assert!(
                    r.rollback_oracle_checked && r.rollback_oracle_diff.is_none(),
                    "seed {seed}: rollback oracle failed: {r:?}"
                );
                assert_publication_parity(&format!("corpus_seed_{seed}_handback"), &sp, &sf);
                handed_back_identical += 1;
            }
            Some(r) if r.sweep_succeeded => {
                if sp.telemetry.phantom_sccs == sf.telemetry.phantom_sccs
                    && sf.telemetry.phantom_sccs == 1
                    && sf.telemetry.iterated_sccs == 0
                {
                    // Both ended phantom -> values must be identical!
                    assert_eq!(
                        sp.values, sf.values,
                        "seed {seed}: both phantom but values differ! formulas={formulas:?}"
                    );
                    swept_identical += 1;
                } else {
                    // Candidate settled glitch-free while frontier hit a glitch cycle / iteration:
                    // verify candidate's result is a genuine fully-consistent acyclic fixed point
                    // (a forced-frontier re-eval starting from candidate's settled values takes
                    // 1 pass, witnesses 0 live cycles, and changes 0 values!).
                    assert_eq!(sp.telemetry.phantom_sccs, 1, "seed {seed}");
                    assert_eq!(sp.telemetry.circ_cells_stamped, 0, "seed {seed}");
                    let sid = ep.graph.sheet_id("Sheet1").unwrap();
                    for idx in 0..n {
                        if let Some(vid) = ep
                            .graph
                            .get_vertex_id_for_address(&CellRef::new_absolute(sid, idx as u32, 0))
                        {
                            ep.graph.debug_mark_dirty(vid);
                        }
                    }
                    ep.topo_test_hooks.force_frontier = true;
                    let (_, d_check) = ep.evaluate_all_with_delta().unwrap();
                    let t_check = ep.last_cycle_telemetry();
                    assert_eq!(
                        t_check.phantom_sccs, 1,
                        "seed {seed}: settled state not acyclic"
                    );
                    assert_eq!(
                        t_check.live_cycles_witnessed, 0,
                        "seed {seed}: settled state cyclic"
                    );
                    assert_eq!(
                        t_check.settle_passes_total, 1,
                        "seed {seed}: settled state not fixed point"
                    );
                    assert!(
                        d_check.changed_cells.is_empty(),
                        "seed {seed}: settled state changed on re-eval"
                    );
                    glitch_only_diffs += 1;
                }
            }
            _ => {
                assert_publication_parity(&format!("corpus_seed_{seed}_bypass"), &sp, &sf);
                bypassed_identical += 1;
            }
        }
    }

    eprintln!(
        "[scc_topo_settle differential corpus 200 seeds] swept_identical={swept_identical} \
         handed_back_identical={handed_back_identical} bypassed_identical={bypassed_identical} \
         glitch_only_diffs={glitch_only_diffs}"
    );
    assert_eq!(
        swept_identical + handed_back_identical + bypassed_identical + glitch_only_diffs,
        200
    );
    assert!(
        swept_identical > 0 && handed_back_identical > 0,
        "corpus must exercise both successful sweeps and hand-backs (swept={swept_identical}, handback={handed_back_identical})"
    );
}
