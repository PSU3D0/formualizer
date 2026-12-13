mod offset_hints;

use crate::engine::VertexId;
use crate::engine::VertexKind;
use crate::engine::arena::{AstNodeData, AstNodeId, CompactRefType, DataStore};
use crate::engine::eval::Engine;
use crate::engine::template::region::Region;
use crate::engine::used_extent::{
    ExtentPolicy, OpenRangeBounds, ResolvedExtent, resolve_used_extent_with_fallback,
};
use crate::traits::{
    EvaluationContext, FunctionProvider, NamedRangeResolver, Range, RangeResolver,
    ReferenceResolver, Resolver, SourceResolver, Table, TableResolver,
};
use formualizer_common::{ExcelError, LiteralValue};
use formualizer_parse::parser::{ReferenceType, TableReference};
use offset_hints::OffsetHints;
use rustc_hash::{FxHashMap, FxHashSet};
use std::sync::Mutex;

use crate::interpreter::{Interpreter, ResolvedFunctions};

const PARALLEL_PROBE_BATCH: usize = 4096;

fn can_probe_on_worker(
    node: AstNodeId,
    store: &DataStore,
    functions: &ResolvedFunctions,
    checked: &mut FxHashMap<AstNodeId, bool>,
) -> bool {
    use crate::function::FnCaps;
    if let Some(&eligible) = checked.get(&node) {
        return eligible;
    }
    let eligible = match store.get_node(node) {
        Some(AstNodeData::Literal(_) | AstNodeData::Omitted) => true,
        Some(AstNodeData::Reference { ref_type, .. }) => matches!(
            store.compact_ref(*ref_type),
            CompactRefType::Cell { .. } | CompactRefType::Range { .. }
        ),
        Some(AstNodeData::UnaryOp { expr_id, .. }) => {
            can_probe_on_worker(*expr_id, store, functions, checked)
        }
        Some(AstNodeData::BinaryOp {
            left_id, right_id, ..
        }) => {
            can_probe_on_worker(*left_id, store, functions, checked)
                && can_probe_on_worker(*right_id, store, functions, checked)
        }
        Some(AstNodeData::Function { name_id, .. }) => {
            functions
                .pure_builtin_capabilities(*name_id)
                .is_some_and(|caps| {
                    !caps.contains(FnCaps::LOCAL_ENVIRONMENT)
                    // OFFSET constructs grid references from its checked operands.
                    // Other dynamic or volatile calls can consult unwritten
                    // references or external state such as the clock.
                    && (!caps.intersects(FnCaps::DYNAMIC_DEPENDENCY | FnCaps::VOLATILE)
                        || store.resolve_ast_string(*name_id).eq_ignore_ascii_case("OFFSET"))
                })
                && store.get_args(node).is_some_and(|args| {
                    args.iter()
                        .all(|&id| can_probe_on_worker(id, store, functions, checked))
                })
        }
        Some(AstNodeData::Array { .. }) | None => false,
    };
    checked.insert(node, eligible);
    eligible
}

pub struct DynamicRefCollector<'a, R: EvaluationContext> {
    pub engine: &'a Engine<R>,
    pub current_sheet: &'a str,
    pub(crate) collected: Mutex<FxHashSet<VertexId>>,
    pub(crate) collected_regions: Mutex<FxHashSet<Region>>,
    track_regions: bool,
}

impl<'a, R: EvaluationContext> DynamicRefCollector<'a, R> {
    pub fn new(engine: &'a Engine<R>, current_sheet: &'a str) -> Self {
        Self {
            engine,
            current_sheet,
            collected: Mutex::new(FxHashSet::default()),
            collected_regions: Mutex::new(FxHashSet::default()),
            track_regions: true,
        }
    }

    fn collect_formula_vertices_in_rect(
        &self,
        sheet_name: &str,
        sr: u32,
        sc: u32,
        er: u32,
        ec: u32,
    ) {
        let Some(sheet_id) = self.engine.graph.sheet_id(sheet_name) else {
            return;
        };
        self.collect_formula_vertices_in_sheet_rect(sheet_id, sr, sc, er, ec);
    }

    fn collect_formula_vertices_in_sheet_rect(
        &self,
        sheet_id: crate::SheetId,
        sr: u32,
        sc: u32,
        er: u32,
        ec: u32,
    ) {
        let sr0 = sr.saturating_sub(1);
        let er0 = er.saturating_sub(1);
        let sc0 = sc.saturating_sub(1);
        let ec0 = ec.saturating_sub(1);
        if self.track_regions {
            self.collected_regions
                .lock()
                .unwrap()
                .insert(Region::rect(sheet_id, sr0, er0, sc0, ec0).normalized());
        }
        if self.engine.graph.sheet_index(sheet_id).is_none() {
            return;
        }

        // Scalar references (including 1x1 OFFSET results) have at most
        // one vertex. A column search would visit every cell in that column.
        if sr0 == er0 && sc0 == ec0 {
            let address = self.engine.graph.make_cell_ref_internal(sheet_id, sr0, sc0);
            if let Some(v) = self.engine.graph.get_vertex_id_for_address(&address)
                && matches!(
                    self.engine.graph.get_vertex_kind(v),
                    VertexKind::FormulaScalar | VertexKind::FormulaArray
                )
                && (self.engine.graph.is_dirty(v) || self.engine.graph.is_volatile(v))
            {
                self.collected.lock().unwrap().insert(v);
            }
            return;
        }

        let mut out = self.collected.lock().unwrap();
        for u in self
            .engine
            .graph
            .vertices_in_region(sheet_id, sr0, er0, sc0, ec0)
        {
            match self.engine.graph.get_vertex_kind(u) {
                VertexKind::FormulaScalar | VertexKind::FormulaArray
                    if (self.engine.graph.is_dirty(u) || self.engine.graph.is_volatile(u)) =>
                {
                    out.insert(u);
                }
                _ => {}
            }
        }
    }

    fn collect_formula_vertices_for_range(
        &self,
        sheet_name: &str,
        start_row: Option<u32>,
        start_col: Option<u32>,
        end_row: Option<u32>,
        end_col: Option<u32>,
    ) {
        let Some(extent) = resolve_used_extent_with_fallback(
            OpenRangeBounds {
                start_row,
                start_column: start_col,
                end_row,
                end_column: end_col,
            },
            ExtentPolicy::EvaluationCompat {
                fallback_row: None,
                fallback_column: None,
            },
            || {
                self.engine
                    .sheet_bounds(sheet_name)
                    .map(|_| self.engine.config.max_open_ended_rows)
            },
            || {
                self.engine
                    .sheet_bounds(sheet_name)
                    .map(|_| self.engine.config.max_open_ended_cols)
            },
            |first, last| self.engine.used_rows_for_columns(sheet_name, first, last),
            |first, last| self.engine.used_cols_for_rows(sheet_name, first, last),
        ) else {
            return;
        };

        self.collect_formula_vertices_in_rect(
            sheet_name,
            extent.start_row,
            extent.start_column,
            extent.end_row,
            extent.end_column,
        );
    }
}

impl<'a, R: EvaluationContext> ReferenceResolver for DynamicRefCollector<'a, R> {
    fn resolve_cell_reference(
        &self,
        sheet: Option<&str>,
        row: u32,
        col: u32,
    ) -> Result<LiteralValue, ExcelError> {
        let sheet_name = sheet.unwrap_or(self.current_sheet);
        if self.track_regions
            && let Some(sheet_id) = self.engine.graph.sheet_id(sheet_name)
        {
            self.collected_regions.lock().unwrap().insert(Region::point(
                sheet_id,
                row.saturating_sub(1),
                col.saturating_sub(1),
            ));
        }
        if let Some(vid) = self
            .engine
            .graph
            .get_vertex_id_for_address(&self.engine.graph.make_cell_ref(sheet_name, row, col))
        {
            self.collected.lock().unwrap().insert(vid);
        }
        self.engine.resolve_cell_reference(sheet, row, col)
    }
}

impl<'a, R: EvaluationContext> RangeResolver for DynamicRefCollector<'a, R> {
    fn resolve_range_reference(
        &self,
        sheet: Option<&str>,
        sr: Option<u32>,
        sc: Option<u32>,
        er: Option<u32>,
        ec: Option<u32>,
    ) -> Result<Box<dyn Range>, ExcelError> {
        let sheet_name = sheet.unwrap_or(self.current_sheet);
        self.collect_formula_vertices_for_range(sheet_name, sr, sc, er, ec);
        self.engine.resolve_range_reference(sheet, sr, sc, er, ec)
    }
}

impl<'a, R: EvaluationContext> NamedRangeResolver for DynamicRefCollector<'a, R> {
    fn resolve_named_range_reference(
        &self,
        name: &str,
    ) -> Result<Vec<Vec<LiteralValue>>, ExcelError> {
        self.engine.resolve_named_range_reference(name)
    }
}

impl<'a, R: EvaluationContext> TableResolver for DynamicRefCollector<'a, R> {
    fn resolve_table_reference(&self, tref: &TableReference) -> Result<Box<dyn Table>, ExcelError> {
        self.engine.resolve_table_reference(tref)
    }
}

impl<'a, R: EvaluationContext> SourceResolver for DynamicRefCollector<'a, R> {
    fn source_scalar_version(&self, name: &str) -> Option<u64> {
        self.engine.source_scalar_version(name)
    }
    fn resolve_source_scalar(&self, name: &str) -> Result<LiteralValue, ExcelError> {
        self.engine.resolve_source_scalar(name)
    }
    fn source_table_version(&self, name: &str) -> Option<u64> {
        self.engine.source_table_version(name)
    }
    fn resolve_source_table(&self, name: &str) -> Result<Box<dyn Table>, ExcelError> {
        self.engine.resolve_source_table(name)
    }
}

impl<'a, R: EvaluationContext> Resolver for DynamicRefCollector<'a, R> {}

impl<'a, R: EvaluationContext> FunctionProvider for DynamicRefCollector<'a, R> {
    fn planning_semantic_revision(&self) -> Option<u64> {
        self.engine.planning_semantic_revision()
    }

    fn get_function(
        &self,
        ns: &str,
        name: &str,
    ) -> Option<std::sync::Arc<dyn crate::traits::Function>> {
        self.engine.get_function(ns, name)
    }

    fn get_function_for_planning(
        &self,
        ns: &str,
        name: &str,
    ) -> Option<std::sync::Arc<dyn crate::traits::Function>> {
        self.engine.get_function_for_planning(ns, name)
    }
}

impl<'a, R: EvaluationContext> EvaluationContext for DynamicRefCollector<'a, R> {
    fn is_fixed_array_formula(&self, cell: crate::CellRef) -> bool {
        self.engine.is_fixed_array_formula(cell)
    }

    fn contextual_formula_name(
        &self,
        name: &str,
        current_sheet: &str,
    ) -> Option<(&formualizer_parse::ASTNode, Option<&str>, bool)> {
        self.engine.contextual_formula_name(name, current_sheet)
    }
    fn operation_diagnostic_collector(
        &self,
    ) -> Option<&crate::operation_diagnostics::OperationDiagnosticCollector> {
        self.engine.operation_diagnostic_collector()
    }

    fn cancellation_token(&self) -> Option<crate::engine::CancelToken> {
        self.engine.cancellation_token()
    }

    fn materialized_array_cells(&self) -> u64 {
        self.engine.materialized_array_cells()
    }

    fn materialized_array_text_bytes(&self) -> u64 {
        self.engine.materialized_array_text_bytes()
    }

    fn resolve_cell_format(
        &self,
        sheet: Option<&str>,
        row: u32,
        col: u32,
        current_sheet: &str,
    ) -> Option<crate::format::FormatId> {
        self.engine
            .resolve_cell_format(sheet, row, col, current_sheet)
    }

    fn format_class(
        &self,
        format: crate::format::FormatId,
    ) -> Option<formualizer_common::numfmt::FormatClass> {
        self.engine.format_class(format)
    }

    fn record_cell_derived_format(
        &self,
        sheet: &str,
        row: u32,
        col: u32,
        format: Option<crate::format::FormatId>,
    ) {
        self.engine
            .record_cell_derived_format(sheet, row, col, format)
    }

    fn resolve_cell_reference_value(
        &self,
        sheet: Option<&str>,
        row: u32,
        col: u32,
        current_sheet: &str,
    ) -> Result<LiteralValue, ExcelError> {
        let current_id = self
            .engine
            .graph
            .sheet_id(current_sheet)
            .ok_or_else(|| ExcelError::new(formualizer_common::ExcelErrorKind::Ref))?;
        let sheet_id = if let Some(sheet) = sheet {
            self.engine
                .graph
                .sheet_id(sheet)
                .ok_or_else(|| ExcelError::new(formualizer_common::ExcelErrorKind::Ref))?
        } else {
            current_id
        };
        self.collect_formula_vertices_in_sheet_rect(sheet_id, row, col, row, col);
        if row == 0 || col == 0 {
            return Err(ExcelError::new(formualizer_common::ExcelErrorKind::Ref));
        }
        let value = self
            .engine
            .read_cell_value(self.engine.graph.sheet_name(sheet_id), row, col)
            .unwrap_or(LiteralValue::Empty);
        Ok(value)
    }

    fn resolve_bound_cell_reference_value(
        &self,
        sheet: crate::SheetId,
        row: u32,
        col: u32,
    ) -> Option<(LiteralValue, Option<crate::format::FormatId>)> {
        let value = self.engine.read_bound_cell_formatted(sheet, row, col)?;
        self.collect_formula_vertices_in_sheet_rect(sheet, row, col, row, col);
        Some(value)
    }

    fn resolve_range_view<'c>(
        &'c self,
        reference: &ReferenceType,
        current_sheet: &str,
    ) -> Result<crate::engine::range_view::RangeView<'c>, ExcelError> {
        self.resolve_range_view_at(reference, current_sheet, None)
    }

    fn resolve_range_view_at<'c>(
        &'c self,
        reference: &ReferenceType,
        current_sheet: &str,
        current_cell: Option<crate::reference::CellRef>,
    ) -> Result<crate::engine::range_view::RangeView<'c>, ExcelError> {
        match reference {
            ReferenceType::Cell {
                sheet, row, col, ..
            } => {
                let sheet_name = sheet.as_deref().unwrap_or(current_sheet);
                self.collect_formula_vertices_in_rect(sheet_name, *row, *col, *row, *col);
            }
            ReferenceType::Range {
                sheet,
                start_row,
                start_col,
                end_row,
                end_col,
                ..
            } => {
                let sheet_name = sheet.as_deref().unwrap_or(current_sheet);
                self.collect_formula_vertices_for_range(
                    sheet_name, *start_row, *start_col, *end_row, *end_col,
                );
            }
            ReferenceType::NamedRange(name) => {
                let sid = self.engine.sheet_id(current_sheet);
                if let Some(s) = sid
                    && let Some(nr) = self.engine.graph.resolve_name_entry(name, s)
                {
                    let vid = nr.vertex;
                    self.collected.lock().unwrap().insert(vid);
                }
            }
            ReferenceType::Table(_) => {
                // Table references might be tricky, skip for now or resolve from graph if possible
            }
            _ => {}
        }

        self.engine
            .resolve_range_view_at(reference, current_sheet, current_cell)
    }

    fn resolve_spill_reference(
        &self,
        anchor: &ReferenceType,
        current_sheet: &str,
    ) -> Result<ReferenceType, ExcelError> {
        // The anchor is a dependency whether or not it currently spills.
        match anchor {
            ReferenceType::Cell {
                sheet, row, col, ..
            } => {
                let sheet_name = sheet.as_deref().unwrap_or(current_sheet);
                self.collect_formula_vertices_in_rect(sheet_name, *row, *col, *row, *col);
            }
            ReferenceType::NamedRange(name) => {
                if let Some(sheet_id) = self.engine.sheet_id(current_sheet)
                    && let Some(named) = self.engine.graph.resolve_name_entry(name, sheet_id)
                {
                    self.collected.lock().unwrap().insert(named.vertex);
                }
            }
            _ => {}
        }
        self.engine.resolve_spill_reference(anchor, current_sheet)
    }
}

pub struct RangeVirtualDepProvider;

impl RangeVirtualDepProvider {
    pub(crate) fn resolve_range<R: EvaluationContext>(
        engine: &Engine<R>,
        sheet_name: &str,
        range: &formualizer_common::SheetRangeRef<'_>,
    ) -> Option<ResolvedExtent> {
        resolve_used_extent_with_fallback(
            OpenRangeBounds {
                start_row: range.start_row.map(|bound| bound.index + 1),
                start_column: range.start_col.map(|bound| bound.index + 1),
                end_row: range.end_row.map(|bound| bound.index + 1),
                end_column: range.end_col.map(|bound| bound.index + 1),
            },
            ExtentPolicy::VirtualDependencyCompat {
                fallback_row: None,
                fallback_column: None,
            },
            || {
                engine
                    .sheet_bounds(sheet_name)
                    .map(|_| engine.config.max_open_ended_rows)
            },
            || {
                engine
                    .sheet_bounds(sheet_name)
                    .map(|_| engine.config.max_open_ended_cols)
            },
            |first, last| engine.used_rows_for_columns(sheet_name, first, last),
            |first, last| engine.used_cols_for_rows(sheet_name, first, last),
        )
    }

    #[cfg(any(test, feature = "legacy_oracle"))]
    pub fn get_virtual_deps<R: EvaluationContext>(
        engine: &Engine<R>,
        v: VertexId,
    ) -> Vec<VertexId> {
        let mut deps = Vec::new();
        if let Some(ranges) = engine.graph.get_range_dependencies(v) {
            let current_sheet_id = engine.graph.get_vertex_sheet_id(v);
            for r in ranges {
                let sheet_id = match r.sheet {
                    formualizer_common::SheetLocator::Id(id) => id,
                    _ => current_sheet_id,
                };
                let sheet_name = engine.graph.sheet_name(sheet_id);

                let Some(extent) = Self::resolve_range(engine, sheet_name, r) else {
                    continue;
                };
                let sr = extent.start_row;
                let sc = extent.start_column;
                let er = extent.end_row;
                let ec = extent.end_column;

                if engine.graph.sheet_index(sheet_id).is_some() {
                    let sr0 = sr.saturating_sub(1);
                    let er0 = er.saturating_sub(1);
                    let sc0 = sc.saturating_sub(1);
                    let ec0 = ec.saturating_sub(1);
                    for u in engine.graph.vertices_in_cols(sheet_id, sc0, ec0) {
                        let Some(pc) = engine.graph.vertex_grid_addr(u) else {
                            continue;
                        };
                        let row0 = pc.row();
                        if row0 < sr0 || row0 > er0 {
                            continue;
                        }
                        match engine.graph.get_vertex_kind(u) {
                            VertexKind::FormulaScalar | VertexKind::FormulaArray
                                if (engine.graph.is_dirty(u) || engine.graph.is_volatile(u))
                                    && u != v =>
                            {
                                deps.push(u);
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        deps
    }
}

pub struct VirtualDepBuilder<'a, R: EvaluationContext> {
    engine: &'a Engine<R>,
    offsets: OffsetHints,
    source_edges: Mutex<Vec<(VertexId, VertexId)>>,
}

impl<'a, R: EvaluationContext> VirtualDepBuilder<'a, R> {
    pub fn new(engine: &'a Engine<R>) -> Self {
        Self {
            engine,
            offsets: OffsetHints::default(),
            source_edges: Mutex::default(),
        }
    }
    pub(super) fn for_schedule(engine: &'a Engine<R>, candidates: &[VertexId]) -> Self {
        let mut builder = Self::new(engine);
        if !engine.source_probe_hints.is_empty()
            && engine.evaluation_resource_budgets() == &Default::default()
            && engine.operation_diagnostic_collector().is_none()
            && engine.cancellation_token().is_none()
            && let Some(functions) = engine.current_resolved_functions()
        {
            builder.offsets = OffsetHints::build(engine, candidates, functions);
        }
        builder
    }
    pub(super) fn into_source_edges(self) -> Vec<(VertexId, VertexId)> {
        self.source_edges.into_inner().unwrap()
    }

    fn should_probe(&self, v: VertexId, range_members: bool) -> bool {
        let graph = &self.engine.graph;
        // Probing a computed range replays its operands, including user calls.
        // The recording interpreter captures the rectangle on the first read.
        graph.is_dynamic(v)
            && (range_members
                || (graph.authority_host().observed(v).is_none()
                    && !graph.formula_view(v).is_some_and(|view| {
                        graph.data_store().ast_has_range_operator(view.template)
                    })))
    }

    fn probe(&self, reader: VertexId, functions: Option<&ResolvedFunctions>) -> Vec<VertexId> {
        let (mut baseline, _) =
            DynamicRefVirtualDepProvider::collect(self.engine, reader, functions, false);
        let Some(functions) = functions else {
            return baseline;
        };
        let extra = self
            .offsets
            .extra(self.engine, reader, functions, &baseline);
        if extra.is_empty() {
            return baseline;
        }
        self.source_edges
            .lock()
            .unwrap()
            .extend(extra.iter().map(|&v| (reader, v)));
        baseline.extend(extra);
        baseline.sort_unstable();
        baseline
    }
    /// Plan hints for `candidates`. Under `unified_authority` a compressed
    /// range read is an ordinary static edge of the relation (R-1), so the
    /// planner already orders every formula inside the range before its
    /// reader; only dynamic readers get hints (design §8.2). Enumerating the
    /// range members costs |readers| × |range formulas| hints (100M for
    /// 1,000 SUMIFS over a 100k formula column), and resolving their used
    /// extent at plan time caches it before same-pass spills commit.
    pub fn build(
        &self,
        candidates: &[VertexId],
    ) -> (
        rustc_hash::FxHashMap<VertexId, Vec<VertexId>>,
        Vec<VertexId>,
    ) {
        if let Some(deps) = self.build_parallel(candidates) {
            return (deps, Vec::new());
        }
        self.build_inner(candidates, false)
    }

    fn build_parallel(
        &self,
        candidates: &[VertexId],
    ) -> Option<FxHashMap<VertexId, Vec<VertexId>>> {
        use rayon::prelude::*;

        if candidates.len() < PARALLEL_PROBE_BATCH
            || !self.engine.diagnostic_request_active()
            || self.engine.operation_diagnostic_collector().is_some()
            || self.engine.cancellation_token().is_some()
        {
            return None;
        }
        let pool = self.engine.thread_pool()?;
        if pool.current_num_threads() < 2 {
            return None;
        }
        let functions = self.engine.current_resolved_functions()?;
        let graph = &self.engine.graph;
        let to_probe: Vec<_> = candidates
            .iter()
            .copied()
            .filter(|&v| self.should_probe(v, false))
            .collect();
        if to_probe.len() < PARALLEL_PROBE_BATCH {
            return None;
        }
        let mut deps = FxHashMap::default();
        let mut checked = FxHashMap::default();
        let probe = |v, table| {
            let reads = self.probe(v, table);
            (!reads.is_empty()).then_some((v, reads))
        };
        for batch in to_probe.chunks(PARALLEL_PROBE_BATCH) {
            // A callback in an earlier serial batch could have changed the
            // registry. Recheck before relying on the request snapshot.
            if batch.len() >= PARALLEL_PROBE_BATCH / 8
                && self.engine.current_resolved_functions().is_some()
                && batch.iter().all(|&v| {
                    graph.formula_view(v).is_some_and(|view| {
                        can_probe_on_worker(
                            view.template,
                            graph.data_store(),
                            functions,
                            &mut checked,
                        )
                    })
                })
            {
                let batch_deps: Vec<_> = pool.install(|| {
                    batch
                        .par_iter()
                        .filter_map(|&v| probe(v, Some(functions)))
                        .collect()
                });
                deps.extend(batch_deps);
            } else {
                deps.extend(
                    batch
                        .iter()
                        .filter_map(|&v| probe(v, self.engine.current_resolved_functions())),
                );
            }
        }
        Some(deps)
    }

    /// Legacy's hints, range members included: what the legacy scheduler
    /// (the test oracle) needs, since its range stripes carry no edges.
    pub fn build_with_range_members(
        &self,
        candidates: &[VertexId],
    ) -> (
        rustc_hash::FxHashMap<VertexId, Vec<VertexId>>,
        Vec<VertexId>,
    ) {
        self.build_inner(candidates, true)
    }

    fn build_inner(
        &self,
        candidates: &[VertexId],
        range_members: bool,
    ) -> (
        rustc_hash::FxHashMap<VertexId, Vec<VertexId>>,
        Vec<VertexId>,
    ) {
        let mut vdeps: rustc_hash::FxHashMap<VertexId, Vec<VertexId>> =
            rustc_hash::FxHashMap::default();

        for &v in candidates {
            // Range members are legacy's hints (its stripes carry no
            // scheduling edges): the oracle scheduler's input only.
            #[cfg(any(test, feature = "legacy_oracle"))]
            let mut deps = if range_members {
                RangeVirtualDepProvider::get_virtual_deps(self.engine, v)
            } else {
                Vec::new()
            };
            #[cfg(not(any(test, feature = "legacy_oracle")))]
            let mut deps = Vec::new();
            // Under the authority a reader with an observed read set is
            // planned from it (rdi_dyn, rectangle hints); the pre-probe is
            // for first evaluations only (design §8.2).
            if self.should_probe(v, range_members)
            {
                let dynamic_deps = self.probe(v, self.engine.current_resolved_functions());
                if deps.is_empty() {
                    deps = dynamic_deps;
                } else {
                    deps.extend(dynamic_deps);
                }
            }
            deps.sort_unstable();
            deps.dedup();

            if !deps.is_empty() {
                vdeps.insert(v, deps);
            }
        }
        (vdeps, Vec::new())
    }
}

pub struct DynamicRefVirtualDepProvider;

impl DynamicRefVirtualDepProvider {
    fn collect<R: EvaluationContext>(
        engine: &Engine<R>,
        v: VertexId,
        functions: Option<&ResolvedFunctions>,
        track_regions: bool,
    ) -> (Vec<VertexId>, Vec<Region>) {
        if !engine.graph.is_dynamic(v) {
            return (Vec::new(), Vec::new());
        }
        let Some(view) = engine.graph.formula_view(v) else {
            return (Vec::new(), Vec::new());
        };
        let sheet_id = engine.graph.get_vertex_sheet_id(v);
        let sheet_name = engine.graph.sheet_name(sheet_id);
        // Discovery can select branches from retained, dirty precedent values.
        // Count that physical work as speculative inside a request; public
        // dependency queries outside a request must not mutate its last report.
        let _diagnostics = engine.operation_diagnostic_collector().map(|collector| {
            collector.scope(if engine.diagnostic_request_active() {
                crate::operation_diagnostics::Mode::Speculative
            } else {
                crate::operation_diagnostics::Mode::Suppressed
            })
        });
        let mut collector = DynamicRefCollector::new(engine, sheet_name);
        collector.track_regions = track_regions;
        let cell_ref = engine
            .graph
            .get_cell_ref(v)
            .unwrap_or_else(|| engine.graph.make_cell_ref(sheet_name, 0, 0));
        // Public queries can run without a current request snapshot.
        let interpreter = Interpreter::new_with_cell(&collector, sheet_name, cell_ref);
        let interpreter = match functions {
            Some(table) => interpreter.with_resolved_functions(table),
            None => interpreter,
        };
        let _ = interpreter.evaluate_formula_view(
            view,
            engine.graph.data_store(),
            engine.graph.sheet_reg(),
        );
        let mut deps = collector
            .collected
            .into_inner()
            .unwrap()
            .into_iter()
            .filter(|&dependency| dependency != v)
            .collect::<Vec<_>>();
        deps.sort_unstable();
        let mut regions = Vec::from_iter(collector.collected_regions.into_inner().unwrap());
        regions.sort_by_key(|region| {
            let (rows, cols) = region.axis_ranges();
            (region.sheet_id(), rows.query_bounds(), cols.query_bounds())
        });
        (deps, regions)
    }

    pub fn get_virtual_deps<R: EvaluationContext>(
        engine: &Engine<R>,
        v: VertexId,
    ) -> Vec<VertexId> {
        Self::collect(engine, v, engine.current_resolved_functions(), false).0
    }

    pub(crate) fn get_virtual_regions<R: EvaluationContext>(
        engine: &Engine<R>,
        v: VertexId,
    ) -> Vec<Region> {
        Self::collect(engine, v, engine.current_resolved_functions(), true).1
    }
}

#[cfg(test)]
mod tests {
    use super::{DynamicRefVirtualDepProvider, PARALLEL_PROBE_BATCH};
    use crate::engine::{Engine, EvalConfig, FormulaIngestBatch, FormulaIngestRecord};
    use crate::test_workbook::TestWorkbook;

    /// The query is public and may run before any evaluation request has
    /// refreshed the per-request function table.
    #[test]
    fn virtual_deps_before_any_evaluation_request() {
        crate::builtins::load_builtins();
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine.add_sheet("S").expect("sheet");
        engine
            .set_cell_formula("S", 1, 1, formualizer_parse::parse("=42").expect("parse"))
            .expect("A1");
        engine
            .set_cell_formula(
                "S",
                1,
                2,
                formualizer_parse::parse("=INDIRECT(\"A1\")+0").expect("parse"),
            )
            .expect("B1");
        let found: usize = engine
            .evaluation_vertices()
            .into_iter()
            .map(|v| DynamicRefVirtualDepProvider::get_virtual_deps(&engine, v).len())
            .sum();
        assert!(
            found > 0,
            "INDIRECT's target must be found before the first request"
        );
    }

    #[test]
    fn scalar_offset_probe_does_not_scan_its_column() {
        crate::builtins::load_builtins();
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine.add_sheet("S").unwrap();
        for row in 1..=64 {
            engine
                .set_cell_formula("S", row, 1, formualizer_parse::parse("=42").unwrap())
                .unwrap();
        }
        engine
            .set_cell_formula(
                "S",
                1,
                2,
                formualizer_parse::parse("=OFFSET(A1,31,0)").unwrap(),
            )
            .unwrap();
        let vertex = |row, col| {
            let address = engine.graph.make_cell_ref("S", row, col);
            engine.graph.get_vertex_id_for_address(&address).unwrap()
        };
        let reader = vertex(1, 2);
        let target = vertex(32, 1);
        engine.graph.reset_sheet_index_query_stats();
        let (deps, regions) = DynamicRefVirtualDepProvider::collect(&engine, reader, None, true);
        assert_eq!(deps, vec![target]);
        assert_eq!(
            regions,
            vec![super::Region::point(
                engine.graph.sheet_id("S").unwrap(),
                31,
                0
            )]
        );
        assert_eq!(engine.graph.sheet_index_query_stats().values_visited, 0);
    }

    #[test]
    fn parallel_offset_previews_keep_runtime_precedents() {
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel: true,
                max_threads: Some(2),
                enable_virtual_dep_telemetry: true,
                ..EvalConfig::default()
            },
        );
        engine.add_sheet("S").unwrap();
        let parse = |formula| formualizer_parse::parse(formula).unwrap();
        engine.set_cell_formula("S", 1, 1, parse("=42")).unwrap();
        let template = engine.intern_formula_ast(&parse("=IF(FALSE,0,OFFSET($A$1,0,0))"));
        let last_row = PARALLEL_PROBE_BATCH as u32;
        let mut formulas = vec![FormulaIngestRecord::new(1, 2, template, None)];
        formulas.extend(
            (2..=last_row).map(|row| FormulaIngestRecord::member(row, 2, template, (0, 1))),
        );
        engine
            .ingest_formula_batches(vec![FormulaIngestBatch::new("S", formulas)])
            .unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("S", last_row, 2),
            Some(formualizer_common::LiteralValue::Number(42.0))
        );
        let telemetry = engine.last_virtual_dep_telemetry();
        assert_eq!(telemetry.vdeps_edges_total, PARALLEL_PROBE_BATCH);
        assert_eq!(telemetry.replan_iterations, 0);
    }
}
