//! What-if evaluation uses a request-local read overlay. Formula values computed
//! for a trial never enter the live graph, Arrow store, or derived-format cache.
use super::*;
use crate::arrow_store::ArrowSheet;
use crate::engine::live_edges::TrialContext;
use crate::engine::range_view::{TrialPatch, TrialPoints};
use crate::traits::{CalcValue, EvaluationContext};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(in crate::engine) struct DataTableTrial<'a> {
    parent: Option<&'a Self>,
    inputs: smallvec::SmallVec<[(CellRef, LiteralValue); 2]>,
    values: Mutex<FxHashMap<CellRef, Option<LiteralValue>>>,
    snapshots: Arc<TrialSnapshots>,
    depth: usize,
    active_reads: AtomicUsize,
}

/// Owned trial ranges and the public `sheet()` of projections need a complete
/// patched sheet. Reuse one once all views of it have been dropped. Keep room
/// for alternating model and input sheets without retaining a copy of every
/// sheet a trial might visit.
const MAX_TRIAL_SNAPSHOTS: usize = 2;

struct TrialSnapshot {
    sheet: Arc<ArrowSheet>,
    changed: FxHashSet<usize>,
}

/// A trial's recycle slots: patched full copies of live sheets, shared by
/// owned trial ranges and the lazy public backings of sparse projections.
#[derive(Default)]
pub(in crate::engine) struct TrialSnapshots(Mutex<FxHashMap<SheetId, TrialSnapshot>>);

/// Where a sparse projection builds its public backing: the slots of the
/// trial that made it, for the live sheet it reads.
pub(in crate::engine) struct TrialRecycle {
    pub(in crate::engine) snapshots: Arc<TrialSnapshots>,
    pub(in crate::engine) id: SheetId,
}

impl TrialSnapshots {
    /// A copy of `base`: a free recycled copy with every earlier patch
    /// undone, else a new clone. The returned set is empty; the caller records
    /// in it the columns it patches, for the next reuse to restore.
    fn checkout(
        &self,
        live: Option<SheetId>,
        base: &ArrowSheet,
        #[cfg(any(test, feature = "test-support"))] work: Option<
            &super::trial_range_work::TrialRangeCounter,
        >,
    ) -> (ArrowSheet, FxHashSet<usize>) {
        // No lock during demand reads. Retained views (including subviews)
        // keep their own immutable sheet, so a busy backing is a cache miss.
        let saved = live.and_then(|id| self.0.lock().unwrap().remove(&id));
        #[cfg(any(test, feature = "test-support"))]
        let busy = saved.is_some();
        if let Some(TrialSnapshot { sheet, mut changed }) = saved
            && let Ok(mut sheet) = Arc::try_unwrap(sheet)
        {
            #[cfg(any(test, feature = "test-support"))]
            if let Some(work) = work {
                work.recycled_sheets.fetch_add(1, Ordering::Relaxed);
                work.restored_columns
                    .fetch_add(changed.len() as u64, Ordering::Relaxed);
            }
            // Undo *all* prior patches. A later view may widen into any of them.
            for col in changed.drain() {
                sheet.columns[col] = base.columns[col].clone();
            }
            return (sheet, changed);
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(work) = work {
            work.full_sheet_clones.fetch_add(1, Ordering::Relaxed);
            work.cloned_column_slots
                .fetch_add(base.columns.len() as u64, Ordering::Relaxed);
            if busy {
                work.busy_clones.fetch_add(1, Ordering::Relaxed);
            }
        }
        (base.clone(), FxHashSet::default())
    }

    /// Keep `sheet` for reuse once its views are gone, if a slot is free.
    fn admit(
        &self,
        id: SheetId,
        base: &ArrowSheet,
        sheet: &Arc<ArrowSheet>,
        changed: FxHashSet<usize>,
        #[cfg(any(test, feature = "test-support"))] work: Option<
            &super::trial_range_work::TrialRangeCounter,
        >,
    ) {
        // Growth can change every column's last chunk. Recycle only stable
        // snapshots of the engine's immutable store, never temporary arrays.
        if sheet.nrows != base.nrows || sheet.columns.len() != base.columns.len() {
            return;
        }
        let mut snapshots = self.0.lock().unwrap();
        if snapshots.len() < MAX_TRIAL_SNAPSHOTS {
            #[cfg(any(test, feature = "test-support"))]
            if let Some(work) = work {
                work.recycle_admissions.fetch_add(1, Ordering::Relaxed);
            }
            snapshots.insert(
                id,
                TrialSnapshot {
                    sheet: sheet.clone(),
                    changed,
                },
            );
        } else {
            #[cfg(any(test, feature = "test-support"))]
            if let Some(work) = work {
                work.capacity_rejections.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl TrialRecycle {
    /// Write a projection's trial points over a recycled or cloned copy of
    /// `base`. Their order does not matter: admission keeps them out of chunks
    /// with user fragments, so each write only sets its own point.
    pub(in crate::engine) fn materialize(
        &self,
        base: &ArrowSheet,
        points: &TrialPoints,
        #[cfg(any(test, feature = "test-support"))] work: Option<
            &super::trial_range_work::TrialRangeCounter,
        >,
    ) -> Arc<ArrowSheet> {
        let (mut sheet, mut changed) = self.snapshots.checkout(
            Some(self.id),
            base,
            #[cfg(any(test, feature = "test-support"))]
            work,
        );
        for (&(col, chunk), layer) in points {
            changed.insert(col);
            let start = base.chunk_starts[chunk];
            for (&off, value) in layer.iter_points() {
                sheet.set_sparse_overlay_value(start + off, col, value.clone());
            }
        }
        let sheet = Arc::new(sheet);
        self.snapshots.admit(
            self.id,
            base,
            &sheet,
            changed,
            #[cfg(any(test, feature = "test-support"))]
            work,
        );
        sheet
    }
}

enum OwnedFallback {
    Backing,
    Bounds,
    MissingChunk,
    UserFragments,
}

fn check_patch_chunks(
    sheet: &ArrowSheet,
    col: u32,
    start: u32,
    end: u32,
) -> Result<(), OwnedFallback> {
    let col = sheet
        .columns
        .get(col as usize)
        .ok_or(OwnedFallback::Bounds)?;
    let (first, _) = sheet
        .chunk_of_row(start as usize)
        .ok_or(OwnedFallback::Bounds)?;
    let (last, _) = sheet
        .chunk_of_row(end as usize)
        .ok_or(OwnedFallback::Bounds)?;
    for chunk in first..=last {
        let chunk = col.chunk(chunk).ok_or(OwnedFallback::MissingChunk)?;
        // A point written over a user fragment can fold into it
        // (`Overlay::set_scalar`), and a folded run keeps one value for equal
        // neighbours (`+0.0` and `-0.0`). The owned path replays that; a
        // projection reads its points as written, so it needs a chunk where
        // writes cannot fold.
        if chunk.overlay.has_fragments() {
            return Err(OwnedFallback::UserFragments);
        }
    }
    Ok(())
}

impl<R: EvaluationContext> Engine<R> {
    /// See [`rearm_xlsx_data_table_writeback`]: a data-table cell written
    /// with its own displayed formula stays a data table.
    ///
    /// [`rearm_xlsx_data_table_writeback`]: crate::engine::arena::ast::rearm_xlsx_data_table_writeback
    pub(in crate::engine) fn rearm_xlsx_data_table_writeback(
        &self,
        sheet: &str,
        row: u32,
        col: u32,
        ast: &mut ASTNode,
    ) -> bool {
        use crate::engine::arena::ast::{
            is_xlsx_data_table_display_call, rearm_xlsx_data_table_writeback,
        };
        self.what_if_tables
            && is_xlsx_data_table_display_call(ast)
            && rearm_xlsx_data_table_writeback(
                self.read_cell_formula_ast(sheet, row, col).as_ref(),
                ast,
            )
    }

    /// Staged text that restores a data-table cell's own formula. The cell
    /// keeps its graph formula; any staged text over it is dropped.
    pub(in crate::engine) fn staged_text_restores_xlsx_data_table(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        text: &str,
    ) -> bool {
        use crate::engine::arena::ast::XLSX_DATA_TABLE_DISPLAY_NAME;
        let display = XLSX_DATA_TABLE_DISPLAY_NAME.as_bytes();
        if !self.what_if_tables
            || !text
                .as_bytes()
                .windows(display.len())
                .any(|window| window.eq_ignore_ascii_case(display))
        {
            return false;
        }
        let with_eq = if text.starts_with('=') {
            text.to_owned()
        } else {
            format!("={text}")
        };
        let Ok(mut ast) = formualizer_parse::parser::parse(&with_eq) else {
            return false;
        };
        if !self.rearm_xlsx_data_table_writeback(sheet, row, col, &mut ast) {
            return false;
        }
        self.clear_staged_formula_text(sheet, row, col);
        true
    }

    pub(in crate::engine) fn evaluate_what_if(
        &self,
        current_sheet: &str,
        header: &ReferenceType,
        substitutions: &[(ReferenceType, ReferenceType)],
        parent: Option<&DataTableTrial<'_>>,
    ) -> Result<LiteralValue, ExcelError> {
        if !self.what_if_tables {
            return Err(ExcelError::new(ExcelErrorKind::Name));
        }
        let cell = |reference: &ReferenceType| {
            let ReferenceType::Cell {
                sheet, row, col, ..
            } = reference
            else {
                return Err(ExcelError::new_ref());
            };
            let sheet = sheet.as_deref().unwrap_or(current_sheet);
            let id = self.sheet_id(sheet).ok_or_else(ExcelError::new_ref)?;
            Ok(CellRef::new(id, Coord::from_excel(*row, *col, true, true)))
        };
        let header = cell(header)?;
        let depth = parent.map_or(0, |trial| trial.depth + 1);
        if depth >= 32 {
            return Err(ExcelError::new(ExcelErrorKind::Circ));
        }
        // A table whose header is being evaluated in an enclosing trial
        // depends on itself. Without this check each level starts a trial per
        // call, so two calls in one formula would run 2^32 trials before the
        // depth limit ended any of them.
        if std::iter::successors(parent, |trial| trial.parent).any(|trial| trial.evaluating(header))
        {
            return Err(ExcelError::new(ExcelErrorKind::Circ));
        }
        let inputs = substitutions
            .iter()
            .map(|(trial, input)| {
                let trial = cell(trial)?;
                let input = cell(input)?;
                let value = match parent {
                    Some(parent) => parent.read(self, trial)?,
                    None => self
                        .read_cell_value(
                            self.sheet_name(trial.sheet_id),
                            trial.coord.row() + 1,
                            trial.coord.col() + 1,
                        )
                        .unwrap_or(LiteralValue::Empty),
                };
                Ok((input, value))
            })
            .collect::<Result<_, ExcelError>>()?;
        let trial = DataTableTrial {
            parent,
            inputs,
            values: Mutex::default(),
            snapshots: Default::default(),
            depth,
            active_reads: AtomicUsize::default(),
        };
        trial.read(self, header)
    }
}

impl DataTableTrial<'_> {
    pub(in crate::engine) fn read_at<R: EvaluationContext>(
        &self,
        engine: &Engine<R>,
        sheet: &str,
        row: u32,
        col: u32,
    ) -> Result<LiteralValue, ExcelError> {
        let id = engine.sheet_id(sheet).ok_or_else(ExcelError::new_ref)?;
        let invalid = ExcelError::new_ref;
        let coord = Coord::try_new(
            row.checked_sub(1).ok_or_else(invalid)?,
            col.checked_sub(1).ok_or_else(invalid)?,
            true,
            true,
        )
        .map_err(|_| invalid())?;
        self.read(engine, CellRef::new(id, coord))
    }

    /// Whether this trial has started `cell`'s formula and not finished it.
    fn evaluating(&self, cell: CellRef) -> bool {
        self.values
            .lock()
            .is_ok_and(|values| matches!(values.get(&cell), Some(None)))
    }

    fn input(&self, cell: CellRef) -> Option<&LiteralValue> {
        self.inputs
            .iter()
            .rev()
            .find_map(|(input, value)| (*input == cell).then_some(value))
            .or_else(|| self.parent.and_then(|trial| trial.input(cell)))
    }

    fn read<R: EvaluationContext>(
        &self,
        engine: &Engine<R>,
        cell: CellRef,
    ) -> Result<LiteralValue, ExcelError> {
        if let Some(value) = self.input(cell) {
            return Ok(value.clone());
        }
        let sheet = engine.sheet_name(cell.sheet_id);
        let Some(view) = engine
            .graph
            .get_vertex_id_for_address(&cell)
            .and_then(|vertex| engine.graph.formula_view(vertex))
        else {
            return Ok(engine
                .read_cell_value(sheet, cell.coord.row() + 1, cell.coord.col() + 1)
                .unwrap_or(LiteralValue::Empty));
        };
        crate::engine::cancel::checkpoint(engine.cancellation_token().as_ref(), 1)?;
        {
            let mut values = self.values.lock().unwrap();
            if let Some(value) = values.get(&cell) {
                return value
                    .clone()
                    .ok_or_else(|| ExcelError::new(ExcelErrorKind::Circ));
            }
            values.insert(cell, None);
        }
        let value = self
            .evaluate(|| {
                let context = TrialContext::new(engine, self);
                let interpreter = Interpreter::new_with_cell(&context, sheet, cell)
                    .with_resolved_functions(&engine.resolved_functions);
                interpreter
                    .evaluate_formula_view(
                        view,
                        engine.graph.data_store(),
                        engine.graph.sheet_reg(),
                    )
                    .map(|value| match value {
                        CalcValue::Range(view) => view.get_cell(0, 0),
                        value => value.into_literal(),
                    })
            })
            .unwrap_or_else(LiteralValue::Error);
        self.values
            .lock()
            .unwrap()
            .insert(cell, Some(value.clone()));
        Ok(value)
    }

    fn evaluate<T>(&self, run: impl FnOnce() -> Result<T, ExcelError>) -> Result<T, ExcelError> {
        struct ActiveRead<'a>(&'a AtomicUsize);
        impl Drop for ActiveRead<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        // Bound recursive demand reads as well as the interpreter's AST depth.
        self.active_reads.fetch_add(1, Ordering::Relaxed);
        let _read = ActiveRead(&self.active_reads);
        let depth = std::iter::successors(Some(self), |trial| trial.parent)
            .map(|trial| trial.active_reads.load(Ordering::Relaxed))
            .sum::<usize>();
        if depth > 64 {
            return Err(ExcelError::new(ExcelErrorKind::Calc)
                .with_message("Data-table dependency depth exceeded"));
        }
        run()
    }

    /// Re-evaluate grounded formula names in the trial. Caller-relative names
    /// already run through the interpreter's contextual name path.
    pub(in crate::engine) fn named_formula<'a, R: EvaluationContext>(
        &self,
        engine: &'a Engine<R>,
        context: &'a dyn EvaluationContext,
        name: &str,
        current_sheet: &str,
    ) -> Option<Result<RangeView<'a>, ExcelError>> {
        let sheet = engine.sheet_id(current_sheet)?;
        let entry = engine.graph.resolve_name_entry(name, sheet)?;
        let NamedDefinition::Formula { ast, .. } = &entry.definition else {
            return None;
        };
        if engine.graph.is_caller_relative_name(entry.vertex) {
            return None;
        }
        let scope = match entry.scope {
            NameScope::Sheet(id) => id,
            NameScope::Workbook => engine.graph.get_vertex_sheet_id(entry.vertex),
        };
        let sheet = engine.sheet_name(scope);
        let origin = engine
            .graph
            .get_cell_ref(entry.vertex)
            .unwrap_or_else(|| engine.graph.make_cell_ref(sheet, 0, 0));
        Some(self.evaluate(|| {
            let token = engine.cancellation_token();
            crate::engine::cancel::checkpoint(token.as_ref(), 1)?;
            let _root = engine
                .operation_diagnostic_collector
                .as_ref()
                .map(|collector| collector.named_scope(entry.vertex));
            let interpreter = Interpreter::new_with_cell(context, sheet, origin)
                .with_resolved_functions(&engine.resolved_functions);
            match interpreter.evaluate_ast(ast)? {
                CalcValue::Range(view) => Ok(view),
                value => RangeView::try_from_owned_rows(
                    vec![vec![value.into_literal()]],
                    engine.config.date_system,
                    token,
                ),
            }
        }))
    }

    pub(in crate::engine) fn range<'a, R: EvaluationContext>(
        &self,
        engine: &Engine<R>,
        view: RangeView<'a>,
    ) -> Result<RangeView<'a>, ExcelError> {
        let Some(id) = engine.sheet_id(view.sheet_name()) else {
            return Ok(view);
        };
        if view.is_empty() {
            return Ok(view);
        }
        // Keep Arrow-backed ranges and their source coordinates. Only formula
        // cells and substituted inputs need trial values.
        let (sr, sc) = (view.start_row() as u32, view.start_col() as u32);
        let (er, ec) = (view.end_row() as u32, view.end_col() as u32);
        let formula_intervals =
            engine
                .graph
                .formula_intervals_in_region(id, sr, er, sc, ec, |_| true);
        let inputs = || {
            std::iter::successors(Some(self), |trial| trial.parent)
                .flat_map(|trial| trial.inputs.iter().map(|(cell, _)| *cell))
                .filter(|cell| {
                    cell.sheet_id == id
                        && (sr..=er).contains(&cell.coord.row())
                        && (sc..=ec).contains(&cell.coord.col())
                })
        };
        if formula_intervals.is_empty() && inputs().next().is_none() {
            return Ok(view);
        }

        // The resolver supplies a fresh view. If that ever changes, the
        // owned path uses the effective snapshot, not an unpatched base.
        debug_assert!(!view.has_trial_overlay());
        let base = view.sheet();
        let live = engine
            .arrow_sheet_by_id(id)
            .is_some_and(|s| std::ptr::eq(s, base))
            .then_some(id);
        // Preflight coordinates only. Do not evaluate a dependency, charge a
        // checkpoint, or reorder writes while choosing the backing.
        let admission = (|| {
            if live.is_none() || !view.is_sheet_backed() || view.tail().is_some() {
                return Err(OwnedFallback::Backing);
            }
            for &(col, lo, hi) in &formula_intervals {
                check_patch_chunks(base, col, lo, hi)?;
            }
            for cell in inputs() {
                check_patch_chunks(base, cell.coord.col(), cell.coord.row(), cell.coord.row())?;
            }
            Ok(())
        })();
        let mut sparse = admission.is_ok().then(Vec::new);
        let formula_cells = formula_intervals.into_iter().flat_map(|(col, lo, hi)| {
            (lo..=hi).map(move |row| CellRef::new(id, Coord::new(row, col, true, true)))
        });
        #[cfg(any(test, feature = "test-support"))]
        let work = engine.trial_range_counter.get().map(Arc::as_ref);
        #[cfg(any(test, feature = "test-support"))]
        let mut writes = 0;
        let mut snapshot = None;
        for cell in formula_cells.chain(inputs()) {
            crate::engine::cancel::checkpoint(engine.cancellation_token().as_ref(), 1)?;
            let value = self.read(engine, cell)?;
            let row = cell.coord.row() as usize;
            let col = cell.coord.col() as usize;
            let value = Engine::<R>::literal_to_overlay_value(&value, base.date_system);
            if let Some(patches) = &mut sparse {
                patches.push(TrialPatch { row, col, value });
            } else {
                let (sheet, changed) = snapshot.get_or_insert_with(|| {
                    self.snapshots.checkout(
                        live,
                        base,
                        #[cfg(any(test, feature = "test-support"))]
                        work,
                    )
                });
                changed.insert(col);
                sheet.set_sparse_overlay_value(row, col, value);
            }
            #[cfg(any(test, feature = "test-support"))]
            if work.is_some() {
                writes += 1;
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(work) = work {
            work.patched_ranges.fetch_add(1, Ordering::Relaxed);
            work.patch_writes.fetch_add(writes, Ordering::Relaxed);
            match admission {
                Ok(()) => &work.sparse_ranges,
                Err(OwnedFallback::Backing) => &work.fallback_backing,
                Err(OwnedFallback::Bounds) => &work.fallback_bounds,
                Err(OwnedFallback::MissingChunk) => &work.fallback_missing_chunk,
                Err(OwnedFallback::UserFragments) => &work.fallback_user_fragments,
            }
            .fetch_add(1, Ordering::Relaxed);
        }
        if let Some(patches) = sparse {
            let recycle = TrialRecycle {
                snapshots: Arc::clone(&self.snapshots),
                id: live.expect("sparse admission requires the live sheet"),
            };
            return Ok(view.with_trial_overlay(
                patches,
                recycle,
                #[cfg(any(test, feature = "test-support"))]
                engine.trial_range_counter.get().cloned(),
            ));
        }
        let Some((sheet, changed)) = snapshot else {
            return Ok(view);
        };
        let sheet = Arc::new(sheet);
        if let Some(id) = live {
            self.snapshots.admit(
                id,
                base,
                &sheet,
                changed,
                #[cfg(any(test, feature = "test-support"))]
                work,
            );
        }
        Ok(view.with_owned_sheet(sheet))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{CancelToken, EvalConfig};
    use crate::format::FormatId;
    use crate::test_workbook::TestWorkbook;

    #[test]
    fn custom_function_reads_trial_values_through_public_sheet() {
        use crate::function::Function;
        use crate::traits::{ArgumentHandle, FunctionContext};
        use formualizer_parse::parser::parse;

        fn reference(formula: &str) -> ReferenceType {
            match parse(formula).unwrap().node_type {
                ASTNodeType::Reference { reference, .. } => reference,
                _ => panic!("expected a test reference"),
            }
        }

        struct InspectSheet;
        impl Function for InspectSheet {
            fn name(&self) -> &'static str {
                "_TEST_TRIAL_SHEET"
            }
            fn min_args(&self) -> usize {
                1
            }
            fn arg_schema(&self) -> &'static [crate::args::ArgSchema] {
                &crate::builtins::utils::ARG_ANY_ONE[..]
            }
            fn eval<'a, 'b, 'c>(
                &self,
                args: &'c [ArgumentHandle<'a, 'b>],
                ctx: &dyn FunctionContext<'b>,
            ) -> Result<CalcValue<'b>, ExcelError> {
                let argument = args[0].range_view()?;
                let resolved = ctx.resolve_range_view(&reference("=B2:B3"), "Sheet1")?;
                let wider = argument.expand_to(2, 2);
                assert!(std::ptr::eq(argument.sheet(), wider.sheet()));
                assert!(!std::ptr::eq(argument.sheet(), resolved.sheet()));
                assert_eq!(wider.sheet().get_cell_value(2, 2), LiteralValue::Number(7.));
                assert_eq!(wider.sheet().format_id(2, 2), Some(FormatId::DATE));
                let patched = argument.sheet().get_cell_value(1, 1);
                assert_eq!(patched, resolved.sheet().get_cell_value(1, 1));
                Ok(CalcValue::Scalar(patched))
            }
        }

        let mut engine = Engine::new(
            TestWorkbook::new().with_function(Arc::new(InspectSheet)),
            EvalConfig::default(),
        );
        let id = engine.graph.sheet_id_mut("Sheet1");
        engine.enable_what_if_tables();
        for (row, col, value) in [(1, 1, 20.), (2, 2, 2.), (3, 3, 7.)] {
            engine
                .set_cell_value("Sheet1", row, col, LiteralValue::Number(value))
                .unwrap();
        }
        engine
            .arrow_sheet_by_id_mut(id)
            .unwrap()
            .set_sparse_overlay_format(2, 2, Some(FormatId::DATE));
        engine
            .set_cell_formula("Sheet1", 1, 4, parse("=_TEST_TRIAL_SHEET(B2:B3)").unwrap())
            .unwrap();
        // This directly invokes the what-if evaluator, so initialize the
        // same function-resolution snapshot as a normal recalc request.
        engine.begin_evaluation_request();
        let result = engine
            .evaluate_what_if(
                "Sheet1",
                &reference("=D1"),
                &[(reference("=A1"), reference("=B2"))],
                None,
            )
            .unwrap();
        assert_eq!(result, LiteralValue::Number(20.));
        assert_eq!(
            engine.read_cell_value("Sheet1", 2, 2),
            Some(LiteralValue::Number(2.))
        );
    }

    #[test]
    fn live_projection_materializes_one_patched_sheet_for_public_views() {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        let id = engine.graph.sheet_id_mut("Sheet1");
        for col in 1..=4 {
            engine
                .set_cell_value("Sheet1", 2, col, LiteralValue::Number(f64::from(col)))
                .unwrap();
        }
        engine.enable_trial_range_counting();
        let base = engine.arrow_sheet_by_id(id).unwrap();
        let trial = DataTableTrial {
            inputs: smallvec::smallvec![(
                CellRef::new(id, Coord::new(1, 1, true, true)),
                LiteralValue::Number(20.)
            )],
            parent: None,
            values: Mutex::default(),
            snapshots: Default::default(),
            depth: 0,
            active_reads: AtomicUsize::default(),
        };
        let narrow = trial.range(&engine, base.range_view(1, 1, 1, 1)).unwrap();
        let widened = narrow.expand_to(1, 3);
        let empty = narrow.sub_view(0, 0, 0, 0);
        let distinct = trial.range(&engine, base.range_view(1, 1, 1, 1)).unwrap();
        assert_eq!(engine.trial_range_work().full_sheet_clones, 0);
        assert!(narrow.same_backing(&widened));
        assert!(!narrow.same_backing(&distinct));
        drop(narrow);

        let pointer = std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                let sheet = widened.sheet();
                assert_eq!(sheet.get_cell_value(1, 1), LiteralValue::Number(20.));
                assert_eq!(sheet.get_cell_value(1, 2), LiteralValue::Number(3.));
                sheet as *const ArrowSheet as usize
            });
            let second = scope.spawn(|| empty.sheet() as *const ArrowSheet as usize);
            let first = first.join().unwrap();
            assert_eq!(first, second.join().unwrap());
            first
        });
        assert_ne!(pointer, base as *const ArrowSheet as usize);
        assert_eq!(engine.trial_range_work().lazy_sheet_materializations, 1);
        assert_eq!(engine.trial_range_work().full_sheet_clones, 1);
        // A later public call reuses the copy.
        assert_eq!(
            widened.sheet().get_cell_value(1, 1),
            LiteralValue::Number(20.)
        );
        assert_eq!(engine.trial_range_work().lazy_sheet_materializations, 1);
        assert_eq!(base.get_cell_value(1, 1), LiteralValue::Number(2.));
        let alias = widened.sheet().range_view(1, 1, 1, 1);
        assert!(alias.same_backing(&widened));
        assert_ne!(pointer, distinct.sheet() as *const ArrowSheet as usize);
        assert_eq!(engine.trial_range_work().lazy_sheet_materializations, 2);
    }

    #[test]
    fn chunks_with_user_fragments_keep_the_owned_snapshot_where_writes_fold() {
        use crate::arrow_store::{OverlayFragment, OverlayValue};
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        let id = engine.graph.sheet_id_mut("Sheet1");
        for row in 1..=64 {
            engine
                .set_cell_value("Sheet1", row, 2, LiteralValue::Number(0.))
                .unwrap();
        }
        // A user run of +0.0; 32 trial writes of -0.0 over it reach the fold
        // threshold, and the folded run keeps +0.0 for the equal neighbours.
        engine.arrow_sheet_by_id_mut(id).unwrap().columns[1]
            .chunk_mut(0)
            .unwrap()
            .overlay
            .apply_fragment(
                OverlayFragment::run_range(0, vec![OverlayValue::Number(0.); 64]).unwrap(),
            );
        engine.enable_trial_range_counting();
        let base = engine.arrow_sheet_by_id(id).unwrap();
        let trial = DataTableTrial {
            inputs: (1..=32)
                .map(|row| {
                    (
                        CellRef::new(id, Coord::new(row, 1, true, true)),
                        LiteralValue::Number(-0.),
                    )
                })
                .collect(),
            parent: None,
            values: Mutex::default(),
            snapshots: Default::default(),
            depth: 0,
            active_reads: AtomicUsize::default(),
        };
        let range = trial.range(&engine, base.range_view(0, 1, 63, 1)).unwrap();
        let mut eager = base.clone();
        for row in 1..=32 {
            eager.set_sparse_overlay_value(row, 1, OverlayValue::Number(-0.));
        }
        let bits = |value: LiteralValue| match value {
            LiteralValue::Number(n) => n.to_bits(),
            other => panic!("expected a number, got {other:?}"),
        };
        assert_eq!(
            bits(eager.get_cell_value(1, 1)),
            0f64.to_bits(),
            "the writes folded"
        );
        for row in 0..64 {
            assert_eq!(
                bits(range.get_cell(row, 0)),
                bits(eager.get_cell_value(row, 1))
            );
        }
        let work = engine.trial_range_work();
        assert_eq!(work.fallback_user_fragments, 1);
        assert_eq!(work.sparse_ranges, 0);
    }

    #[test]
    fn public_sheets_of_sequential_projections_share_the_recycle_slots() {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        let id = engine.graph.sheet_id_mut("Sheet1");
        for col in 1..=4 {
            engine
                .set_cell_value("Sheet1", 2, col, LiteralValue::Number(f64::from(col)))
                .unwrap();
        }
        engine.enable_trial_range_counting();
        let base = engine.arrow_sheet_by_id(id).unwrap();
        let input = |col, value| {
            (
                CellRef::new(id, Coord::new(1, col, true, true)),
                LiteralValue::Number(value),
            )
        };
        let trial = DataTableTrial {
            inputs: smallvec::smallvec![input(1, 20.), input(3, 30.)],
            parent: None,
            values: Mutex::default(),
            snapshots: Default::default(),
            depth: 0,
            active_reads: AtomicUsize::default(),
        };
        let range = |col| {
            trial
                .range(&engine, base.range_view(1, col, 1, col))
                .unwrap()
        };
        let first = range(1);
        assert_eq!(
            first.sheet().get_cell_value(1, 1),
            LiteralValue::Number(20.)
        );
        let backing = first.sheet().columns.as_ptr();
        drop(first);
        // The next public backing reuses that copy with the earlier patch undone.
        let second = range(3);
        let sheet = second.sheet();
        assert_eq!(sheet.columns.as_ptr(), backing);
        assert_eq!(sheet.get_cell_value(1, 1), LiteralValue::Number(2.));
        assert_eq!(sheet.get_cell_value(1, 3), LiteralValue::Number(30.));
        // A held public backing is busy, so the next one is a new copy.
        let third = range(1);
        assert_ne!(third.sheet().columns.as_ptr(), backing);
        assert_eq!(
            third.sheet().get_cell_value(1, 1),
            LiteralValue::Number(20.)
        );
        assert_eq!(third.sheet().get_cell_value(1, 3), LiteralValue::Number(4.));
        assert_eq!(sheet.get_cell_value(1, 3), LiteralValue::Number(30.));
        assert_eq!(base.get_cell_value(1, 1), LiteralValue::Number(2.));

        let work = engine.trial_range_work();
        assert_eq!(work.sparse_ranges, 3);
        assert_eq!(work.lazy_sheet_materializations, 3);
        assert_eq!(work.full_sheet_clones, 2);
        assert_eq!(work.recycled_sheets, 1);
        assert_eq!(work.restored_columns, 1);
        assert_eq!(work.busy_clones, 1);
        assert_eq!(work.recycle_admissions, 3);
    }

    #[test]
    fn recycled_range_restores_overrides_and_keeps_live_views_isolated() {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine.enable_trial_range_counting();
        let id = engine.graph.sheet_id_mut("Sheet1");
        for col in 1..=100 {
            engine
                .set_cell_value("Sheet1", 2, col, LiteralValue::Number(f64::from(col)))
                .unwrap();
        }
        engine
            .arrow_sheet_by_id_mut(id)
            .unwrap()
            .set_sparse_overlay_format(1, 99, Some(FormatId::DATE));
        // Absent touched chunks must use the existing owned/recycle path.
        let sheet = engine.arrow_sheet_by_id_mut(id).unwrap();
        for col in [1, 3] {
            sheet.columns[col].chunks.clear();
            sheet.columns[col].sparse_chunks.clear();
        }
        let base = engine.arrow_sheet_by_id(id).unwrap();
        let input = |col, value| {
            (
                CellRef::new(id, Coord::new(1, col, true, true)),
                LiteralValue::Number(value),
            )
        };
        let trial = DataTableTrial {
            inputs: smallvec::smallvec![input(1, 20.), input(3, 30.)],
            parent: None,
            values: Mutex::default(),
            snapshots: Default::default(),
            depth: 0,
            active_reads: AtomicUsize::default(),
        };
        let range = |col| {
            trial
                .range(&engine, base.range_view(1, col, 1, col))
                .unwrap()
        };
        let first = range(3);
        assert_eq!(first.get_cell(0, 0), LiteralValue::Number(30.));
        // The next narrow range may expand into the previous override.
        let backing = first.sheet().columns.as_ptr();
        drop(first);
        let token = CancelToken::new();
        let second = trial
            .range(
                &engine,
                base.range_view(1, 1, 1, 1)
                    .with_cell_budget(1)
                    .with_cancel_token(Some(token.clone())),
            )
            .unwrap();
        assert_eq!(second.sheet().columns.as_ptr(), backing);
        let widened = second.sub_view(0, 0, 1, 1).expand_to(1, 99);
        drop(second);
        assert_eq!((widened.start_row(), widened.start_col()), (1, 1));
        assert!(widened.is_sheet_backed());
        assert!(widened.materialization_error().is_some());
        assert_eq!(widened.sheet().format_id(1, 99), Some(FormatId::DATE));
        assert_eq!(widened.get_cell(0, 98), LiteralValue::Number(100.));
        // The widened view still pins its snapshot when the next range runs.
        let third = range(3);
        assert_eq!(third.get_cell(0, 0), LiteralValue::Number(30.));
        assert_eq!(widened.get_cell(0, 0), LiteralValue::Number(20.));
        assert_eq!(widened.get_cell(0, 1), LiteralValue::Number(3.));
        assert_eq!(widened.get_cell(0, 2), LiteralValue::Empty);
        assert_eq!(
            base.range_view(1, 1, 1, 2).get_cell(0, 1),
            LiteralValue::Number(3.)
        );
        // The patched live column itself is untouched (its chunk is absent).
        assert_eq!(base.get_cell_value(1, 1), LiteralValue::Empty);
        token.cancel();
        assert!(
            matches!(widened.numbers_slices().next(), Some(Err(e)) if e.kind==ExcelErrorKind::Cancelled)
        );

        let work = engine.trial_range_work();
        assert_eq!(work.patched_ranges, 3);
        assert_eq!(work.patch_writes, 3);
        assert_eq!(work.full_sheet_clones, 2);
        assert_eq!(work.cloned_column_slots, 2 * base.columns.len() as u64);
        assert_eq!(work.busy_clones, 1);
        assert_eq!(work.recycled_sheets, 1);
        assert_eq!(work.restored_columns, 1);
        assert_eq!(work.recycle_admissions, 3);
        assert_eq!(work.fallback_missing_chunk, 3);
    }
}
