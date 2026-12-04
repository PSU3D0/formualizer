//! What-if evaluation uses a request-local read overlay. Formula values computed
//! for a trial never enter the live graph, Arrow store, or derived-format cache.
use super::*;
use crate::engine::live_edges::TrialContext;
use crate::traits::{CalcValue, EvaluationContext};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(in crate::engine) struct DataTableTrial<'a> {
    parent: Option<&'a Self>,
    inputs: smallvec::SmallVec<[(CellRef, LiteralValue); 2]>,
    values: Mutex<FxHashMap<CellRef, Option<LiteralValue>>>,
    depth: usize,
    active_reads: AtomicUsize,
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
        let formula_cells = formula_intervals.into_iter().flat_map(|(col, lo, hi)| {
            (lo..=hi).map(move |row| CellRef::new(id, Coord::new(row, col, true, true)))
        });
        let inputs = std::iter::successors(Some(self), |trial| trial.parent)
            .flat_map(|trial| trial.inputs.iter().map(|(cell, _)| *cell))
            .filter(|cell| {
                cell.sheet_id == id
                    && (sr..=er).contains(&cell.coord.row())
                    && (sc..=ec).contains(&cell.coord.col())
            });
        let mut sheet = None;
        for cell in formula_cells.chain(inputs) {
            crate::engine::cancel::checkpoint(engine.cancellation_token().as_ref(), 1)?;
            let value = self.read(engine, cell)?;
            let sheet = sheet.get_or_insert_with(|| view.sheet().clone());
            sheet.set_sparse_overlay_value(
                cell.coord.row() as usize,
                cell.coord.col() as usize,
                Engine::<R>::literal_to_overlay_value(&value, sheet.date_system),
            );
        }
        Ok(match sheet {
            Some(sheet) => view.with_owned_sheet(sheet),
            None => view,
        })
    }
}
