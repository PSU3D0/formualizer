//! The shared index of the conditional sums and counts (`criteria.rs`) for ranges written as
//! `INDEX(<columns>,0,<column>)`, where the column is one value for the whole family:
//! `SUMIFS(INDEX(Data!$A:$XFD,0,MATCH(D$1,Data!$1:$1,0)),...)` filled down.
//!
//! `INDEX` itself finds the column, once for each run of the family. The index then reads that column
//! as if the formula named it. Everything else declines, and the call is evaluated as before: another
//! row than a written 0, a column that differs between the members, a range that is open at one end, an
//! `INDEX` that gives an error or more than one column, and a short run.

use formualizer_common::LiteralValue;
use formualizer_parse::parser::{BinaryOperator, ReferenceType};

use super::criteria::CriteriaPlan;
use super::lift::LiftProgram;
use crate::engine::arena::{AstNodeData, AstNodeId, CompactRefType, DataStore};
use crate::engine::eval::Engine;
use crate::engine::range_view::RangeView;
use crate::engine::scheduler::LayerRun;
use crate::interpreter::{Interpreter, ResolvedFunctions};
use crate::traits::{CalcValue, EvaluationContext};

#[cfg(test)]
#[path = "computed_columns_tests.rs"]
mod tests;

const LAST_ROW: u32 = 1_048_576;
/// Shorter runs are evaluated as before: the index of a run costs one pass over its columns, and so
/// does each formula without it. With 200 columns of two criteria over 60,000 rows, on one thread and
/// on 20, the two take the same time at 3 to 4 formulas for each column.
const MIN_RUN: u32 = 4;
/// The same limit where every criterion is written as a comparison (`>`, `<`, `>=`, `<=`, `<>`): each
/// formula still adds up a large part of the rows, so the index saves less. For one criterion over
/// 20,000 and 100,000 rows, on 20 threads, the two take about the same time at 100 to 200 formulas
/// with 25 different values in the column. With 500 and more, the index is slower at 200 formulas too.
const MIN_COMPARISON_RUN: u32 = 200;

/// A range of a criteria call, as its index reads it.
pub(super) enum ColumnRange {
    /// The formula names the column.
    Written(AstNodeId),
    /// The column that `INDEX` gave for this run.
    Computed(ReferenceType),
}

impl ColumnRange {
    pub(super) fn view<'e, R: EvaluationContext>(
        &self,
        engine: &'e Engine<R>,
        data_store: &DataStore,
        sheet: &str,
    ) -> Option<RangeView<'e>> {
        match self {
            Self::Written(range) => engine.criteria_view(data_store, *range, sheet),
            Self::Computed(reference) => engine.resolve_range_view(reference, sheet).ok(),
        }
    }
}

/// Finds a range of the plan for one run.
pub(super) type Resolve<'r> = &'r dyn Fn(AstNodeId) -> Option<ColumnRange>;

/// The columns that `INDEX(<columns>,0,<column>)` chooses from; any other argument is itself.
pub(super) fn written_columns(data_store: &DataStore, argument: AstNodeId) -> AstNodeId {
    index_columns(data_store, argument).unwrap_or(argument)
}

fn index_columns(data_store: &DataStore, argument: AstNodeId) -> Option<AstNodeId> {
    let AstNodeData::Function { name_id, .. } = data_store.get_node(argument)? else {
        return None;
    };
    let &[columns, row, _] = data_store.get_args(argument)? else {
        return None;
    };
    let Some(AstNodeData::Literal(row)) = data_store.get_node(row) else {
        return None;
    };
    let is_every_row = match data_store.retrieve_value(*row) {
        LiteralValue::Number(row) => row == 0.0,
        LiteralValue::Int(row) => row == 0,
        _ => false,
    };
    let is_index = data_store
        .resolve_ast_string(*name_id)
        .eq_ignore_ascii_case("INDEX");
    (is_index && is_every_row).then_some(columns)
}

/// The first and last row of a written range, both `None` for whole columns. A range that is open at
/// one end declines: `INDEX` cuts it to the filled rows, and other ranges keep their written height.
fn written_rows(data_store: &DataStore, range: AstNodeId) -> Option<(Option<u32>, Option<u32>)> {
    let AstNodeData::Reference {
        ref_type: CompactRefType::Range {
            start_row, end_row, ..
        },
        ..
    } = data_store.expanded_node(range)?
    else {
        return None;
    };
    // A bound that is not written is 0 at the start and `u32::MAX` at the end.
    match (start_row, end_row) {
        // `$A$1:$XFD$1048576` is every row too, but `$A$1:$XFD` is open.
        (0, u32::MAX) | (1, LAST_ROW) => Some((None, None)),
        (1.., ..LAST_ROW) => Some((Some(start_row), Some(end_row))),
        _ => None,
    }
}

/// Whether `argument` is one column for every member of a family filled down.
pub(super) fn is_computed_column(
    functions: &ResolvedFunctions,
    data_store: &DataStore,
    argument: AstNodeId,
) -> bool {
    index_columns(data_store, argument)
        .is_some_and(|columns| written_rows(data_store, columns).is_some())
        && LiftProgram::invariant(functions, data_store, argument, &|_, _| false)
}

/// Whether a run is long enough for an index of columns that `INDEX` gives.
pub(super) fn is_long_enough(plan: &CriteriaPlan, data_store: &DataStore, run_len: u32) -> bool {
    let min_run = if plan
        .criteria()
        .all(|criterion| is_comparison(data_store, criterion))
    {
        MIN_COMPARISON_RUN
    } else {
        MIN_RUN
    };
    run_len >= min_run
        || plan
            .ranges()
            .all(|range| index_columns(data_store, range).is_none())
}

/// Whether a criterion is written as a comparison, as in `">5"` and `">"&$B5`. A comparison in the
/// text of a referenced cell is not seen here, because each formula can have another one.
fn is_comparison(data_store: &DataStore, criterion: AstNodeId) -> bool {
    match data_store.get_node(criterion) {
        Some(AstNodeData::Literal(value)) => matches!(
            data_store.retrieve_value(*value),
            LiteralValue::Text(text) if text.starts_with(['<', '>'])
        ),
        Some(AstNodeData::BinaryOp {
            operator: BinaryOperator::Concat,
            left_id,
            ..
        }) => is_comparison(data_store, *left_id),
        _ => false,
    }
}

/// Whether the index of `plan` cannot answer the member of `interpreter`: a literal of its own can
/// name another column.
pub(super) fn is_other_column(
    plan: &CriteriaPlan,
    data_store: &DataStore,
    interpreter: &Interpreter<'_>,
) -> bool {
    interpreter.has_own_literals()
        && plan
            .ranges()
            .any(|range| index_columns(data_store, range).is_some())
}

/// The range of `argument` for the member at the offset.
pub(super) fn resolve(
    data_store: &DataStore,
    registry: &crate::engine::sheet_registry::SheetRegistry,
    interpreter: &Interpreter<'_>,
    argument: AstNodeId,
    (row_delta, column_delta): (i64, i64),
) -> Option<ColumnRange> {
    let Some(columns) = index_columns(data_store, argument) else {
        return Some(ColumnRange::Written(argument));
    };
    let (start_row, end_row) = written_rows(data_store, columns)?;
    let value = interpreter
        .evaluate_arena_ast_with_offset(argument, row_delta, column_delta, data_store, registry)
        .ok()?;
    let CalcValue::Range(view) = value else {
        return None;
    };
    if !view.is_sheet_backed() || view.dims().1 != 1 {
        return None;
    }
    // An open range ends at the last stored row of the sheet, so columns filled to different rows
    // have one height.
    let end_row = end_row.or(Some(view.sheet().nrows));
    let column = Some(view.start_col() as u32 + 1);
    let sheet = Some(view.sheet_name().to_string());
    Some(ColumnRange::Computed(ReferenceType::range(
        sheet, start_row, column, end_row, column,
    )))
}

impl<R: EvaluationContext> Engine<R> {
    /// [`resolve`] for a family whose whole formula is the call, before its members are evaluated.
    pub(super) fn run_column(
        &self,
        run: LayerRun,
        anchor: (u32, u32),
        argument: AstNodeId,
    ) -> Option<ColumnRange> {
        let data_store = self.graph.data_store();
        if index_columns(data_store, argument).is_none() {
            return Some(ColumnRange::Written(argument));
        }
        let offset = (
            i64::from(run.row0) - i64::from(anchor.0),
            i64::from(run.col) - i64::from(anchor.1),
        );
        // The column is the same for every member, so no cell is the current one.
        let interpreter = Interpreter::new(self, self.graph.sheet_name(run.sheet))
            .with_resolved_functions(&self.resolved_functions)
            .with_arena_cells(self);
        let registry = self.graph.sheet_reg();
        resolve(data_store, registry, &interpreter, argument, offset)
    }
}
