//! Program 2 criteria kernels (P2-M4): a family run of `SUMIF(S)`,
//! `COUNTIF(S)` or `AVERAGEIF(S)` whose ranges are absolute (invariant)
//! indexes them once per run and reduces each member's matches.
//!
//! The scalar builtin (`eval_if_family`) builds, per criteria range, the
//! engine's criteria mask (`compute_criteria_mask`) and ANDs them: a row
//! matches when every mask is non-null true. For the predicates taken here
//! that mask is a pure function of one row's merged lanes:
//! - numeric (`>` `>=` `<` `<=`, `=`/`<>` a number): Arrow `cmp` of the
//!   row's number lane against the operand; a non-number row is null (no
//!   match), except for `<>` a number, where it matches (a column with
//!   numeric text, which `=`/`<>` a number compare by value, declines, and
//!   so does `=` a number over a column with date text, which it matches by
//!   serial);
//! - `=`/`<>` a non-empty text: literal case-insensitive comparison of the row's
//!   lowered-text lane against the lowered operand; a non-text row is null
//!   for `=` and true for `<>`.
//!
//! The index groups each column's rows by distinct lane value, and a member
//! evaluates its predicate once per distinct value, so every row gets the mask's own verdict. It then walks the
//! matching rows of its most selective criterion in row order, checks the
//! others by class, and reduces as the builtin does: a count, or per driver
//! row chunk sequential addition into the same running accumulator,
//! with the non-null count for averages.
//!
//! Whole columns (`$F:$F`) and open-ended columns (`$F$2:$F`) are views of
//! the used extent, as the builtin resolves them.
//!
//! Anything else declines (the memo or the walk evaluates it): other
//! predicates (empty text, wildcards, booleans, errors, blanks), a 1x1
//! range, numeric text equality over a column containing numbers or date
//! text,
//! ranges of different heights or past the sheet's last row,
//! a lane layout the mask path would read differently, a criterion whose
//! evaluation fails, and `COUNTIF` whose criterion matches an empty cell
//! (it counts logical cells past the data).

use super::*;
use crate::args::CriteriaPredicate as P;
use crate::engine::arena::{AstNodeData, CompactRefType, DataStore};
use crate::engine::range_view::RangeView;
use crate::function::FamilyKernel;
use arrow_array::Array as _;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Agg {
    Count,
    Sum,
    Average,
}

/// A run's criteria template: the aggregate, its target range, and
/// (criteria range, criterion argument) pairs.
pub(super) struct CriteriaPlan {
    agg: Agg,
    single: bool,
    target: Option<AstNodeId>,
    criteria: smallvec::SmallVec<[(AstNodeId, AstNodeId); 4]>,
}

fn column_height(ds: &DataStore, arg: AstNodeId) -> Option<u32> {
    let AstNodeData::Reference {
        ref_type: CompactRefType::Range {
            start_row, end_row, ..
        },
        ..
    } = ds.expanded_node(arg)?
    else {
        return None;
    };
    let start = start_row.max(1);
    let end = end_row.min(1_048_576);
    Some(end.abs_diff(start) + 1)
}

/// Whether `arg` is an absolute single-column range, bounded (of at least
/// two rows) or open (`$F:$F`, `$F$2:$F`: its view is the used extent, the
/// same for every member).
fn invariant_column(ds: &DataStore, arg: AstNodeId) -> bool {
    match ds.expanded_node(arg).as_ref() {
        Some(AstNodeData::Reference {
            ref_type:
                CompactRefType::Range {
                    start_row,
                    start_col,
                    end_row,
                    end_col,
                    start_row_abs,
                    start_col_abs: true,
                    end_row_abs,
                    end_col_abs: true,
                    ..
                },
            ..
        }) if *start_col > 0 && start_col == end_col => {
            let start_fixed = *start_row == 0 || (*start_row_abs && *start_row > 0);
            let end_fixed = *end_row == u32::MAX || (*end_row_abs && *end_row > *start_row);
            start_fixed && end_fixed && (*end_row == u32::MAX || *start_row > 0)
        }
        _ => false,
    }
}

impl CriteriaPlan {
    /// Diagnostic fallback may repeat only pure criterion expressions.
    pub(super) fn diagnostic_replay_safe(
        &self,
        functions: &crate::interpreter::ResolvedFunctions,
        ds: &DataStore,
    ) -> bool {
        self.criteria
            .iter()
            .all(|&(_, arg)| super::memo::MemoPlan::pure_key_arg(functions, ds, arg))
    }
    pub(super) fn plan(
        functions: &crate::interpreter::ResolvedFunctions,
        evidence: bool,
        ds: &DataStore,
        template: AstNodeId,
    ) -> Option<Self> {
        let AstNodeData::Function { name_id, .. } = ds.get_node(template)? else {
            return None;
        };
        let fun = functions.get_for_optimized_call(*name_id, evidence)?;
        if crate::external_callbacks::metadata(fun, || None, || fun.family_kernel())
            != Some(FamilyKernel::CriteriaAggregate)
        {
            return None;
        }
        let args: smallvec::SmallVec<[AstNodeId; 8]> =
            ds.get_args(template)?.iter().copied().collect();
        let (agg, single) = match crate::external_callbacks::metadata(fun, || "", || fun.name()) {
            "COUNTIF" => (Agg::Count, true),
            "SUMIF" => (Agg::Sum, true),
            "AVERAGEIF" => (Agg::Average, true),
            "COUNTIFS" => (Agg::Count, false),
            "SUMIFS" => (Agg::Sum, false),
            "AVERAGEIFS" => (Agg::Average, false),
            _ => return None,
        };
        let (target, pairs): (Option<AstNodeId>, &[AstNodeId]) = match (agg, single) {
            (Agg::Count, true) if args.len() == 2 => (None, &args[..]),
            // `SUMIF(range, criterion[, target])`: the target defaults to
            // the criteria range.
            (_, true) if args.len() == 2 => (Some(args[0]), &args[..]),
            (_, true) if args.len() == 3 => (Some(args[2]), &args[..2]),
            (Agg::Count, false) if args.len() >= 2 && args.len().is_multiple_of(2) => {
                (None, &args[..])
            }
            (_, false) if args.len() >= 3 && (args.len() - 1).is_multiple_of(2) => {
                (Some(args[0]), &args[1..])
            }
            _ => return None,
        };
        let mut criteria: smallvec::SmallVec<[(AstNodeId, AstNodeId); 4]> =
            smallvec::SmallVec::new();
        for pair in pairs.chunks(2) {
            if !invariant_column(ds, pair[0]) {
                return None;
            }
            // A criterion that is itself a range is not one value.
            if matches!(
                ds.expanded_node(pair[1]).as_ref(),
                Some(AstNodeData::Reference {
                    ref_type: CompactRefType::Range { .. },
                    ..
                })
            ) {
                return None;
            }
            criteria.push((pair[0], pair[1]));
        }
        if let Some(t) = target
            && !invariant_column(ds, t)
        {
            return None;
        }
        if !single {
            let expected = column_height(ds, criteria[0].0)?;
            for range in criteria.iter().map(|&(range, _)| range).chain(target) {
                if column_height(ds, range)? != expected {
                    return None;
                }
            }
        }
        Some(Self {
            agg,
            single,
            target,
            criteria,
        })
    }
}

/// One criteria column grouped by distinct lane value. `u32::MAX` is the
/// null class (no number, or no text).
struct Classes<K> {
    of_row: Vec<u32>,
    values: Vec<K>,
    rows: Vec<Vec<u32>>,
    null_rows: Vec<u32>,
    /// Folded comparison keys of `values`, built once for the column rather
    /// than once per criterion (text columns only).
    keys: std::sync::OnceLock<Vec<String>>,
}

impl Classes<String> {
    fn folded_keys(&self) -> &[String] {
        self.keys.get_or_init(|| {
            self.values
                .iter()
                .map(|value| crate::builtins::utils::text_equality_key(value))
                .collect()
        })
    }
}

impl<K> Classes<K> {
    fn push(&mut self, row: u32, class: Option<u32>) {
        match class {
            Some(c) => {
                self.of_row.push(c);
                self.rows[c as usize].push(row);
            }
            None => {
                self.of_row.push(u32::MAX);
                self.null_rows.push(row);
            }
        }
    }
}

/// One criteria column's classes, each kind built on first use (a
/// column read only by text criteria never indexes its numbers).
struct ColumnIndex {
    range: AstNodeId,
    numbers: std::sync::OnceLock<Option<Classes<f64>>>,
    texts: std::sync::OnceLock<Option<Classes<String>>>,
    /// Whether any text in the column reads as a number (`"5"`), on first
    /// use: `=n`/`<>n` then match text rows by value, which the number
    /// classes cannot express.
    numeric_text: std::sync::OnceLock<Option<bool>>,
    /// Whether any text in the column holds a date (`"10/26/1999"`), on first
    /// use: `=n` and a bare numeric criterion (`"36459"`) then match text rows
    /// by serial, which neither class lane can express.
    date_text: std::sync::OnceLock<Option<bool>>,
}

impl ColumnIndex {
    fn numbers<R: EvaluationContext>(
        &self,
        engine: &Engine<R>,
        ds: &DataStore,
        sheet: &str,
        rows: usize,
    ) -> Option<&Classes<f64>> {
        self.numbers
            .get_or_init(|| index_numbers(&engine.criteria_view(ds, self.range, sheet)?, rows))
            .as_ref()
    }

    fn texts<R: EvaluationContext>(
        &self,
        engine: &Engine<R>,
        ds: &DataStore,
        sheet: &str,
        rows: usize,
    ) -> Option<&Classes<String>> {
        self.texts
            .get_or_init(|| index_texts(&engine.criteria_view(ds, self.range, sheet)?, rows))
            .as_ref()
    }

    fn has_numeric_text<R: EvaluationContext>(
        &self,
        engine: &Engine<R>,
        ds: &DataStore,
        sheet: &str,
        rows: usize,
    ) -> Option<bool> {
        *self.numeric_text.get_or_init(|| {
            let texts = self.texts(engine, ds, sheet, rows)?;
            Some(
                texts
                    .values
                    .iter()
                    .any(|t| crate::builtins::utils::criteria_numeric_text(t).is_some()),
            )
        })
    }

    fn has_date_text<R: EvaluationContext>(
        &self,
        engine: &Engine<R>,
        ds: &DataStore,
        sheet: &str,
        rows: usize,
    ) -> Option<bool> {
        *self.date_text.get_or_init(|| {
            let texts = self.texts(engine, ds, sheet, rows)?;
            Some(texts.values.iter().any(|t| {
                crate::builtins::utils::criteria_date_text_serial(t, engine.config.date_system)
                    .is_some()
            }))
        })
    }
}

/// A run's index: every criteria column (numbers and lowered texts, as the
/// mask path reads them), the driver's row chunks and the target lane.
#[cfg(test)]
static INDEX_BUILDS_FOR_TEST: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

pub(super) struct CriteriaIndex {
    rows: usize,
    chunks: Vec<(usize, usize)>,
    columns: Vec<ColumnIndex>,
    target: Option<AstNodeId>,
    /// Target number lane per row (value, valid), on first use.
    target_lane: std::sync::OnceLock<Option<(Vec<f64>, Vec<bool>)>>,
    /// Rows grouped by their tuple of classes, per class-kind signature
    /// (text or number per criterion), on first use; `None` when there are
    /// too many tuples to scan per member.
    combos: std::sync::Mutex<Vec<ComboEntry>>,
    /// Whether members group rows by class tuple: the grouping's pass over
    /// the rows pays only across a long run (`COMBO_MIN_RUN`).
    group: bool,
}

/// A class-kind signature and its grouped rows (`None`: too many tuples).
type ComboEntry = (Vec<bool>, Option<std::sync::Arc<Combos>>);

/// Rows grouped by their class in every criterion (`u32::MAX`: null).
struct Combos {
    classes: Vec<smallvec::SmallVec<[u32; 4]>>,
    rows: Vec<Vec<u32>>,
    results: Vec<std::sync::OnceLock<Option<LiteralValue>>>,
}

/// More distinct class tuples than this: members walk their driver's rows.
const MAX_COMBOS: usize = 4096;
/// Runs shorter than this take the driver criterion's rows with per-row
/// checks instead of grouping rows by class tuple: a recalculation of a
/// few members over a large table (real_ops_model: ~20 `SUMIFS` per edit)
/// pays more for the grouping pass than it saves.
const COMBO_MIN_RUN: u32 = 32;

impl<R> Engine<R>
where
    R: EvaluationContext,
{
    fn criteria_view<'c>(
        &'c self,
        ds: &DataStore,
        arg: AstNodeId,
        current_sheet: &str,
    ) -> Option<RangeView<'c>> {
        let AstNodeData::Reference { ref_type, .. } = ds.get_node(arg)? else {
            return None;
        };
        let ref_type = ds.compact_ref(*ref_type);
        let reference = ds.reconstruct_reference_type_for_eval(ref_type, self.graph.sheet_reg());
        self.resolve_range_view(&reference, current_sheet).ok()
    }

    #[cfg(test)]
    pub(crate) fn criteria_index_builds_for_test(&self) -> usize {
        INDEX_BUILDS_FOR_TEST.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Build the run's index, or `None` where the plan declines.
    pub(super) fn build_criteria_index(
        &self,
        plan: &CriteriaPlan,
        ds: &DataStore,
        current_sheet: &str,
        run_len: u32,
    ) -> Option<CriteriaIndex> {
        let views: Vec<RangeView<'_>> = plan
            .criteria
            .iter()
            .map(|&(range, _)| self.criteria_view(ds, range, current_sheet))
            .collect::<Option<_>>()?;
        let target = match plan.target {
            Some(t) => Some(self.criteria_view(ds, t, current_sheet)?),
            None => None,
        };
        let (rows, cols) = views[0].dims();
        // Same heights, one column, every row on the sheet (no padding).
        for v in views.iter().chain(target.iter()) {
            if v.dims() != (rows, cols)
                || cols != 1
                || rows < 2
                || v.start_row() + rows > v.sheet().nrows as usize
            {
                return None;
            }
        }
        // The builtin drives chunks from the criteria range (single forms)
        // or the target, else the first criteria range.
        let driver = if plan.single {
            &views[0]
        } else {
            target.as_ref().unwrap_or(&views[0])
        };
        let mut chunks = Vec::new();
        let mut next = 0usize;
        for chunk in driver.iter_row_chunks() {
            let chunk = chunk.ok()?;
            if chunk.row_start != next {
                return None;
            }
            next += chunk.row_len;
            chunks.push((chunk.row_start, chunk.row_len));
        }
        if next != rows {
            return None;
        }
        let columns = plan
            .criteria
            .iter()
            .map(|&(range, _)| ColumnIndex {
                range,
                numbers: std::sync::OnceLock::new(),
                texts: std::sync::OnceLock::new(),
                numeric_text: std::sync::OnceLock::new(),
                date_text: std::sync::OnceLock::new(),
            })
            .collect();
        #[cfg(test)]
        INDEX_BUILDS_FOR_TEST.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(CriteriaIndex {
            rows,
            chunks,
            columns,
            target: plan.target,
            target_lane: std::sync::OnceLock::new(),
            combos: std::sync::Mutex::new(Vec::new()),
            group: run_len >= COMBO_MIN_RUN,
        })
    }

    /// The run's class tuples for a kind signature (the columns' classes
    /// of those kinds are built already).
    fn combos(index: &CriteriaIndex, kinds: &[bool]) -> Option<std::sync::Arc<Combos>> {
        let mut cache = index.combos.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, c)) = cache.iter().find(|(k, _)| k.as_slice() == kinds) {
            return c.clone();
        }
        let of_row: Vec<&[u32]> = kinds
            .iter()
            .enumerate()
            .map(|(j, &text)| {
                let column = &index.columns[j];
                if text {
                    column
                        .texts
                        .get()
                        .and_then(Option::as_ref)
                        .map(|c| &c.of_row[..])
                } else {
                    column
                        .numbers
                        .get()
                        .and_then(Option::as_ref)
                        .map(|c| &c.of_row[..])
                }
            })
            .collect::<Option<_>>()?;
        let mut by_tuple: rustc_hash::FxHashMap<smallvec::SmallVec<[u32; 4]>, u32> =
            rustc_hash::FxHashMap::default();
        let mut combos = Combos {
            classes: Vec::new(),
            rows: Vec::new(),
            results: Vec::new(),
        };
        let mut fits = true;
        for row in 0..index.rows {
            let tuple: smallvec::SmallVec<[u32; 4]> = of_row.iter().map(|c| c[row]).collect();
            let id = match by_tuple.get(&tuple) {
                Some(&id) => id,
                None => {
                    if combos.classes.len() == MAX_COMBOS {
                        fits = false;
                        break;
                    }
                    combos.classes.push(tuple.clone());
                    combos.rows.push(Vec::new());
                    combos.results.push(Default::default());
                    let id = (combos.classes.len() - 1) as u32;
                    by_tuple.insert(tuple, id);
                    id
                }
            };
            combos.rows[id as usize].push(row as u32);
        }
        let entry = fits.then(|| std::sync::Arc::new(combos));
        cache.push((kinds.to_vec(), entry.clone()));
        entry
    }

    /// The target range's number lane over the driver's chunks.
    fn target_lane<'i>(
        &self,
        index: &'i CriteriaIndex,
        ds: &DataStore,
        sheet: &str,
    ) -> Option<&'i (Vec<f64>, Vec<bool>)> {
        index
            .target_lane
            .get_or_init(|| {
                let v = self.criteria_view(ds, index.target?, sheet)?;
                let mut values = Vec::with_capacity(index.rows);
                let mut valid = Vec::with_capacity(index.rows);
                for &(start, len) in &index.chunks {
                    let slices = v.slice_numbers(start, len);
                    match slices.first().and_then(|a| a.as_ref()) {
                        Some(a) if a.len() == len => {
                            for i in 0..len {
                                valid.push(a.is_valid(i));
                                values.push(if a.is_valid(i) { a.value(i) } else { 0.0 });
                            }
                        }
                        None => {
                            values.extend(std::iter::repeat_n(0.0, len));
                            valid.extend(std::iter::repeat_n(false, len));
                        }
                        Some(_) => return None,
                    }
                }
                // Numeric nulls include errors. The scalar evaluator checks
                // whether each error's row actually matches the criteria.
                if valid.contains(&false)
                    && v.try_for_each_error_piece(4096, &mut |lane| {
                        Ok(lane.null_count() < lane.len())
                    })
                    .ok()?
                {
                    return None;
                }
                Some((values, valid))
            })
            .as_ref()
    }

    /// One member through the index: its criteria evaluated at its offset,
    /// then matched and reduced. `None`: the member is left to the memo or
    /// the walk.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn criteria_member(
        &self,
        plan: &CriteriaPlan,
        index: &CriteriaIndex,
        interpreter: &crate::interpreter::Interpreter<'_>,
        ds: &DataStore,
        sheet: &str,
        row_delta: i64,
        col_delta: i64,
    ) -> Option<LiteralValue> {
        let reg = self.graph.sheet_reg();
        let rows = index.rows;
        // Per criterion: the verdict of every class, and the null class's.
        let mut verdicts: smallvec::SmallVec<[(Vec<bool>, bool, bool); 4]> =
            smallvec::SmallVec::new();
        for (j, &(_, arg)) in plan.criteria.iter().enumerate() {
            let value = interpreter
                .evaluate_arena_ast_with_offset(arg, row_delta, col_delta, ds, reg)
                .ok()?
                .into_literal();
            let pred = crate::args::parse_criteria_for(&value, self.config.date_system).ok()?;
            if plan.single
                && plan.agg == Agg::Count
                && crate::builtins::utils::criteria_match_for(
                    &pred,
                    &LiteralValue::Empty,
                    self.config.date_system,
                )
            {
                return None;
            }
            let column = &index.columns[j];
            // Numeric text equality can match both text and numeric rows. A
            // single lane's classes cannot express that mask; use the walk.
            // Text-only columns can still use the indexed text verdicts.
            // It also matches date text by serial (`"36459"` matches
            // `'10/26/1999`), which the text classes cannot express either.
            if is_numeric_text_equality(&pred)
                && (!column.numbers(self, ds, sheet, rows)?.values.is_empty()
                    || column.has_date_text(self, ds, sheet, rows)?)
            {
                return None;
            }
            let verdict = match &pred {
                P::Gt(n) | P::Ge(n) | P::Lt(n) | P::Le(n) => {
                    number_verdicts(column.numbers(self, ds, sheet, rows)?, &pred, *n)?
                }
                // `=n` matches numeric and date text by value and `<>n`
                // matches every non-number row but numeric text: decline when
                // the column has such text, else the null class is all-unequal.
                P::Eq(LiteralValue::Number(_) | LiteralValue::Int(_))
                | P::Ne(LiteralValue::Number(_) | LiteralValue::Int(_)) => {
                    if column.has_numeric_text(self, ds, sheet, rows)?
                        || (matches!(pred, P::Eq(_))
                            && column.has_date_text(self, ds, sheet, rows)?)
                    {
                        return None;
                    }
                    let x = match &pred {
                        P::Eq(LiteralValue::Number(x)) | P::Ne(LiteralValue::Number(x)) => *x,
                        P::Eq(LiteralValue::Int(i)) | P::Ne(LiteralValue::Int(i)) => *i as f64,
                        _ => unreachable!(),
                    };
                    number_verdicts(column.numbers(self, ds, sheet, rows)?, &pred, x)?
                }
                P::Eq(LiteralValue::Text(t)) | P::Ne(LiteralValue::Text(t)) if !t.is_empty() => {
                    text_verdicts(
                        column.texts(self, ds, sheet, rows)?,
                        matches!(pred, P::Ne(_)),
                        t,
                    )
                }
                _ => return None,
            };
            verdicts.push(verdict);
        }
        // Rows grouped by class tuple: a member's matching rows are the
        // tuples every verdict admits (no per-row checks).
        let kinds: smallvec::SmallVec<[bool; 4]> = verdicts.iter().map(|v| v.2).collect();
        let grouped = if index.group {
            Self::combos(index, &kinds)
        } else {
            None
        };
        let exact_rows = if let Some(combos) = grouped {
            let admitted = |classes: &[u32]| {
                classes
                    .iter()
                    .zip(&verdicts)
                    .all(|(&class, (per_class, null_match, _))| {
                        if class == u32::MAX {
                            *null_match
                        } else {
                            per_class[class as usize]
                        }
                    })
            };
            let hits: smallvec::SmallVec<[usize; 4]> = (0..combos.classes.len())
                .filter(|&k| admitted(&combos.classes[k]))
                .collect();
            if let [only] = hits.as_slice() {
                // A run has one aggregate and one immutable target. Predicates
                // admitting the same class tuple select exactly the same rows.
                return combos.results[*only]
                    .get_or_init(|| {
                        self.reduce_criteria_rows(
                            plan,
                            index,
                            ds,
                            sheet,
                            combos.rows[*only].iter().copied(),
                        )
                    })
                    .clone();
            }
            let mut rows: Vec<u32> = hits
                .iter()
                .flat_map(|&k| combos.rows[k].iter().copied())
                .collect();
            rows.sort_unstable();
            Some(rows)
        } else {
            None
        };
        // The most selective criterion drives (fewest matching rows).
        let matching = |j: usize| -> usize {
            let (per_class, null_match, is_text) = &verdicts[j];
            let column = &index.columns[j];
            let (rows, null_rows): (&[Vec<u32>], &[u32]) = if *is_text {
                let c = column
                    .texts
                    .get()
                    .and_then(Option::as_ref)
                    .expect("text classes");
                (&c.rows, &c.null_rows)
            } else {
                let c = column
                    .numbers
                    .get()
                    .and_then(Option::as_ref)
                    .expect("number classes");
                (&c.rows, &c.null_rows)
            };
            per_class
                .iter()
                .zip(rows)
                .filter(|(m, _)| **m)
                .map(|(_, r)| r.len())
                .sum::<usize>()
                + if *null_match { null_rows.len() } else { 0 }
        };
        let exact = exact_rows.is_some();
        let driver = (0..verdicts.len()).min_by_key(|&j| matching(j))?;
        let mut rows: Vec<u32> = if let Some(rows) = exact_rows {
            rows
        } else {
            let (per_class, null_match, is_text) = &verdicts[driver];
            let column = &index.columns[driver];
            let (class_rows, null_rows): (&[Vec<u32>], &[u32]) = if *is_text {
                let c = column
                    .texts
                    .get()
                    .and_then(Option::as_ref)
                    .expect("text classes");
                (&c.rows, &c.null_rows)
            } else {
                let c = column
                    .numbers
                    .get()
                    .and_then(Option::as_ref)
                    .expect("number classes");
                (&c.rows, &c.null_rows)
            };
            let mut rows: Vec<u32> = per_class
                .iter()
                .zip(class_rows)
                .filter(|(m, _)| **m)
                .flat_map(|(_, r)| r.iter().copied())
                .collect();
            if *null_match {
                rows.extend_from_slice(null_rows);
            }
            rows
        };
        if !exact {
            rows.sort_unstable();
        }
        let passes = |row: u32| {
            exact
                || verdicts
                    .iter()
                    .enumerate()
                    .all(|(j, (per_class, null_match, is_text))| {
                        let column = &index.columns[j];
                        let class = if *is_text {
                            column
                                .texts
                                .get()
                                .and_then(Option::as_ref)
                                .expect("text classes")
                                .of_row[row as usize]
                        } else {
                            column
                                .numbers
                                .get()
                                .and_then(Option::as_ref)
                                .expect("number classes")
                                .of_row[row as usize]
                        };
                        if class == u32::MAX {
                            *null_match
                        } else {
                            per_class[class as usize]
                        }
                    })
        };
        self.reduce_criteria_rows(
            plan,
            index,
            ds,
            sheet,
            rows.into_iter().filter(|&r| passes(r)),
        )
    }

    fn reduce_criteria_rows(
        &self,
        plan: &CriteriaPlan,
        index: &CriteriaIndex,
        ds: &DataStore,
        sheet: &str,
        rows: impl Iterator<Item = u32>,
    ) -> Option<LiteralValue> {
        if plan.agg == Agg::Count {
            return Some(LiteralValue::Number(rows.count() as f64));
        }
        let (values, valid) = self.target_lane(index, ds, sheet)?;
        let mut sum = 0.0;
        let mut count = 0usize;
        // The target lane stores +0 for each invalid number. This is the
        // scalar builtin's sequential addition order across chunk boundaries.
        for row in rows {
            sum += values[row as usize];
            count += usize::from(valid[row as usize]);
        }
        Some(match plan.agg {
            Agg::Sum => crate::builtins::utils::aggregate_result(sum),
            _ if count == 0 => LiteralValue::Error(ExcelError::new_div()),
            _ => crate::builtins::utils::aggregate_result(sum / count as f64),
        })
    }
}

/// Distinct numbers of a single-column view as `numbers_slices` yields
/// them (the numeric mask's input), or `None` if the segments do not tile
/// the rows.
fn index_numbers(view: &RangeView<'_>, rows: usize) -> Option<Classes<f64>> {
    let mut out = Classes {
        of_row: Vec::with_capacity(rows),
        values: Vec::new(),
        rows: Vec::new(),
        null_rows: Vec::new(),
        keys: Default::default(),
    };
    let mut by_bits: rustc_hash::FxHashMap<u64, u32> = rustc_hash::FxHashMap::default();
    let mut next = 0usize;
    for seg in view.numbers_slices() {
        let (start, len, cols) = seg.ok()?;
        let lane = cols.first()?;
        if start != next || lane.len() != len {
            return None;
        }
        for i in 0..len {
            let row = (start + i) as u32;
            let class = lane.is_valid(i).then(|| {
                let x = crate::numeric_cmp::canonicalize_zero(lane.value(i));
                *by_bits.entry(x.to_bits()).or_insert_with(|| {
                    out.values.push(x);
                    out.rows.push(Vec::new());
                    (out.values.len() - 1) as u32
                })
            });
            out.push(row, class);
        }
        next += len;
    }
    (next == rows).then_some(out)
}

/// Distinct lowered texts of a single-column view as the text mask reads
/// them (`slice_lowered_text` per row chunk), or `None` if the chunks do
/// not tile the rows.
fn index_texts(view: &RangeView<'_>, rows: usize) -> Option<Classes<String>> {
    let mut out = Classes {
        of_row: Vec::with_capacity(rows),
        values: Vec::new(),
        rows: Vec::new(),
        null_rows: Vec::new(),
        keys: Default::default(),
    };
    let mut by_text: rustc_hash::FxHashMap<String, u32> = rustc_hash::FxHashMap::default();
    let mut next = 0usize;
    for chunk in view.iter_row_chunks() {
        let chunk = chunk.ok()?;
        if chunk.row_start != next {
            return None;
        }
        let slices = view.slice_lowered_text(chunk.row_start, chunk.row_len);
        if slices.is_empty() {
            return None;
        }
        let lane = slices[0].as_ref();
        if lane.is_some_and(|l| l.len() != chunk.row_len) {
            return None;
        }
        for i in 0..chunk.row_len {
            let row = (chunk.row_start + i) as u32;
            let class = lane.filter(|l| l.is_valid(i)).map(|l| {
                let s = l.value(i);
                match by_text.get(s) {
                    Some(&c) => c,
                    None => {
                        out.values.push(s.to_string());
                        out.rows.push(Vec::new());
                        let c = (out.values.len() - 1) as u32;
                        by_text.insert(s.to_string(), c);
                        c
                    }
                }
            });
            out.push(row, class);
        }
        next += chunk.row_len;
    }
    (next == rows).then_some(out)
}

/// A numeric predicate's verdict per number class using Excel's
/// 15-significant-digit comparator (-0.0 == +0.0); non-numbers are null, so
/// no match (except `<>`).
fn number_verdicts(classes: &Classes<f64>, pred: &P, n: f64) -> Option<(Vec<bool>, bool, bool)> {
    let op = match pred {
        P::Gt(_) => crate::numeric_cmp::NumericCmpOp::Gt,
        P::Ge(_) => crate::numeric_cmp::NumericCmpOp::Ge,
        P::Lt(_) => crate::numeric_cmp::NumericCmpOp::Lt,
        P::Le(_) => crate::numeric_cmp::NumericCmpOp::Le,
        P::Eq(_) => crate::numeric_cmp::NumericCmpOp::Eq,
        P::Ne(_) => crate::numeric_cmp::NumericCmpOp::Ne,
        _ => return None,
    };
    let bools = classes.values.iter().map(|&v| op.eval(v, n)).collect();
    // A non-number row (blank, text, boolean, error) never equals a number.
    Some((bools, matches!(pred, P::Ne(_)), false))
}

/// Compare each distinct lowered text directly. Literal equality does not
/// require a LIKE pattern or a compiled Unicode regular expression.
fn text_verdicts(classes: &Classes<String>, ne: bool, text: &str) -> (Vec<bool>, bool, bool) {
    // Each distinct value's key is built once per column, the criterion's once here.
    let key = crate::builtins::utils::text_equality_key(text);
    let verdicts = classes
        .values
        .iter()
        .zip(classes.folded_keys())
        .map(|(value, value_key)| {
            let equal = if value.is_ascii() && text.is_ascii() {
                value.eq_ignore_ascii_case(text)
            } else {
                *value_key == key
            };
            equal != ne
        })
        .collect();
    (verdicts, ne, true)
}

#[cfg(test)]
mod literal_text_tests {
    use crate::engine::{Engine, EvalConfig, FormulaPlaneMode};
    use crate::test_workbook::TestWorkbook;
    use formualizer_common::LiteralValue;
    use formualizer_parse::parser::parse;

    /// `_` and `%` in an `=` text criterion are literal, as in Excel: the
    /// literal matcher compares punctuation directly, so `"a_c"` does
    /// not meet `abc` and `"50%"` does not meet `50x`.
    #[test]
    fn family_text_equality_keeps_like_punctuation_literal() {
        let texts = ["abc", "a_c", "50%", "50x", "x", "Straße"];
        let rows = 40u32;
        for mode in [
            FormulaPlaneMode::Off,
            FormulaPlaneMode::AuthoritativeExperimental,
        ] {
            for family in [false, true] {
                let mut engine = Engine::new(
                    TestWorkbook::new(),
                    EvalConfig {
                        family_execution: family,
                        ..EvalConfig::default()
                    }
                    .with_formula_plane_mode(mode),
                );
                for row in 1..=rows {
                    let text = texts[(row as usize - 1) % texts.len()];
                    let criterion = match row % 3 {
                        0 => "STRASSE",
                        1 => "a_c",
                        _ => "50%",
                    };
                    engine
                        .set_cell_value("Sheet1", row, 1, LiteralValue::Text(text.into()))
                        .unwrap();
                    engine
                        .set_cell_value("Sheet1", row, 3, LiteralValue::Text(criterion.into()))
                        .unwrap();
                    let formula = format!("=COUNTIF($A$1:$A${rows},C{row})");
                    engine
                        .set_cell_formula("Sheet1", row, 4, parse(&formula).unwrap())
                        .unwrap();
                }
                engine.evaluate_all().unwrap();
                // Punctuation matches 7 rows and STRASSE matches 6.
                for row in 1..=rows {
                    assert_eq!(
                        engine.get_cell_value("Sheet1", row, 4),
                        Some(LiteralValue::Number(if row % 3 == 0 { 6.0 } else { 7.0 })),
                        "mode={mode:?} family={family} row={row}"
                    );
                }
                if family {
                    assert!(engine.family_members_for_test() > 0);
                }
            }
        }
    }
}
