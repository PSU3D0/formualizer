//! Load-time formula families from source text: the selection switch and
//! the counters loaders report under `FZ_DEBUG_LOAD` / `FZ_DEBUG_RECALC`.

use std::sync::{Arc, Mutex};

use formualizer_parse::parser::{ASTNode, ASTNodeType, ReferenceType};
use formualizer_parse::template_lex::{RelocatedMatch, SlotRef};

use super::formula_ingest::GroupedFamily;
use super::{Engine, FormulaFamilyGrouper, FormulaIngestRecord};
use crate::traits::EvaluationContext;

/// How load-time staging treats formula text that may be a relocated copy
/// of a formula already parsed on the same sheet. Selected per engine from
/// `FZ_SOURCE_FAMILIES` (`off`/`0`: `Off`; `oracle`: `Oracle`; otherwise
/// `On`) and overridable with `Engine::set_source_family_mode`.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SourceFamilyMode {
    /// Parse every formula (the previous behaviour).
    Off,
    /// Stage proven copies without parsing them.
    #[default]
    On,
    /// As `On`, and also parse every proven copy and check it against its
    /// template; a mismatch is counted, reported and parsed instead.
    Oracle,
}

impl SourceFamilyMode {
    pub fn from_env() -> Self {
        match std::env::var("FZ_SOURCE_FAMILIES") {
            Ok(v) if v == "0" || v.eq_ignore_ascii_case("off") => Self::Off,
            Ok(v) if v.eq_ignore_ascii_case("oracle") => Self::Oracle,
            _ => Self::On,
        }
    }
}

/// Load-time formula staging counters.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourceFamilyCounters {
    /// Formula texts staged.
    pub formulas: u64,
    /// Formula texts parsed, and their bytes.
    pub parse_calls: u64,
    pub parse_bytes: u64,
    /// Formula texts answered by the per-load parse cache.
    pub parse_cache_hits: u64,
    /// Parsed formulas that became members of an adjacent family.
    pub parsed_members: u64,
    /// Parsed templates certified for relocation, and those that were not.
    pub templates_certified: u64,
    pub templates_uncertified: u64,
    /// Proven members staged without parsing: through shared-formula
    /// identity, and through adjacency.
    pub shared_members: u64,
    pub adjacent_members: u64,
    /// Ordinary formulas instantiated with a mix of fixed and relocated references.
    pub specialized_ordinary: u64,
    /// Unparsed candidates that fell back to parsing, by reason.
    pub fallback_no_template: u64,
    pub fallback_mismatch: u64,
    pub fallback_off_grid: u64,
    /// Oracle mode: proven members checked by parsing, and mismatches.
    pub oracle_checked: u64,
    pub oracle_mismatches: u64,
}

static PROCESS_TOTALS: Mutex<SourceFamilyCounters> = Mutex::new(SourceFamilyCounters {
    formulas: 0,
    parse_calls: 0,
    parse_bytes: 0,
    parse_cache_hits: 0,
    parsed_members: 0,
    templates_certified: 0,
    templates_uncertified: 0,
    shared_members: 0,
    adjacent_members: 0,
    specialized_ordinary: 0,
    fallback_no_template: 0,
    fallback_mismatch: 0,
    fallback_off_grid: 0,
    oracle_checked: 0,
    oracle_mismatches: 0,
});

/// Totals over every engine of this process (development tools).
#[doc(hidden)]
pub fn source_family_process_totals() -> SourceFamilyCounters {
    *PROCESS_TOTALS.lock().unwrap_or_else(|e| e.into_inner())
}

impl SourceFamilyCounters {
    pub fn accumulate(&mut self, o: &Self) {
        self.formulas += o.formulas;
        self.parse_calls += o.parse_calls;
        self.parse_bytes += o.parse_bytes;
        self.parse_cache_hits += o.parse_cache_hits;
        self.parsed_members += o.parsed_members;
        self.templates_certified += o.templates_certified;
        self.templates_uncertified += o.templates_uncertified;
        self.shared_members += o.shared_members;
        self.adjacent_members += o.adjacent_members;
        self.specialized_ordinary += o.specialized_ordinary;
        self.fallback_no_template += o.fallback_no_template;
        self.fallback_mismatch += o.fallback_mismatch;
        self.fallback_off_grid += o.fallback_off_grid;
        self.oracle_checked += o.oracle_checked;
        self.oracle_mismatches += o.oracle_mismatches;
    }

    pub(crate) fn publish(&self) {
        PROCESS_TOTALS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .accumulate(self);
    }

    /// One `key=value` line for debug output.
    pub fn debug_line(&self) -> String {
        format!(
            "formulas={} parse_calls={} parse_bytes={} cache_hits={} parsed_members={} \
             templates_certified={} templates_uncertified={} shared_members={} \
             adjacent_members={} fallback_no_template={} fallback_mismatch={} \
             fallback_off_grid={} specialized_ordinary={} oracle_checked={} oracle_mismatches={}",
            self.formulas,
            self.parse_calls,
            self.parse_bytes,
            self.parse_cache_hits,
            self.parsed_members,
            self.templates_certified,
            self.templates_uncertified,
            self.shared_members,
            self.adjacent_members,
            self.fallback_no_template,
            self.fallback_mismatch,
            self.fallback_off_grid,
            self.specialized_ordinary,
            self.oracle_checked,
            self.oracle_mismatches,
        )
    }
}

/// A parsed family template certified for lexical relocation: its source
/// text and reference slots. A formula text that is this text with every
/// slot relocated by the offset from the template's anchor parses to the
/// template instantiated at that cell (see `certify_template`).
#[derive(Debug)]
pub(crate) struct LexicalTemplate {
    text: Box<str>,
    lexeme: formualizer_parse::template_lex::TemplateLexeme,
}

const MAX_SOURCE_ANCHORS: usize = 64;

/// Why an unparsed candidate was not staged as a member.
enum Miss {
    NoTemplate,
    Mismatch,
    OffGrid,
}

/// The parsed tree's relocating reference leaves, in source order; named
/// references stay fixed source bytes. `None` for excluded node kinds.
fn reference_leaves<'a>(
    ast: &'a ASTNode,
    out: &mut Vec<(&'a str, &'a ReferenceType)>,
) -> Option<()> {
    match &ast.node_type {
        ASTNodeType::Literal(_) | ASTNodeType::Omitted => {}
        ASTNodeType::Reference {
            reference: ReferenceType::NamedRange(_),
            ..
        } => {}
        ASTNodeType::Reference {
            original,
            reference,
        } => out.push((original, reference)),
        ASTNodeType::UnaryOp { expr, .. } => reference_leaves(expr, out)?,
        ASTNodeType::BinaryOp { left, right, .. } => {
            reference_leaves(left, out)?;
            reference_leaves(right, out)?;
        }
        ASTNodeType::Function { args, .. } => {
            for arg in args {
                reference_leaves(arg, out)?;
            }
        }
        ASTNodeType::Call { .. } | ASTNodeType::Array(_) => return None,
    }
    Some(())
}

fn slot_is(reference: &ReferenceType, slot: SlotRef) -> bool {
    match (reference, slot) {
        (
            ReferenceType::Cell {
                sheet: _,
                row,
                col,
                row_abs,
                col_abs,
            },
            SlotRef::Cell(p),
        ) => (*row, *col, *row_abs, *col_abs) == (p.row, p.col, p.row_abs, p.col_abs),
        (
            ReferenceType::Range {
                sheet: _,
                start_row: Some(sr),
                start_col: Some(sc),
                end_row: Some(er),
                end_col: Some(ec),
                start_row_abs,
                start_col_abs,
                end_row_abs,
                end_col_abs,
            },
            SlotRef::Range(a, b),
        ) => {
            (*sr, *sc, *start_row_abs, *start_col_abs) == (a.row, a.col, a.row_abs, a.col_abs)
                && (*er, *ec, *end_row_abs, *end_col_abs) == (b.row, b.col, b.row_abs, b.col_abs)
        }
        _ => false,
    }
}

impl<R: EvaluationContext> Engine<R> {
    fn source_families_active(&self) -> bool {
        self.source_family_mode != SourceFamilyMode::Off && self.config.formula_compression
    }

    /// Certify `ast`, the parse of `text` interned as `template`, for
    /// lexical relocation. The parser's tokenizer finds the reference
    /// coordinate slots of `text` (canonical A1 cells and finite ranges,
    /// fixed bytes elsewhere, including qualifiers and defined names);
    /// the tree's relocating reference leaves must be exactly those slots,
    /// in order, each spelled as its reference's rendering, and the template
    /// must need no structural
    /// rewrite. Then replacing every slot by the canonical spelling of its
    /// relocated reference changes only those tokens' text, so the parse
    /// of the result is the template with each reference relocated and
    /// re-rendered, which is how a family member is instantiated.
    fn certify_template(
        &self,
        text: &str,
        ast: &ASTNode,
        template: crate::engine::arena::AstNodeId,
    ) -> Option<LexicalTemplate> {
        let lexeme = formualizer_parse::template_lex::lex_template_for_certified_ast(text)?;
        let mut leaves = Vec::with_capacity(lexeme.slots().len());
        reference_leaves(ast, &mut leaves)?;
        if leaves.len() != lexeme.slots().len() {
            return None;
        }
        for ((original, reference), slot) in leaves.iter().zip(lexeme.slots()) {
            // The structural comparator rejects qualifiers absent from the
            // registry, even when relocation leaves their spelling unchanged.
            if let ReferenceType::Cell {
                sheet: Some(name), ..
            }
            | ReferenceType::Range {
                sheet: Some(name), ..
            } = reference
                && self.graph.sheet_reg().get_id(name).is_none()
            {
                return None;
            }
            let coordinates = original
                .rsplit_once('!')
                .map_or(*original, |(_, suffix)| suffix);
            if coordinates != &text[slot.start as usize..slot.end as usize]
                || !slot_is(reference, slot.reference)
                || reference.normalise() != *original
            {
                return None;
            }
        }
        if !self.graph.template_renders_all_refs(template) {
            return None;
        }
        Some(LexicalTemplate {
            text: text.into(),
            lexeme,
        })
    }

    /// Stage formula `text` (with its leading `=`) at 1-based `(row, col)`
    /// as a member of a family without parsing it, when it is exactly a
    /// certified template's text relocated to this cell. The candidates
    /// are the family of the formula directly above (else the one directly
    /// left), as load-time grouping of parsed formulas compares, then the
    /// root of the formula's shared-formula family (`shared`, a sheet-local
    /// identity) when one was certified. A member always references its
    /// family's root template, never a chain of copies. `None` means the
    /// caller parses the formula as before.
    #[doc(hidden)]
    ///
    /// # Panics
    /// See [Engine::is_poisoned] for the permanent poison refusal contract.
    pub fn stage_relocated_text(
        &mut self,
        grouper: &mut FormulaFamilyGrouper,
        row: u32,
        col: u32,
        text: &str,
        shared: Option<u64>,
    ) -> Option<FormulaIngestRecord> {
        self.assert_not_poisoned();
        if !self.source_families_active() {
            return None;
        }
        let (row0, col0) = (row.saturating_sub(1), col.saturating_sub(1));
        let above = row0
            .checked_sub(1)
            .and_then(|r| grouper.by_col.get(&col0).filter(|(row, _)| *row == r))
            .map(|(_, family)| family.clone());
        let adjacent = above.or_else(|| {
            col0.checked_sub(1)
                .and_then(|c| {
                    grouper
                        .last
                        .as_ref()
                        .filter(|(row, col, _)| *row == row0 && *col == c)
                })
                .map(|(_, _, family)| family.clone())
        });
        let mut miss = None;
        if let Some(family) = adjacent {
            match self.match_family(&family, row0, col0, text, &mut grouper.counters) {
                Ok(()) => {
                    grouper.counters.adjacent_members += 1;
                    return Some(self.stage_lexical_member(grouper, row, col, family));
                }
                Err(m) => miss = Some((m, family.template, family.anchor)),
            }
        }
        if let Some(family) = shared.and_then(|key| grouper.shared_roots.get(&key).cloned())
            && miss
                .as_ref()
                .is_none_or(|(_, t, a)| (*t, *a) != (family.template, family.anchor))
        {
            match self.match_family(&family, row0, col0, text, &mut grouper.counters) {
                Ok(()) => {
                    grouper.counters.shared_members += 1;
                    return Some(self.stage_lexical_member(grouper, row, col, family));
                }
                Err(m) => miss = Some((m, family.template, family.anchor)),
            }
        }
        if let Some((miss, _, _)) = miss {
            let c = &mut grouper.counters;
            match miss {
                Miss::NoTemplate => c.fallback_no_template += 1,
                Miss::Mismatch => c.fallback_mismatch += 1,
                Miss::OffGrid => c.fallback_off_grid += 1,
            }
        }
        None
    }

    /// Reuse an ordinary source formula whose selected references shift while
    /// the remaining reference spellings stay fixed. Returns an owned formula.
    #[doc(hidden)]
    pub fn stage_ordinary_from_template(
        &mut self,
        grouper: &mut FormulaFamilyGrouper,
        row: u32,
        col: u32,
        text: &str,
    ) -> Option<FormulaIngestRecord> {
        self.assert_not_poisoned();
        if !self.source_families_active() || self.source_family_mode != SourceFamilyMode::On {
            return None;
        }
        let (row0, col0) = (row.saturating_sub(1), col.saturating_sub(1));
        let candidates = [
            grouper.mixed_by_col.get(&col0).cloned(),
            grouper
                .mixed_last
                .as_ref()
                .filter(|(r, _)| *r == row0)
                .map(|(_, f)| f.clone()),
        ];
        for family in candidates.into_iter().flatten() {
            let Some(lexical) = &family.lexical else {
                continue;
            };
            let dr = i64::from(row0) - i64::from(family.anchor.0);
            let dc = i64::from(col0) - i64::from(family.anchor.1);
            let Some(edits) = lexical
                .lexeme
                .mixed_reference_edits(&lexical.text, text, dr, dc)
            else {
                continue;
            };
            let Some(ast) = self
                .graph
                .specialize_reference_edits(family.template, edits, dr, dc)
            else {
                continue;
            };
            debug_assert!(formualizer_parse::parser::parse(text).is_ok_and(|parsed| {
                self.graph
                    .relocated_member_oracle(ast, (row0, col0), row0, col0, &parsed)
            }));
            self.note_staged_formula(grouper, row, col, ast);
            grouper.mixed_by_col.insert(col0, family.clone());
            grouper.mixed_last = Some((row0, family));
            grouper.counters.specialized_ordinary += 1;
            return Some(FormulaIngestRecord::new(row, col, ast, Some(text.into())));
        }
        None
    }

    /// Bind one source anchor after ordinary staging. The adapter supplies the exact
    /// spans its translator rewrites (in the normalized text, including leading '=').
    /// A source rectangle only limits placement: membership still requires an
    /// explicit descendant record for this same shared ID.
    #[doc(hidden)]
    pub fn certify_shared_source_anchor(
        &self,
        grouper: &mut FormulaFamilyGrouper,
        shared: u64,
        anchor: super::SourceCoord,
        range: Option<super::SourceRect>,
        text: &str,
        source_spans: impl FnOnce() -> Vec<(usize, usize)>,
    ) {
        self.assert_not_poisoned();
        grouper.source_anchors.remove(&shared);
        if !self.source_families_active() || self.source_family_mode != SourceFamilyMode::On {
            return;
        }
        let Some(range) = range.filter(|r| {
            r.start == anchor
                && r.end != anchor
                && r.start.row <= r.end.row
                && r.start.col <= r.end.col
                && r.end.row <= formualizer_common::address::PackedSheetCell::MAX_ROW0
                && r.end.col <= formualizer_common::address::PackedSheetCell::MAX_COL0
        }) else {
            return;
        };
        let Some((r, c, family)) = &grouper.last else {
            return;
        };
        if (*r, *c) != (anchor.row, anchor.col) {
            return;
        }
        let Some(root) = family.lexical.as_ref() else {
            return;
        };
        let dr = i64::from(anchor.row) - i64::from(family.anchor.0);
        let dc = i64::from(anchor.col) - i64::from(family.anchor.1);
        if root.lexeme.match_relocated(&root.text, text, dr, dc) != RelocatedMatch::Match {
            return;
        }
        let relocated;
        let lexeme = if root.text.as_ref() == text {
            &root.lexeme
        } else {
            let Some(lexeme) =
                formualizer_parse::template_lex::lex_template_for_certified_ast(text)
            else {
                return;
            };
            relocated = lexeme;
            &relocated
        };
        // Identical canonical coordinates at identical spans imply identical translations.
        // Each grid and ordering constraint is affine in just one coordinate, so
        // checking its minimum and maximum suffices for the entire rectangle.
        if lexeme
            .slots()
            .iter()
            .map(|s| (s.start as usize, s.end as usize))
            .eq(source_spans())
            && lexeme.can_relocate(
                i64::from(range.end.row - anchor.row),
                i64::from(range.end.col - anchor.col),
            )
        {
            if grouper.source_anchors.len() == MAX_SOURCE_ANCHORS {
                // In row-major source order these rectangles are finished. An
                // out-of-order follower can always use exact replay instead.
                grouper
                    .source_anchors
                    .retain(|_, (range, _)| range.end >= anchor);
                if grouper.source_anchors.len() == MAX_SOURCE_ANCHORS {
                    let oldest = *grouper
                        .source_anchors
                        .iter()
                        .min_by_key(|(_, (r, _))| r.end)
                        .expect("full cache")
                        .0;
                    grouper.source_anchors.remove(&oldest);
                }
            }
            grouper
                .source_anchors
                .insert(shared, (range, family.clone()));
        }
    }

    /// Stage an explicit source descendant covered by its certified source anchor.
    #[doc(hidden)]
    pub fn stage_certified_shared_descendant(
        &mut self,
        grouper: &mut FormulaFamilyGrouper,
        shared: u64,
        coord: super::SourceCoord,
    ) -> Option<FormulaIngestRecord> {
        self.assert_not_poisoned();
        let (range, family) = grouper.source_anchors.get(&shared)?;
        if !self.source_families_active()
            || self.source_family_mode != SourceFamilyMode::On
            || !(range.start.row..=range.end.row).contains(&coord.row)
            || !(range.start.col..=range.end.col).contains(&coord.col)
        {
            return None;
        }
        let family = family.clone();
        grouper.note_formula();
        grouper.counters.shared_members += 1;
        Some(self.stage_lexical_member(grouper, coord.row + 1, coord.col + 1, family))
    }

    fn match_family(
        &self,
        family: &GroupedFamily,
        row0: u32,
        col0: u32,
        text: &str,
        counters: &mut SourceFamilyCounters,
    ) -> Result<(), Miss> {
        let Some(lexical) = family.lexical.as_deref() else {
            return Err(Miss::NoTemplate);
        };
        let dr = i64::from(row0) - i64::from(family.anchor.0);
        let dc = i64::from(col0) - i64::from(family.anchor.1);
        match lexical.lexeme.match_relocated(&lexical.text, text, dr, dc) {
            RelocatedMatch::Match => {}
            RelocatedMatch::Mismatch => return Err(Miss::Mismatch),
            RelocatedMatch::OffGrid => return Err(Miss::OffGrid),
        }
        let oracle = self.source_family_mode == SourceFamilyMode::Oracle;
        if oracle || cfg!(debug_assertions) {
            let agrees = formualizer_parse::parser::parse(text).is_ok_and(|own| {
                self.graph
                    .relocated_member_oracle(family.template, family.anchor, row0, col0, &own)
            });
            if oracle {
                counters.oracle_checked += 1;
                if !agrees {
                    counters.oracle_mismatches += 1;
                    eprintln!(
                        "[fz][families] oracle mismatch at R{}C{}: {text:?} is not {:?} (anchor R{}C{}) relocated by ({dr}, {dc})",
                        row0 + 1,
                        col0 + 1,
                        lexical.text,
                        family.anchor.0 + 1,
                        family.anchor.1 + 1,
                    );
                    return Err(Miss::Mismatch);
                }
            } else {
                assert!(
                    agrees,
                    "relocated formula {text:?} at R{}C{} is not {:?} (anchor R{}C{}) relocated",
                    row0 + 1,
                    col0 + 1,
                    lexical.text,
                    family.anchor.0 + 1,
                    family.anchor.1 + 1,
                );
            }
        }
        Ok(())
    }

    fn stage_lexical_member(
        &mut self,
        grouper: &mut FormulaFamilyGrouper,
        row: u32,
        col: u32,
        family: GroupedFamily,
    ) -> FormulaIngestRecord {
        let (row0, col0) = (row.saturating_sub(1), col.saturating_sub(1));
        let record = FormulaIngestRecord::member(row, col, family.template, family.anchor);
        grouper.members += 1;
        grouper.note(row0, col0, family);
        record
    }

    /// After `text` at 1-based `(row, col)` was parsed to `ast` and staged
    /// as `record` (by [`Self::stage_formula_ast`]): certify a new template
    /// for lexical relocation, and make the formula's family the root of
    /// its shared-formula family (`shared`) when that has none yet. Only
    /// for a successful parse of exactly `text`.
    #[doc(hidden)]
    ///
    /// # Panics
    /// See [Engine::is_poisoned] for the permanent poison refusal contract.
    pub fn note_parsed_text(
        &mut self,
        grouper: &mut FormulaFamilyGrouper,
        row: u32,
        col: u32,
        text: &str,
        ast: &ASTNode,
        record: &FormulaIngestRecord,
        shared: Option<u64>,
    ) {
        self.assert_not_poisoned();
        if !self.source_families_active() {
            return;
        }
        let (row0, col0) = (row.saturating_sub(1), col.saturating_sub(1));
        if !record.is_family_member() {
            match self.certify_template(text, ast, record.ast_id) {
                Some(lexical) => {
                    grouper.counters.templates_certified += 1;
                    grouper.attach_lexical(row0, col0, Arc::new(lexical));
                    if shared.is_none()
                        && let Some((_, _, family)) = &grouper.last
                    {
                        grouper.mixed_by_col.insert(col0, family.clone());
                        grouper.mixed_last = Some((row0, family.clone()));
                    }
                }
                None => grouper.counters.templates_uncertified += 1,
            }
        }
        if let Some(key) = shared
            && !grouper.shared_roots.contains_key(&key)
            && let Some((_, family)) = grouper.by_col.get(&col0).filter(|(r, _)| *r == row0)
            && family.lexical.is_some()
        {
            let family = family.clone();
            grouper.shared_roots.insert(key, family);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EvalConfig;
    use crate::test_workbook::TestWorkbook;
    use formualizer_parse::parser::parse;

    fn engine() -> Engine<TestWorkbook> {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine.graph.sheet_id_mut("Sheet1");
        engine.graph.sheet_id_mut("Sheet2");
        engine.graph.sheet_id_mut("Sheet 2");
        engine
    }

    #[test]
    fn ordinary_formulas_keep_their_unshifted_references() {
        let mut engine = engine();
        engine.set_source_family_mode(SourceFamilyMode::On);
        let mut grouper = FormulaFamilyGrouper::new();
        let root = "=IF(A1=Rate,(Sheet2!B2+A1)*2,SUM($D$1:E2))";
        let ast = parse(root).unwrap();
        let record = engine.stage_formula_ast(&mut grouper, 1, 3, &ast, None);
        engine.note_parsed_text(&mut grouper, 1, 3, root, &ast, &record, None);
        for (row, text) in [
            (2, "=IF(A2=Rate,(Sheet2!B2+A2)*2,SUM($D$1:E3))"),
            (3, "=IF(A3=Rate,(Sheet2!B2+A3)*2,SUM($D$1:E4))"),
        ] {
            let record = engine
                .stage_ordinary_from_template(&mut grouper, row, 3, text)
                .unwrap();
            assert!(!record.is_family_member());
            assert_eq!(record.formula_text.as_deref(), Some(text));
            assert!(engine.graph.relocated_member_oracle(
                record.ast_id,
                (row - 1, 2),
                row - 1,
                2,
                &parse(text).unwrap()
            ));
        }
        assert_eq!(grouper.counters.specialized_ordinary, 2);
        // Different constants, sheet names or reference axes require a real parse.
        for formula in [
            "=IF(A4=Rate,(Sheet2!B2+A4)*3,SUM($D$1:E5))",
            "=IF(A4=Rate,(Sheet1!B2+A4)*2,SUM($D$1:E5))",
            "=IF(A4=Rate,(Sheet2!B2+A4)*2,SUM($D$1:$E5))",
        ] {
            assert!(
                engine
                    .stage_ordinary_from_template(&mut grouper, 4, 3, formula)
                    .is_none()
            );
        }
    }

    #[test]
    fn certification_supports_parsed_family_syntax_without_follower_parsing() {
        let mut engine = engine();
        for (root, follower) in [
            ("=A1 + B1", "=A2 + B2"),
            ("=SUM(\tA1,\nB1)", "=SUM(\tA2,\nB2)"),
            ("=Sheet2!A1+'Sheet 2'!B1", "=Sheet2!A2+'Sheet 2'!B2"),
            ("=@(A1:A10)", "=@(A2:A11)"),
            ("=Rate*A1", "=Rate*A2"),
            ("=SPDVOL(A1)+INDEX(B1:B10,1)", "=SPDVOL(A2)+INDEX(B2:B11,1)"),
        ] {
            let ast = parse(root).unwrap();
            let template = engine.intern_formula_ast(&ast);
            let lexical = engine
                .certify_template(root, &ast, template)
                .unwrap_or_else(|| panic!("uncertified {root}"));
            assert_eq!(
                lexical.lexeme.match_relocated(root, follower, 1, 0),
                RelocatedMatch::Match,
                "{root}"
            );
            let own = parse(follower).unwrap();
            assert!(
                engine
                    .graph
                    .relocated_member_oracle(template, (0, 0), 1, 0, &own),
                "{root}"
            );
            assert_eq!(
                lexical
                    .lexeme
                    .match_relocated(root, &format!("{follower} "), 1, 0),
                RelocatedMatch::Mismatch
            );
        }
    }

    #[test]
    fn certification_keeps_structural_and_unsupported_reference_fallbacks() {
        let mut engine = engine();
        for text in [
            "=Table1[Col]",
            "={1,2;3,4}",
            "=A1#",
            "=SUM(A:A)",
            "=Sheet1:Sheet2!A1",
            "=Missing!A1",
            "=[1]Sheet1!A1",
            "=#REF!",
            "=a1",
            "=A01",
        ] {
            let ast = parse(text).unwrap();
            let template = engine.intern_formula_ast(&ast);
            assert!(
                engine.certify_template(text, &ast, template).is_none(),
                "{text}"
            );
        }
    }
}
