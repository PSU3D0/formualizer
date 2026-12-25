//! Program 2 memoized family runs (P2-M4, first cut for criteria aggregates
//! and lookups): members of a run whose template is `SUMIF(S)`,
//! `COUNTIF(S)`, `AVERAGEIF(S)`, `VLOOKUP`, `HLOOKUP` or `MATCH` with every
//! range argument absolute share the same ranges, so two members whose other
//! arguments evaluate to the same values (and formats) get the same result.
//! A run evaluates each distinct argument tuple once, through the walk, and
//! reuses its value and format for the members that repeat it (a report
//! filled from a few dimension keys). Exact by construction: the reused
//! result is the walk's result for identical inputs.

use super::*;
use crate::engine::arena::{AstNodeData, CompactRefType, DataStore};
use crate::format::FormatId;
use crate::function::FamilyKernel;

/// The template's argument nodes that vary per member (everything that is
/// not an absolute reference).
pub(super) struct MemoPlan {
    pub(super) key_args: smallvec::SmallVec<[AstNodeId; 8]>,
}

impl MemoPlan {
    pub(super) fn plan(
        functions: &crate::interpreter::ResolvedFunctions,
        ds: &DataStore,
        template: AstNodeId,
    ) -> Option<Self> {
        let AstNodeData::Function { name_id, .. } = ds.get_node(template)? else {
            return Self::plan_general(functions, ds, template);
        };
        let fun = functions.get(*name_id)?;
        if !matches!(
            crate::external_callbacks::metadata(fun, || None, || fun.family_kernel()),
            Some(FamilyKernel::CriteriaAggregate | FamilyKernel::Lookup)
        ) {
            return Self::plan_general(functions, ds, template);
        }
        let name = ds.resolve_ast_string(*name_id);
        let mut key_args = smallvec::SmallVec::new();
        for (index, &arg) in ds.get_args(template)?.iter().enumerate() {
            let by_address = arg_use(name, index, ArgUse::Content) == ArgUse::Address;
            match ds.get_node(arg)? {
                AstNodeData::Reference { ref_type, .. } => match ds.compact_ref(*ref_type) {
                    CompactRefType::Cell {
                        row_abs, col_abs, ..
                    } if *row_abs && *col_abs => {}
                    // Each bound absolute or open (a start of 0 or an end
                    // of u32::MAX: whole columns/rows), which relocation
                    // leaves in place.
                    CompactRefType::Range {
                        start_row,
                        start_col,
                        end_row,
                        end_col,
                        start_row_abs,
                        start_col_abs,
                        end_row_abs,
                        end_col_abs,
                        ..
                    } if (*start_row_abs || *start_row == 0)
                        && (*start_col_abs || *start_col == 0)
                        && (*end_row_abs || *end_row == u32::MAX)
                        && (*end_col_abs || *end_col == u32::MAX) => {}
                    // A relative single cell read as a range (SUMIF's
                    // `sum_range` extends from it): the cells it names vary
                    // with the member, whatever its own value (#716).
                    CompactRefType::Cell { .. } if by_address => return None,
                    // A relative single cell is a value that varies.
                    CompactRefType::Cell { .. } => key_args.push(arg),
                    // A relative range, a name, a table, 3-D or external:
                    // the argument itself varies (or may): no memo.
                    _ => return None,
                },
                // The same for every member, or part of a member's own
                // literal row, which is in its key.
                AstNodeData::Literal(_) | AstNodeData::Omitted if by_address => {}
                // An expression in a range position may return a reference
                // (`INDEX`, `IF`): its value does not say which cells.
                _ if by_address => return None,
                _ => {
                    // Key expressions are evaluated before the full call,
                    // including on memo hits. Only pure, context-free calls
                    // may be evaluated speculatively or skipped by reuse.
                    if !Self::pure_key_arg(functions, ds, arg) {
                        return None;
                    }
                    key_args.push(arg);
                }
            }
        }
        Some(Self { key_args })
    }

    pub(super) fn pure_key_arg(
        functions: &crate::interpreter::ResolvedFunctions,
        ds: &DataStore,
        id: AstNodeId,
    ) -> bool {
        match ds.get_node(id) {
            Some(AstNodeData::Function { name_id, .. }) => {
                super::lift::pure_listed_function(functions, ds.resolve_ast_string(*name_id))
                    && ds.get_args(id).is_some_and(|args| {
                        args.iter()
                            .all(|&arg| Self::pure_key_arg(functions, ds, arg))
                    })
            }
            Some(AstNodeData::UnaryOp { expr_id, .. }) => {
                Self::pure_key_arg(functions, ds, *expr_id)
            }
            Some(AstNodeData::BinaryOp {
                left_id, right_id, ..
            }) => {
                Self::pure_key_arg(functions, ds, *left_id)
                    && Self::pure_key_arg(functions, ds, *right_id)
            }
            Some(AstNodeData::Array { .. }) => {
                ds.get_array_elems(id).is_some_and(|(_, _, elems)| {
                    elems
                        .iter()
                        .all(|&elem| Self::pure_key_arg(functions, ds, elem))
                })
            }
            Some(
                AstNodeData::Literal(_) | AstNodeData::Omitted | AstNodeData::Reference { .. },
            ) => true,
            None => false,
        }
    }

    /// Program 3: any template whose members differ only in the values of
    /// relative single-cell references (every other reference the same
    /// cells for all members: rows absolute, ranges only as call arguments)
    /// through pure context-free functions, when it holds a lookup or a
    /// criteria aggregate (`INDEX(.., MATCH(C5, ..))`): those references are
    /// the key; equal keys give equal results.
    fn plan_general(
        functions: &crate::interpreter::ResolvedFunctions,
        ds: &DataStore,
        template: AstNodeId,
    ) -> Option<Self> {
        fn visit(
            functions: &crate::interpreter::ResolvedFunctions,
            ds: &DataStore,
            id: AstNodeId,
            as_arg: bool,
            usage: ArgUse,
            keys: &mut smallvec::SmallVec<[AstNodeId; 8]>,
            worth: &mut bool,
        ) -> Option<()> {
            match ds.get_node(id)? {
                AstNodeData::Literal(vref) => {
                    if matches!(ds.retrieve_value(*vref), LiteralValue::Array(_)) {
                        return None;
                    }
                }
                AstNodeData::Reference { ref_type, .. } => match ds.compact_ref(*ref_type) {
                    CompactRefType::Cell {
                        row_abs: true, row, ..
                    } if *row > 0 => {}
                    CompactRefType::Cell { row, col, .. } if *row > 0 && *col > 0 => {
                        // Where the reference itself is read, two members
                        // with equal values still name different cells
                        // (#716): `INT(SUMIF($A$1:$A$2,1,D1))`.
                        if usage == ArgUse::Address || keys.len() >= 8 {
                            return None;
                        }
                        keys.push(id);
                    }
                    CompactRefType::Range {
                        start_row,
                        end_row,
                        start_row_abs,
                        end_row_abs,
                        ..
                    } if as_arg
                        && (*start_row_abs || *start_row == 0)
                        && (*end_row_abs || *end_row == u32::MAX) => {}
                    _ => return None,
                },
                AstNodeData::UnaryOp { operator, expr_id } => {
                    use formualizer_parse::parser::UnaryOperator as U;
                    // Arithmetic reads its operand's value; `#` reads the
                    // reference. `@` over a range takes the cell in the
                    // member's own row, which no key says.
                    let usage = match operator {
                        U::Plus | U::Minus | U::Percent => ArgUse::Content,
                        U::ImplicitIntersection => return None,
                        _ => ArgUse::Address,
                    };
                    visit(functions, ds, *expr_id, false, usage, keys, worth)?
                }
                AstNodeData::BinaryOp {
                    operator,
                    left_id,
                    right_id,
                } => {
                    use formualizer_parse::parser::BinaryOperator as B;
                    // `D1:$D$9` is a different range for every member.
                    let usage = match operator {
                        B::Range | B::Union | B::Intersection => ArgUse::Address,
                        _ => ArgUse::Content,
                    };
                    visit(functions, ds, *left_id, false, usage, keys, worth)?;
                    visit(functions, ds, *right_id, false, usage, keys, worth)?;
                }
                AstNodeData::Function { name_id, .. } => {
                    let name = ds.resolve_ast_string(*name_id);
                    if !super::lift::pure_listed_function(functions, name) {
                        return None;
                    }
                    *worth |= MEMO_WORTH.iter().any(|f| f.eq_ignore_ascii_case(name));
                    for (index, &arg) in ds.get_args(id)?.iter().enumerate() {
                        let usage = arg_use(name, index, usage);
                        visit(functions, ds, arg, true, usage, keys, worth)?;
                    }
                }
                _ => return None,
            }
            Some(())
        }
        let mut key_args = smallvec::SmallVec::new();
        let mut worth = false;
        visit(
            functions,
            ds,
            template,
            false,
            ArgUse::Content,
            &mut key_args,
            &mut worth,
        )?;
        (worth && !key_args.is_empty()).then_some(Self { key_args })
    }
}

/// What a call reads of a single-cell reference in one argument position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ArgUse {
    /// The cell's value only: members whose cells hold equal values give
    /// equal results, so the value is a memo key.
    Content,
    /// The reference: which cells are read depends on where it points (a
    /// range position, an operand of `:`), so equal values are not equal
    /// inputs and the memo is not planned.
    Address,
}

/// How `function` (one of `lift::INVARIANT_FUNCTIONS`) uses its argument
/// `index` when the call itself is used as `outer`. A function that can
/// return one of its arguments as a reference (`IF`, `CHOOSE`) passes
/// `outer` on to it. A name this table does not know reads addresses: a
/// function added to the invariant list is not memoized by value until its
/// positions are listed here.
pub(super) fn arg_use(function: &str, index: usize, outer: ArgUse) -> ArgUse {
    use ArgUse::{Address, Content};
    let name = function.to_ascii_uppercase();
    match name.as_str() {
        "IF" | "CHOOSE" => {
            if index == 0 {
                Content
            } else {
                outer
            }
        }
        // The conditions are read by value; each value argument can be the result.
        "IFS" => {
            if index.is_multiple_of(2) {
                Content
            } else {
                outer
            }
        }
        "IFERROR" | "IFNA" => outer,
        "INDEX" => {
            if index == 0 {
                Address
            } else {
                Content
            }
        }
        "MATCH" | "XMATCH" | "VLOOKUP" | "HLOOKUP" => {
            if index == 1 {
                Address
            } else {
                Content
            }
        }
        // lookup_array, return_array and if_not_found (returned as it is).
        "XLOOKUP" => {
            if (1..=3).contains(&index) {
                Address
            } else {
                Content
            }
        }
        // `sum_range` extends from its first cell to the criteria range's
        // shape, so a single cell there names more than itself.
        "SUMIF" | "AVERAGEIF" => {
            if index == 1 {
                Content
            } else {
                Address
            }
        }
        "COUNTIF" => {
            if index == 0 {
                Address
            } else {
                Content
            }
        }
        "SUMIFS" | "AVERAGEIFS" => {
            if index == 0 || !index.is_multiple_of(2) {
                Address
            } else {
                Content
            }
        }
        "COUNTIFS" => {
            if index.is_multiple_of(2) {
                Address
            } else {
                Content
            }
        }
        "SUMPRODUCT" => Address,
        _ if CONTENT_ONLY.contains(&name.as_str()) => Content,
        _ => Address,
    }
}

/// Invariant-list functions that read only the value of a single cell they
/// are given, in every position.
const CONTENT_ONLY: &[&str] = &[
    "SUM",
    "COUNT",
    "COUNTA",
    "AVERAGE",
    "MIN",
    "MAX",
    "ROUND",
    "ROUNDUP",
    "ROUNDDOWN",
    "ABS",
    "INT",
    "MOD",
    "AND",
    "OR",
    "NOT",
    "ISNA",
    "ISERR",
    "ISERROR",
    "ISNUMBER",
    "ISBLANK",
    "ISTEXT",
    "ISLOGICAL",
    "N",
    "VALUE",
    "DATE",
    "YEAR",
    "MONTH",
    "DAY",
    "LEFT",
    "RIGHT",
    "MID",
    "LEN",
    "FIND",
    "SEARCH",
    "TRIM",
    "UPPER",
    "LOWER",
    "CONCATENATE",
];

/// Functions whose calls make a general memo worth its keying.
const MEMO_WORTH: &[&str] = &[
    "INDEX",
    "MATCH",
    "VLOOKUP",
    "HLOOKUP",
    "XLOOKUP",
    "XMATCH",
    "SUMIF",
    "SUMIFS",
    "COUNTIF",
    "COUNTIFS",
    "AVERAGEIF",
    "AVERAGEIFS",
    "SUMPRODUCT",
];

/// A hashable argument value (numbers by bits); `None` for values not keyed
/// (errors, arrays, pending), whose member is evaluated on its own.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum KeyValue {
    Number(u64),
    Int(i64),
    Text(String),
    Boolean(bool),
    Empty,
    Date(chrono::NaiveDate),
    DateTime(chrono::NaiveDateTime),
    Time(chrono::NaiveTime),
    Duration(i64, i32),
}

impl KeyValue {
    pub(super) fn of(value: LiteralValue) -> Option<Self> {
        Some(match value {
            LiteralValue::Number(n) => KeyValue::Number(n.to_bits()),
            LiteralValue::Int(i) => KeyValue::Int(i),
            LiteralValue::Text(s) => KeyValue::Text(s),
            LiteralValue::Boolean(b) => KeyValue::Boolean(b),
            LiteralValue::Empty => KeyValue::Empty,
            LiteralValue::Date(d) => KeyValue::Date(d),
            LiteralValue::DateTime(d) => KeyValue::DateTime(d),
            LiteralValue::Time(t) => KeyValue::Time(t),
            LiteralValue::Duration(d) => KeyValue::Duration(d.num_seconds(), d.subsec_nanos()),
            _ => return None,
        })
    }
}

pub(super) type MemoKey = smallvec::SmallVec<[(KeyValue, Option<FormatId>); 4]>;

type MemoMap = rustc_hash::FxHashMap<MemoKey, (LiteralValue, Option<FormatId>)>;

/// A run's memo shared by the parallel chunks it is split into (chunks that
/// miss the same key concurrently both evaluate it: same result), with the
/// run-wide counts the give-up rule reads.
#[derive(Default)]
pub(super) struct SharedMemo {
    map: std::sync::Mutex<MemoMap>,
    seen: std::sync::atomic::AtomicUsize,
    /// The run's criteria index (built by the first chunk that needs it).
    pub(super) criteria: std::sync::OnceLock<Option<super::criteria::CriteriaIndex>>,
    /// The criteria calls inside a larger formula, each with its index.
    pub(super) nested_criteria: std::sync::OnceLock<Vec<super::criteria::NestedCriteria>>,
    /// The run's invariant call values (computed by the first chunk that
    /// reaches a member with the template's literals).
    pub(super) invariant: std::sync::OnceLock<crate::interpreter::InvariantValues>,
    /// Root broadcast eligibility and the template-literal result, shared by
    /// a split run's chunks. Chunks with other literals ignore the result.
    pub(super) broadcast_eligible: std::sync::OnceLock<bool>,
    pub(super) broadcast_result: std::sync::OnceLock<Option<(LiteralValue, Option<FormatId>)>>,
    /// Members of the whole run the chunks were split from.
    pub(super) run_len: u32,
}

/// The [`SharedMemo`] of a run that is split into chunks. The last chunk to end drops it: with an
/// index of every row, the memos of all the runs of a phase together would take gigabytes.
pub(super) struct SplitMemo {
    memo: std::sync::Mutex<Option<std::sync::Arc<SharedMemo>>>,
    chunks_left: std::sync::atomic::AtomicU32,
}

impl SplitMemo {
    pub(super) fn new(run_len: u32, chunks: u32) -> Self {
        let memo = SharedMemo {
            run_len,
            ..SharedMemo::default()
        };
        Self {
            memo: std::sync::Mutex::new(Some(std::sync::Arc::new(memo))),
            chunks_left: std::sync::atomic::AtomicU32::new(chunks),
        }
    }

    /// Evaluates one chunk, which counts as done afterwards.
    pub(super) fn with_chunk<Output>(
        &self,
        evaluate: impl FnOnce(Option<&SharedMemo>) -> Output,
    ) -> Output {
        let lock = || self.memo.lock().unwrap_or_else(|error| error.into_inner());
        let memo = lock().clone();
        let output = evaluate(memo.as_deref());
        drop(memo);
        if self
            .chunks_left
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
            == 1
        {
            lock().take();
        }
        output
    }

    #[cfg(test)]
    fn is_dropped(&self) -> bool {
        self.memo.lock().unwrap().is_none()
    }
}

/// Per-run (or per-chunk, over a shared map) memo with its give-up rule:
/// after `MEMO_WARMUP` members, more than half of them bringing a new key
/// stops keying (the key costs one extra evaluation of the varying arguments
/// per member). Distinct keys, not hits, decide: concurrent chunks miss a key
/// together before one of them stores it. The warm-up is long enough for a
/// report cycling through a few dozen dimension keys: with 64 members, 60
/// keys cycling down a column turned the memo off in sequential mode (one
/// chunk sees the run's first members), while parallel chunks kept it.
const MEMO_WARMUP: usize = 256;

pub(super) struct RunMemo<'s> {
    local: MemoMap,
    shared: Option<&'s SharedMemo>,
    seen: usize,
    off: bool,
}

impl<'s> RunMemo<'s> {
    pub(super) fn new(shared: Option<&'s SharedMemo>) -> Self {
        Self {
            local: MemoMap::default(),
            shared,
            seen: 0,
            off: false,
        }
    }

    /// (members keyed, distinct keys) so far.
    fn counts(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering::Relaxed;
        match self.shared {
            Some(s) => (
                s.seen.load(Relaxed),
                s.map.lock().map(|m| m.len()).unwrap_or(usize::MAX),
            ),
            None => (self.seen, self.local.len()),
        }
    }

    pub(super) fn active(&mut self) -> bool {
        // Checked every 16 members (the shared count takes the lock).
        if !self.off && self.seen.is_multiple_of(16) {
            let (seen, distinct) = self.counts();
            if seen >= MEMO_WARMUP && distinct.saturating_mul(2) > seen {
                self.off = true;
                self.local = MemoMap::default();
            }
        }
        !self.off
    }

    pub(super) fn get(&mut self, key: &MemoKey) -> Option<(LiteralValue, Option<FormatId>)> {
        use std::sync::atomic::Ordering::Relaxed;
        match self.shared {
            Some(shared) => {
                self.seen += 1;
                shared.seen.fetch_add(1, Relaxed);
                shared.map.lock().ok()?.get(key).cloned()
            }
            None => {
                self.seen += 1;
                self.local.get(key).cloned()
            }
        }
    }

    pub(super) fn insert(&mut self, key: MemoKey, value: (LiteralValue, Option<FormatId>)) {
        match self.shared {
            Some(shared) => {
                if let Ok(mut map) = shared.map.lock() {
                    map.insert(key, value);
                }
            }
            None => {
                self.local.insert(key, value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(i: usize) -> MemoKey {
        smallvec::smallvec![(KeyValue::Number((i as f64).to_bits()), None)]
    }

    /// Drives a memo the way a run does; returns (members evaluated, hits,
    /// whether the memo was still on at the end).
    fn drive(memo: &mut RunMemo<'_>, keys: impl Iterator<Item = usize>) -> (usize, usize, bool) {
        let (mut evaluated, mut hits) = (0, 0);
        for k in keys {
            if !memo.active() {
                evaluated += 1;
                continue;
            }
            match memo.get(&key(k)) {
                Some(_) => hits += 1,
                None => {
                    evaluated += 1;
                    memo.insert(key(k), (LiteralValue::Number(k as f64), None));
                }
            }
        }
        (evaluated, hits, memo.active())
    }

    /// #716: every function a memoized template may call has its argument
    /// positions listed, so none is keyed by value by default.
    #[test]
    fn every_invariant_function_has_its_argument_uses_listed() {
        for name in super::super::lift::INVARIANT_FUNCTIONS {
            let listed = *name == "SUMPRODUCT"
                || (0..4).any(|index| arg_use(name, index, ArgUse::Content) == ArgUse::Content);
            assert!(listed, "{name} is not in memo::arg_use");
        }
        assert_eq!(arg_use("_NOT_LISTED", 0, ArgUse::Content), ArgUse::Address);
        // `sum_range` and every other range position read the reference.
        for (name, index) in [
            ("SUMIF", 0),
            ("SUMIF", 2),
            ("averageif", 2),
            ("SUMIFS", 0),
            ("SUMIFS", 1),
            ("COUNTIFS", 2),
            ("COUNTIF", 0),
            ("VLOOKUP", 1),
            ("INDEX", 0),
        ] {
            assert_eq!(
                arg_use(name, index, ArgUse::Content),
                ArgUse::Address,
                "{name} {index}"
            );
        }
        // A function that can return its argument passes the outer use on.
        for (name, index) in [("IF", 1), ("IF", 2), ("IFERROR", 0), ("CHOOSE", 3)] {
            assert_eq!(
                arg_use(name, index, ArgUse::Address),
                ArgUse::Address,
                "{name} {index}"
            );
            assert_eq!(
                arg_use(name, index, ArgUse::Content),
                ArgUse::Content,
                "{name} {index}"
            );
        }
        assert_eq!(arg_use("IF", 0, ArgUse::Address), ArgUse::Content);
    }

    /// `IFS(c1,v1,...)` is an `IF` chain: it is a run-invariant call like `IF`, its conditions
    /// are read by value, and each value argument passes the outer use on.
    #[test]
    fn ifs_arguments_are_used_like_the_arguments_of_a_nested_if() {
        assert!(super::super::lift::INVARIANT_FUNCTIONS.contains(&"IFS"));
        for (index, outer, expected) in [
            (0, ArgUse::Address, ArgUse::Content),
            (1, ArgUse::Address, ArgUse::Address),
            (1, ArgUse::Content, ArgUse::Content),
            (2, ArgUse::Address, ArgUse::Content),
            (3, ArgUse::Address, ArgUse::Address),
            (4, ArgUse::Content, ArgUse::Content),
            (5, ArgUse::Address, ArgUse::Address),
        ] {
            assert_eq!(
                arg_use("IFS", index, outer),
                expected,
                "IFS argument {index} used as {outer:?}"
            );
        }
    }

    #[test]
    fn a_split_memo_is_shared_by_its_chunks_and_dropped_after_the_last() {
        let split = SplitMemo::new(600, 3);
        for chunk in 0..3 {
            assert!(!split.is_dropped());
            split.with_chunk(|memo| {
                let memo = memo.unwrap();
                assert_eq!(memo.run_len, 600);
                let first = *memo.broadcast_eligible.get_or_init(|| chunk == 0);
                assert!(first, "chunk {chunk} has the value of the first");
            });
        }
        assert!(split.is_dropped());
    }

    #[test]
    fn cycling_keys_keep_the_memo_on() {
        // 60 keys cycling down 10k members (sumifs_fact_table's report):
        // the first 64 members bring 60 keys, which turned the memo off.
        for shared in [None, Some(SharedMemo::default())] {
            let mut memo = RunMemo::new(shared.as_ref());
            let (evaluated, hits, on) = drive(&mut memo, (0..10_000).map(|i| i % 60));
            assert!(on);
            assert_eq!(evaluated, 60);
            assert_eq!(hits, 10_000 - 60);
        }
    }

    #[test]
    fn distinct_keys_turn_the_memo_off_after_the_warm_up() {
        for shared in [None, Some(SharedMemo::default())] {
            let mut memo = RunMemo::new(shared.as_ref());
            let (evaluated, hits, on) = drive(&mut memo, 0..10_000);
            assert!(!on);
            assert_eq!((evaluated, hits), (10_000, 0));
            assert!(memo.seen <= MEMO_WARMUP + 16);
        }
    }
}
