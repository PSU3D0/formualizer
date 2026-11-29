use super::string_interner::{StringId, StringInterner};
use super::value_ref::ValueRef;
use formualizer_parse::parser::{ExternalRefKind, TableSpecifier};
/// AST arena with structural sharing and deduplication
/// Stores formula AST nodes efficiently with content-addressable storage
use formualizer_parse::{BinaryOperator, UnaryOperator};
use rustc_hash::FxHashMap;
use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::hash::{Hash, Hasher};

/// Reference to an AST node in the arena
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct AstNodeId(u32);

impl AstNodeId {
    pub fn as_u32(self) -> u32 {
        self.0
    }

    pub(crate) const fn from_u32(raw: u32) -> Self {
        Self(raw)
    }
}

impl fmt::Display for AstNodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AstNode({})", self.0)
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct TableSpecId(u32);

impl TableSpecId {
    pub fn as_u32(self) -> u32 {
        self.0
    }
}

/// Function-node name that encodes a postfix call (`LAMBDA(x,x+1)(B1)`).
///
/// A call is stored as `Function { name: CALL_NODE_NAME, args: [callee, args..] }`
/// so the arena keeps its callee and arguments without a new `AstNodeData`
/// variant. The tokenizer never produces `#` in a function name, so no parsed
/// function can collide with it.
pub(crate) const CALL_NODE_NAME: &str = "#CALL";

/// Compact representation of AST nodes in the arena
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AstNodeData<R = CompactRefType> {
    /// Literal value
    Literal(ValueRef),

    /// Explicitly omitted function argument.
    Omitted,

    /// Cell or range reference
    Reference {
        original_id: StringId, // Original reference string
        ref_type: R,           // Reference payload, or its arena side-table identity
    },

    /// Unary operation
    UnaryOp {
        operator: UnaryOperator,
        expr_id: AstNodeId,
    },

    /// Binary operation
    BinaryOp {
        operator: BinaryOperator,
        left_id: AstNodeId,
        right_id: AstNodeId,
    },

    /// Function call
    Function {
        name_id: StringId,
        args_offset: u32, // Index into args array
        args_count: u16,  // Number of arguments
    },

    /// Array literal
    Array {
        rows: u16,
        cols: u16,
        elements_offset: u32, // Index into elements array
    },
}

impl<R> AstNodeData<R> {
    fn map_reference<S>(self, map: impl FnOnce(R) -> S) -> AstNodeData<S> {
        match self {
            Self::Literal(v) => AstNodeData::Literal(v),
            Self::Omitted => AstNodeData::Omitted,
            Self::Reference {
                original_id,
                ref_type,
            } => AstNodeData::Reference {
                original_id,
                ref_type: map(ref_type),
            },
            Self::UnaryOp { operator, expr_id } => AstNodeData::UnaryOp { operator, expr_id },
            Self::BinaryOp {
                operator,
                left_id,
                right_id,
            } => AstNodeData::BinaryOp {
                operator,
                left_id,
                right_id,
            },
            Self::Function {
                name_id,
                args_offset,
                args_count,
            } => AstNodeData::Function {
                name_id,
                args_offset,
                args_count,
            },
            Self::Array {
                rows,
                cols,
                elements_offset,
            } => AstNodeData::Array {
                rows,
                cols,
                elements_offset,
            },
        }
    }
}

/// Identity of a compact reference payload in an AST arena.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RefId(u32);

/// Identifies a sheet either by stable registry id or by unresolved name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SheetKey {
    Id(u16),
    Name(StringId),
}

/// Compact representation of reference types
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompactRefType {
    Cell {
        sheet: Option<SheetKey>,
        row: u32,
        col: u32,
        row_abs: bool,
        col_abs: bool,
    },
    Range {
        sheet: Option<SheetKey>,
        start_row: u32,
        start_col: u32,
        end_row: u32,
        end_col: u32,
        start_row_abs: bool,
        start_col_abs: bool,
        end_row_abs: bool,
        end_col_abs: bool,
    },
    External {
        raw_id: StringId,
        book_id: StringId,
        sheet_id: StringId,
        kind: ExternalRefKind,
    },
    NamedRange(StringId),
    Table {
        name_id: StringId,
        specifier_id: Option<TableSpecId>,
    },
    /// 3D cell reference (`Sheet1:Sheet3!A1`).
    Cell3D {
        sheet_first: StringId,
        sheet_last: StringId,
        row: u32,
        col: u32,
        row_abs: bool,
        col_abs: bool,
    },
    /// 3D range reference (`Sheet1:Sheet3!A1:B2`).
    Range3D {
        sheet_first: StringId,
        sheet_last: StringId,
        start_row: u32,
        start_col: u32,
        end_row: u32,
        end_col: u32,
        start_row_abs: bool,
        start_col_abs: bool,
        end_row_abs: bool,
        end_col_abs: bool,
    },
}

/// Hot arena entry. Reference payloads and optional canonical metadata live
/// in side tables, while subtotal call bits remain local to the node.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct AstNodeEntry {
    pub(crate) data: AstNodeData<RefId>,
    /// Which of SUBTOTAL ([`SUBTOTAL_CALL`]) and AGGREGATE
    /// ([`AGGREGATE_CALL`]) the subtree calls: a cell whose formula calls
    /// them is skipped by an enclosing SUBTOTAL/AGGREGATE (Excel's "nested
    /// subtotals are ignored"). A separate guard-only bit conservatively
    /// recognizes additional dotted spellings without altering that policy.
    /// Derived from the node's data and its children's bits, so dedup and
    /// compaction carry it unchanged.
    pub(crate) subtotal_calls: u8,
}

/// [`AstNodeEntry::subtotal_calls`] bit: the subtree calls SUBTOTAL.
pub(crate) const SUBTOTAL_CALL: u8 = 1;
/// [`AstNodeEntry::subtotal_calls`] bit: the subtree calls AGGREGATE.
pub(crate) const AGGREGATE_CALL: u8 = 2;
/// Conservative visibility-guard match not recognized by the legacy nested-
/// subtotal evaluator. Kept separate so guard fixes do not change evaluation.
const VISIBILITY_REDUCER_ONLY_CALL: u8 = 4;
/// Mask for all subtotal/visibility-reducer call bits in `subtotal_calls`.
const SUBTOTAL_CALLS_MASK: u8 = SUBTOTAL_CALL | AGGREGATE_CALL | VISIBILITY_REDUCER_ONLY_CALL;
/// [`AstNodeEntry::subtotal_calls`] bit: this node was explicitly enclosed in
/// grouping parentheses (e.g., `=(C1-B1)` vs `=C1-B1`). Not propagated to
/// ancestors.
const PARENTHESIZED_NODE: u8 = 8;

fn visibility_reducer_call_bit(name: &str) -> u8 {
    let legacy = subtotal_call_bit(name);
    if legacy != 0 {
        return legacy;
    }
    // Match visibility inspection's suffix rule. This includes every repeated
    // _xlfn./_xll./_xlws. spelling resolved by the registry, and preserves the
    // old conservative refusal for foreign dotted names such as FOO.SUBTOTAL.
    let suffix = name.rsplit('.').next().unwrap_or(name);
    if suffix.eq_ignore_ascii_case("SUBTOTAL") || suffix.eq_ignore_ascii_case("AGGREGATE") {
        VISIBILITY_REDUCER_ONLY_CALL
    } else {
        0
    }
}

/// The [`AstNodeEntry::subtotal_calls`] bit of a function name
/// (case-insensitive, with or without the `_xlfn.` prefix).
pub(crate) fn subtotal_call_bit(name: &str) -> u8 {
    let name = match name.get(..6) {
        Some(prefix) if prefix.eq_ignore_ascii_case("_xlfn.") => &name[6..],
        _ => name,
    };
    if name.eq_ignore_ascii_case("SUBTOTAL") {
        SUBTOTAL_CALL
    } else if name.eq_ignore_ascii_case("AGGREGATE") {
        AGGREGATE_CALL
    } else {
        0
    }
}

/// Canonical metadata associated with an arena AST node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct AstNodeMetadata {
    pub(crate) canonical_hash: u64,
    pub(crate) labels: CanonicalLabels,
    pub(crate) reference_returning_admission: ReferenceReturningAdmission,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct ReferenceReturningAdmission(u8);

impl ReferenceReturningAdmission {
    pub(crate) const fn new(safe: bool, scalar: bool) -> Self {
        Self((safe as u8) | ((scalar as u8) << 1))
    }

    pub(crate) const fn safe(self) -> bool {
        self.0 & 1 != 0
    }

    pub(crate) const fn scalar(self) -> bool {
        self.0 & 2 != 0
    }
}

/// Compact bitset labels for arena-native canonicalization.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct CanonicalLabels {
    pub(crate) flags: u64,
    pub(crate) rejects: u64,
}

#[allow(dead_code)]
impl CanonicalLabels {
    pub(crate) const FLAG_RELATIVE_ONLY: u64 = 1 << 0;
    pub(crate) const FLAG_ABSOLUTE_ONLY: u64 = 1 << 1;
    pub(crate) const FLAG_MIXED_ANCHORS: u64 = 1 << 2;
    pub(crate) const FLAG_VOLATILE: u64 = 1 << 3;
    pub(crate) const FLAG_DYNAMIC: u64 = 1 << 4;
    pub(crate) const FLAG_CONTAINS_STRUCTURED_REF: u64 = 1 << 5;
    pub(crate) const FLAG_NEEDS_PLACEMENT_REWRITE: u64 = 1 << 6;
    pub(crate) const FLAG_CONTAINS_NAME: u64 = 1 << 7;
    pub(crate) const FLAG_CONTAINS_TABLE: u64 = 1 << 8;
    pub(crate) const FLAG_CONTAINS_RANGE: u64 = 1 << 9;
    pub(crate) const FLAG_CONTAINS_ARRAY: u64 = 1 << 10;
    pub(crate) const FLAG_CONTAINS_LET_LAMBDA: u64 = 1 << 11;
    pub(crate) const FLAG_CONTAINS_FUNCTION: u64 = 1 << 12;
    pub(crate) const FLAG_EXPLICIT_SHEET: u64 = 1 << 13;
    pub(crate) const FLAG_CURRENT_SHEET: u64 = 1 << 14;

    // Reject bits mirror `CanonicalRejectReason` variants in
    // `formula_plane/template_canonical.rs` by kind/variant order.
    pub(crate) const REJECT_INVALID_PLACEMENT_ANCHOR: u64 = 1 << 0;
    pub(crate) const REJECT_DYNAMIC_REFERENCE: u64 = 1 << 1;
    pub(crate) const REJECT_UNKNOWN_OR_CUSTOM_FUNCTION: u64 = 1 << 2;
    pub(crate) const REJECT_LOCAL_ENVIRONMENT: u64 = 1 << 3;
    pub(crate) const REJECT_PARSER_VOLATILE_FLAG: u64 = 1 << 4;
    pub(crate) const REJECT_VOLATILE_FUNCTION: u64 = 1 << 5;
    pub(crate) const REJECT_REFERENCE_RETURNING_FUNCTION: u64 = 1 << 6;
    pub(crate) const REJECT_ARRAY_OR_SPILL_FUNCTION: u64 = 1 << 7;
    pub(crate) const REJECT_ARRAY_LITERAL: u64 = 1 << 8;
    pub(crate) const REJECT_SPILL_REFERENCE: u64 = 1 << 9;
    pub(crate) const REJECT_SPILL_RESULT_REGION_OPERATOR: u64 = 1 << 10;
    pub(crate) const REJECT_IMPLICIT_INTERSECTION_OPERATOR: u64 = 1 << 11;
    pub(crate) const REJECT_CALL_EXPRESSION: u64 = 1 << 12;
    // Bit 13 (REJECT_NAMED_REFERENCE) retired: named references canonicalize
    // by identity and are accepted/rejected at read-projection time instead.
    pub(crate) const REJECT_STRUCTURED_REFERENCE: u64 = 1 << 14;
    pub(crate) const REJECT_STRUCTURED_REFERENCE_CURRENT_ROW: u64 = 1 << 15;
    pub(crate) const REJECT_THREE_D_REFERENCE: u64 = 1 << 16;
    pub(crate) const REJECT_EXTERNAL_REFERENCE: u64 = 1 << 17;
    pub(crate) const REJECT_OPEN_RANGE_REFERENCE: u64 = 1 << 18;
    pub(crate) const REJECT_WHOLE_AXIS_REFERENCE: u64 = 1 << 19;
    pub(crate) const REJECT_UNSUPPORTED_REFERENCE: u64 = 1 << 20;

    pub(crate) fn has_flag(self, flag: u64) -> bool {
        self.flags & flag != 0
    }

    pub(crate) fn has_reject(self, reject: u64) -> bool {
        self.rejects & reject != 0
    }
}

/// Arena for storing AST nodes with deduplication
pub struct AstArena {
    function_names: rustc_hash::FxHashSet<StringId>,
    sheet_names: rustc_hash::FxHashSet<StringId>,
    revision: u64,
    /// Node storage
    nodes: Vec<AstNodeEntry>,

    /// Canonical metadata is absent for raw interning, the common path.
    metadata: FxHashMap<AstNodeId, AstNodeMetadata>,
    references: Vec<CompactRefType>,
    has_three_dimensional_refs: bool,

    /// Hash -> node index for deduplication
    dedup_map: FxHashMap<u64, AstNodeId>,

    /// Function arguments storage (flattened)
    function_args: Vec<AstNodeId>,

    /// Array elements storage (flattened)
    array_elements: Vec<AstNodeId>,

    /// String pool for operators and function names
    strings: StringInterner,

    /// Structured table specifiers
    table_specs: Vec<TableSpecifier>,
    table_spec_dedup: FxHashMap<u64, TableSpecId>,

    /// Statistics
    dedup_hits: usize,
}

impl AstArena {
    pub fn new() -> Self {
        Self {
            nodes: Vec::new(),
            metadata: FxHashMap::default(),
            references: Vec::new(),
            has_three_dimensional_refs: false,
            dedup_map: FxHashMap::default(),
            function_args: Vec::new(),
            array_elements: Vec::new(),
            strings: StringInterner::new(),
            table_specs: Vec::new(),
            table_spec_dedup: FxHashMap::default(),
            dedup_hits: 0,
            function_names: Default::default(),
            sheet_names: Default::default(),
            revision: 0,
        }
    }

    pub fn with_capacity(node_cap: usize) -> Self {
        Self {
            nodes: Vec::with_capacity(node_cap),
            metadata: FxHashMap::default(),
            references: Vec::new(),
            has_three_dimensional_refs: false,
            dedup_map: FxHashMap::with_capacity_and_hasher(node_cap, Default::default()),
            function_args: Vec::with_capacity(node_cap * 2), // Assume avg 2 args
            array_elements: Vec::with_capacity(node_cap),
            strings: StringInterner::with_capacity(node_cap / 10),
            table_specs: Vec::new(),
            table_spec_dedup: FxHashMap::default(),
            dedup_hits: 0,
            function_names: Default::default(),
            sheet_names: Default::default(),
            revision: 0,
        }
    }

    /// Insert a node, deduplicating if it already exists.
    ///
    /// Phase 1 preserves raw/literal interning semantics: metadata is filled
    /// with zeros and is not part of the dedup key.
    pub fn insert(&mut self, node: AstNodeData) -> AstNodeId {
        self.insert_entry(node, AstNodeMetadata::default())
    }

    /// Insert a node with precomputed canonical metadata.
    ///
    /// This is unused in Phase 1 and reserved for the future canonical
    /// interning path. Deduplication remains structural on `AstNodeData` only;
    /// if a matching node already exists, the existing entry (and metadata)
    /// wins.
    #[allow(dead_code)]
    pub(crate) fn insert_with_meta(
        &mut self,
        node: AstNodeData,
        meta: AstNodeMetadata,
    ) -> AstNodeId {
        self.insert_entry(node, meta)
    }

    fn insert_entry(&mut self, node: AstNodeData, meta: AstNodeMetadata) -> AstNodeId {
        self.insert_entry_with_paren(node, meta, false)
    }

    fn insert_entry_with_paren(
        &mut self,
        node: AstNodeData,
        meta: AstNodeMetadata,
        parenthesized: bool,
    ) -> AstNodeId {
        if let AstNodeData::Function { name_id, .. } = &node {
            self.function_names.insert(*name_id);
        }
        if let AstNodeData::Reference {
            ref_type:
                CompactRefType::Cell {
                    sheet: Some(SheetKey::Name(id)),
                    ..
                }
                | CompactRefType::Range {
                    sheet: Some(SheetKey::Name(id)),
                    ..
                },
            ..
        } = &node
        {
            self.sheet_names.insert(*id);
        }
        // Compute structural hash. Metadata is deliberately excluded; explicit
        // grouping parens are mixed in so `=(C1-B1)` and `=C1-B1` stay distinct.
        let mut hash = self.hash_node(&node);
        if parenthesized {
            hash ^= 0x9e37_79b9_7f4a_7c15;
        }

        // Check for existing node
        if let Some(&id) = self.dedup_map.get(&hash) {
            // Verify it's actually the same (handle hash collisions)
            let existing = &self.nodes[id.0 as usize];
            let existing_paren = (existing.subtotal_calls & PARENTHESIZED_NODE) != 0;
            if existing_paren == parenthesized && self.expand_node(&existing.data) == node {
                self.dedup_hits += 1;
                return id;
            }
        }

        // Add new node
        let id = AstNodeId(self.nodes.len() as u32);
        let mut subtotal_calls = self.node_subtotal_calls(&node);
        if parenthesized {
            subtotal_calls |= PARENTHESIZED_NODE;
        }
        let data = node.map_reference(|reference| {
            let id = RefId(self.references.len() as u32);
            self.has_three_dimensional_refs |= matches!(
                reference,
                CompactRefType::Cell3D { .. } | CompactRefType::Range3D { .. }
            );
            self.references.push(reference);
            id
        });
        self.nodes.push(AstNodeEntry {
            data,
            subtotal_calls,
        });
        if meta != AstNodeMetadata::default() {
            self.metadata.insert(id, meta);
        }
        self.dedup_map.insert(hash, id);
        id
    }

    /// Insert a literal node
    pub fn insert_literal(&mut self, value: ValueRef) -> AstNodeId {
        self.insert(AstNodeData::Literal(value))
    }

    /// Insert an explicitly omitted argument node.
    pub(crate) fn insert_omitted(&mut self) -> AstNodeId {
        self.insert(AstNodeData::Omitted)
    }

    /// Insert a reference node
    pub fn insert_reference(&mut self, original: &str, ref_type: CompactRefType) -> AstNodeId {
        let original_id = self.strings.intern(original);
        self.insert(AstNodeData::Reference {
            original_id,
            ref_type,
        })
    }

    /// Insert a unary operation node
    pub fn insert_unary_op(&mut self, op: UnaryOperator, expr: AstNodeId) -> AstNodeId {
        let operator = op;
        self.insert(AstNodeData::UnaryOp {
            operator,
            expr_id: expr,
        })
    }

    /// Insert a binary operation node
    pub fn insert_binary_op(
        &mut self,
        op: BinaryOperator,
        left: AstNodeId,
        right: AstNodeId,
    ) -> AstNodeId {
        self.insert_binary_op_with_paren(op, left, right, false)
    }

    pub(crate) fn insert_binary_op_with_paren(
        &mut self,
        op: BinaryOperator,
        left: AstNodeId,
        right: AstNodeId,
        parenthesized: bool,
    ) -> AstNodeId {
        let operator = op;
        self.insert_entry_with_paren(
            AstNodeData::BinaryOp {
                operator,
                left_id: left,
                right_id: right,
            },
            AstNodeMetadata::default(),
            parenthesized,
        )
    }

    /// Insert a function call node
    pub fn insert_function(&mut self, name: &str, args: Vec<AstNodeId>) -> AstNodeId {
        self.insert_function_with_paren(name, args, false)
    }

    pub(crate) fn insert_function_with_paren(
        &mut self,
        name: &str,
        args: Vec<AstNodeId>,
        parenthesized: bool,
    ) -> AstNodeId {
        let name_id = self.strings.intern(name);
        let args_offset = self.function_args.len() as u32;
        let args_count = args.len() as u16;

        self.function_args.extend(args);

        self.insert_entry_with_paren(
            AstNodeData::Function {
                name_id,
                args_offset,
                args_count,
            },
            AstNodeMetadata::default(),
            parenthesized,
        )
    }

    /// Insert an array literal node
    pub fn insert_array(&mut self, rows: u16, cols: u16, elements: Vec<AstNodeId>) -> AstNodeId {
        assert_eq!(
            elements.len(),
            (rows * cols) as usize,
            "Array dimensions don't match element count"
        );

        let elements_offset = self.array_elements.len() as u32;
        self.array_elements.extend(elements);

        self.insert(AstNodeData::Array {
            rows,
            cols,
            elements_offset,
        })
    }

    /// Get a node by ID
    pub fn get(&self, id: AstNodeId) -> Option<&AstNodeData<RefId>> {
        self.nodes.get(id.0 as usize).map(|entry| &entry.data)
    }

    /// Get an arena entry by ID.
    #[allow(dead_code)]
    pub(crate) fn entry(&self, id: AstNodeId) -> Option<&AstNodeEntry> {
        self.nodes.get(id.0 as usize)
    }

    /// Get canonical metadata for a node by ID.
    #[allow(dead_code)]
    pub(crate) fn metadata(&self, id: AstNodeId) -> Option<AstNodeMetadata> {
        self.entry(id)
            .map(|_| self.metadata.get(&id).copied().unwrap_or_default())
    }

    /// The SUBTOTAL/AGGREGATE call bits of the subtree rooted at `id`
    /// (precomputed at insertion; O(1)).
    pub(crate) fn subtotal_calls(&self, id: AstNodeId) -> u8 {
        self.nodes
            .get(id.0 as usize)
            .map_or(0, |entry| entry.subtotal_calls & SUBTOTAL_CALLS_MASK)
    }

    /// Whether the arena node `id` was explicitly enclosed in grouping parentheses.
    pub(crate) fn is_parenthesized(&self, id: AstNodeId) -> bool {
        self.nodes
            .get(id.0 as usize)
            .is_some_and(|entry| (entry.subtotal_calls & PARENTHESIZED_NODE) != 0)
    }

    /// `subtotal_calls` of a node about to be inserted: its own function
    /// name's bit and its children's (children are inserted first).
    fn node_subtotal_calls<R>(&self, node: &AstNodeData<R>) -> u8 {
        let children = |ids: &[AstNodeId]| {
            ids.iter()
                .fold(0, |bits, id| bits | self.subtotal_calls(*id))
        };
        match node {
            AstNodeData::Function {
                name_id,
                args_offset,
                args_count,
            } => {
                let start = *args_offset as usize;
                visibility_reducer_call_bit(self.strings.resolve(*name_id))
                    | children(&self.function_args[start..start + *args_count as usize])
            }
            AstNodeData::UnaryOp { expr_id, .. } => self.subtotal_calls(*expr_id),
            AstNodeData::BinaryOp {
                left_id, right_id, ..
            } => self.subtotal_calls(*left_id) | self.subtotal_calls(*right_id),
            AstNodeData::Array {
                rows,
                cols,
                elements_offset,
            } => {
                let start = *elements_offset as usize;
                children(&self.array_elements[start..start + (*rows as usize) * (*cols as usize)])
            }
            AstNodeData::Literal(_) | AstNodeData::Omitted | AstNodeData::Reference { .. } => 0,
        }
    }

    /// Get function arguments for a function node
    pub fn get_function_args(&self, id: AstNodeId) -> Option<&[AstNodeId]> {
        match self.get(id)? {
            AstNodeData::Function {
                args_offset,
                args_count,
                ..
            } => {
                let start = *args_offset as usize;
                let end = start + *args_count as usize;
                Some(&self.function_args[start..end])
            }
            _ => None,
        }
    }

    /// Get array elements for an array node
    pub fn get_array_elements(&self, id: AstNodeId) -> Option<&[AstNodeId]> {
        match self.get(id)? {
            AstNodeData::Array {
                rows,
                cols,
                elements_offset,
            } => {
                let start = *elements_offset as usize;
                let count = (*rows * *cols) as usize;
                let end = start + count;
                Some(&self.array_elements[start..end])
            }
            _ => None,
        }
    }

    pub fn get_array_elements_info(&self, id: AstNodeId) -> Option<(u16, u16, &[AstNodeId])> {
        match self.get(id)? {
            AstNodeData::Array { rows, cols, .. } => {
                let elements = self.get_array_elements(id)?;
                Some((*rows, *cols, elements))
            }
            _ => None,
        }
    }

    /// Resolve a string ID to its content
    pub fn resolve_string(&self, id: StringId) -> &str {
        self.strings.resolve(id)
    }

    /// Get the string interner (for external use)
    pub(crate) fn sheet_names(&self) -> impl Iterator<Item = StringId> + '_ {
        self.sheet_names.iter().copied()
    }

    pub(crate) fn function_names(&self) -> impl Iterator<Item = StringId> + '_ {
        self.function_names.iter().copied()
    }

    pub(crate) fn resolution_revision(&self) -> u64 {
        self.revision
    }

    pub fn strings(&self) -> &StringInterner {
        &self.strings
    }

    /// Get mutable access to the string interner
    pub fn strings_mut(&mut self) -> &mut StringInterner {
        &mut self.strings
    }

    pub fn intern_table_specifier(&mut self, specifier: &TableSpecifier) -> TableSpecId {
        let hash = {
            let mut hasher = DefaultHasher::new();
            specifier.hash(&mut hasher);
            hasher.finish()
        };

        if let Some(&id) = self.table_spec_dedup.get(&hash)
            && self
                .table_specs
                .get(id.0 as usize)
                .is_some_and(|existing| existing == specifier)
        {
            return id;
        }

        let id = TableSpecId(self.table_specs.len() as u32);
        self.table_specs.push(specifier.clone());
        self.table_spec_dedup.insert(hash, id);
        id
    }

    pub fn resolve_table_specifier(&self, id: TableSpecId) -> Option<&TableSpecifier> {
        self.table_specs.get(id.0 as usize)
    }

    /// The reference payload behind `id`, or `None` when `id` does not come
    /// from this arena's current contents (another arena, or one held across
    /// `clear`/`compact`).
    pub fn get_compact_ref(&self, id: RefId) -> Option<&CompactRefType> {
        self.references.get(id.0 as usize)
    }

    /// Resolve a reference identity read from one of this arena's nodes.
    #[expect(
        clippy::indexing_slicing,
        reason = "engine callers take RefIds only from nodes of this arena's current contents, which clear and compact replace together with the payloads"
    )]
    pub(crate) fn compact_ref(&self, id: RefId) -> &CompactRefType {
        &self.references[id.0 as usize]
    }

    pub(crate) fn expand_node(&self, node: &AstNodeData<RefId>) -> AstNodeData {
        node.clone().map_reference(|id| *self.compact_ref(id))
    }

    fn hash_node(&self, node: &AstNodeData) -> u64 {
        let mut hasher = DefaultHasher::new();
        node.hash(&mut hasher);
        hasher.finish()
    }

    /// Keep only the nodes reachable from `roots` (Program 2 compression:
    /// family members' own trees become garbage once they reference their
    /// template). Returns the remap, indexed by old id: `u32::MAX` for a
    /// dropped node. Strings and table specifiers are kept as they are;
    /// node metadata travels with its node. Every holder of an id must be
    /// remapped by the caller.
    pub(crate) fn compact(
        &mut self,
        roots: impl IntoIterator<Item = AstNodeId>,
    ) -> (Vec<u32>, super::string_interner::StringGarbage) {
        let old_len = self.nodes.len();
        let mut remap = vec![u32::MAX; old_len];
        let mut nodes: Vec<AstNodeEntry> = Vec::new();
        let mut metadata = FxHashMap::default();
        let mut references = Vec::new();
        let mut dedup_map: FxHashMap<u64, AstNodeId> = FxHashMap::default();
        let mut function_args: Vec<AstNodeId> = Vec::new();
        let mut array_elements: Vec<AstNodeId> = Vec::new();
        // Iterative post-order: (id, children pushed).
        let mut stack: Vec<(u32, bool)> = Vec::new();
        for root in roots {
            let r = root.0 as usize;
            if r >= old_len || remap[r] != u32::MAX {
                continue;
            }
            stack.push((root.0, false));
            while let Some((id, expanded)) = stack.pop() {
                let i = id as usize;
                if remap[i] != u32::MAX {
                    continue;
                }
                let entry = &self.nodes[i];
                let children: smallvec::SmallVec<[AstNodeId; 8]> = match &entry.data {
                    AstNodeData::UnaryOp { expr_id, .. } => smallvec::smallvec![*expr_id],
                    AstNodeData::BinaryOp {
                        left_id, right_id, ..
                    } => smallvec::smallvec![*left_id, *right_id],
                    AstNodeData::Function {
                        args_offset,
                        args_count,
                        ..
                    } => self.function_args
                        [*args_offset as usize..*args_offset as usize + *args_count as usize]
                        .iter()
                        .copied()
                        .collect(),
                    AstNodeData::Array {
                        rows,
                        cols,
                        elements_offset,
                    } => {
                        let n = *rows as usize * *cols as usize;
                        self.array_elements
                            [*elements_offset as usize..*elements_offset as usize + n]
                            .iter()
                            .copied()
                            .collect()
                    }
                    AstNodeData::Literal(_)
                    | AstNodeData::Omitted
                    | AstNodeData::Reference { .. } => smallvec::SmallVec::new(),
                };
                if !expanded && children.iter().any(|c| remap[c.0 as usize] == u32::MAX) {
                    stack.push((id, true));
                    for c in children.iter().rev() {
                        if remap[c.0 as usize] == u32::MAX {
                            stack.push((c.0, false));
                        }
                    }
                    continue;
                }
                let m = |c: AstNodeId| AstNodeId(remap[c.0 as usize]);
                let data = match &entry.data {
                    AstNodeData::UnaryOp { operator, expr_id } => AstNodeData::UnaryOp {
                        operator: *operator,
                        expr_id: m(*expr_id),
                    },
                    AstNodeData::BinaryOp {
                        operator,
                        left_id,
                        right_id,
                    } => AstNodeData::BinaryOp {
                        operator: *operator,
                        left_id: m(*left_id),
                        right_id: m(*right_id),
                    },
                    AstNodeData::Function {
                        name_id,
                        args_count,
                        ..
                    } => {
                        let args_offset = function_args.len() as u32;
                        function_args.extend(children.iter().map(|&c| m(c)));
                        AstNodeData::Function {
                            name_id: *name_id,
                            args_offset,
                            args_count: *args_count,
                        }
                    }
                    AstNodeData::Array { rows, cols, .. } => {
                        let elements_offset = array_elements.len() as u32;
                        array_elements.extend(children.iter().map(|&c| m(c)));
                        AstNodeData::Array {
                            rows: *rows,
                            cols: *cols,
                            elements_offset,
                        }
                    }
                    other => other.clone(),
                };
                let meta = self.metadata.get(&AstNodeId(id)).copied();
                let subtotal_calls = entry.subtotal_calls;
                let parenthesized = (subtotal_calls & PARENTHESIZED_NODE) != 0;
                let expanded = self.expand_node(&data);
                let mut hash = self.hash_node(&expanded);
                if parenthesized {
                    hash ^= 0x9e37_79b9_7f4a_7c15;
                }
                let new_id = match dedup_map.get(&hash) {
                    Some(&existing)
                        if ((nodes[existing.0 as usize].subtotal_calls & PARENTHESIZED_NODE)
                            != 0)
                            == parenthesized
                            && nodes[existing.0 as usize]
                                .data
                                .clone()
                                .map_reference(|id| references[id.0 as usize])
                                == expanded =>
                    {
                        existing
                    }
                    _ => {
                        let new_id = AstNodeId(nodes.len() as u32);
                        let data = data.map_reference(|id| {
                            let reference = *self.compact_ref(id);
                            let new_id = RefId(references.len() as u32);
                            references.push(reference);
                            new_id
                        });
                        nodes.push(AstNodeEntry {
                            data,
                            subtotal_calls,
                        });
                        if let Some(meta) = meta {
                            metadata.insert(new_id, meta);
                        }
                        dedup_map.insert(hash, new_id);
                        new_id
                    }
                };
                remap[i] = new_id.0;
            }
        }
        // Free the texts no kept node names (reference texts of dropped
        // members, mostly). Ids stay stable: the authority's tokens hold
        // operator, function and name ids of live templates.
        let mut live = vec![false; self.strings.len()];
        let mut mark = |id: super::string_interner::StringId| {
            if let Some(slot) = live.get_mut(id.as_u32() as usize) {
                *slot = true;
            }
        };
        for entry in &nodes {
            match &entry.data {
                AstNodeData::Reference {
                    original_id,
                    ref_type,
                } => {
                    mark(*original_id);
                    match &references[ref_type.0 as usize] {
                        CompactRefType::Cell { sheet, .. }
                        | CompactRefType::Range { sheet, .. } => {
                            if let Some(SheetKey::Name(id)) = sheet {
                                mark(*id);
                            }
                        }
                        CompactRefType::External {
                            raw_id,
                            book_id,
                            sheet_id,
                            ..
                        } => {
                            mark(*raw_id);
                            mark(*book_id);
                            mark(*sheet_id);
                        }
                        CompactRefType::NamedRange(id) => mark(*id),
                        CompactRefType::Table { name_id, .. } => mark(*name_id),
                        CompactRefType::Cell3D {
                            sheet_first,
                            sheet_last,
                            ..
                        }
                        | CompactRefType::Range3D {
                            sheet_first,
                            sheet_last,
                            ..
                        } => {
                            mark(*sheet_first);
                            mark(*sheet_last);
                        }
                    }
                }
                AstNodeData::UnaryOp { .. } | AstNodeData::BinaryOp { .. } => {}
                AstNodeData::Function { name_id, .. } => mark(*name_id),
                AstNodeData::Literal(_) | AstNodeData::Omitted | AstNodeData::Array { .. } => {}
            }
        }
        let garbage = self.strings.free_dead(&live);
        nodes.shrink_to_fit();
        function_args.shrink_to_fit();
        array_elements.shrink_to_fit();
        dedup_map.shrink_to_fit();
        self.function_names = nodes
            .iter()
            .filter_map(|entry| match &entry.data {
                AstNodeData::Function { name_id, .. } => Some(*name_id),
                _ => None,
            })
            .collect();
        self.sheet_names = nodes
            .iter()
            .filter_map(|entry| match &entry.data {
                AstNodeData::Reference { ref_type, .. } => match references[ref_type.0 as usize] {
                    CompactRefType::Cell {
                        sheet: Some(SheetKey::Name(id)),
                        ..
                    }
                    | CompactRefType::Range {
                        sheet: Some(SheetKey::Name(id)),
                        ..
                    } => Some(id),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        self.revision = self.revision.wrapping_add(1);
        self.nodes = nodes;
        self.metadata = metadata;
        references.shrink_to_fit();
        self.has_three_dimensional_refs = references.iter().any(|reference| {
            matches!(
                reference,
                CompactRefType::Cell3D { .. } | CompactRefType::Range3D { .. }
            )
        });
        self.references = references;
        self.dedup_map = dedup_map;
        self.function_args = function_args;
        self.array_elements = array_elements;
        (remap, garbage)
    }

    /// Number of stored nodes.
    pub(crate) fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Get statistics about the arena
    pub fn stats(&self) -> AstArenaStats {
        AstArenaStats {
            node_count: self.nodes.len(),
            dedup_hits: self.dedup_hits,
            string_count: self.strings.len(),
            table_spec_count: self.table_specs.len(),
            total_args: self.function_args.len(),
            total_array_elements: self.array_elements.len(),
        }
    }

    /// Returns memory usage in bytes (approximate)
    pub fn memory_usage(&self) -> usize {
        self.nodes.capacity() * std::mem::size_of::<AstNodeEntry>()
            + self.references.capacity() * std::mem::size_of::<CompactRefType>()
            + self.metadata.capacity()
                * (std::mem::size_of::<AstNodeId>() + std::mem::size_of::<AstNodeMetadata>())
            + self.dedup_map.capacity() * (8 + 4) // hash + id
            + self.function_args.capacity() * 4
            + self.array_elements.capacity() * 4
            + self.strings.memory_usage()
            + self.table_specs.capacity() * std::mem::size_of::<TableSpecifier>()
            + self.table_spec_dedup.capacity() * (8 + 4)
    }

    pub(crate) fn has_three_dimensional_refs(&self) -> bool {
        self.has_three_dimensional_refs
    }

    /// Clear all nodes from the arena
    pub fn clear(&mut self) {
        self.function_names.clear();
        self.sheet_names.clear();
        self.revision = self.revision.wrapping_add(1);
        self.nodes.clear();
        self.metadata.clear();
        self.references.clear();
        self.has_three_dimensional_refs = false;
        self.dedup_map.clear();
        self.function_args.clear();
        self.array_elements.clear();
        self.strings.clear();
        self.table_specs.clear();
        self.table_spec_dedup.clear();
        self.dedup_hits = 0;
    }
}

impl Default for AstArena {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for AstArena {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AstArena")
            .field("nodes", &self.nodes.len())
            .field("dedup_hits", &self.dedup_hits)
            .field("strings", &self.strings.len())
            .finish()
    }
}

/// Statistics about the AST arena
#[derive(Debug, Clone)]
pub struct AstArenaStats {
    pub node_count: usize,
    pub dedup_hits: usize,
    pub string_count: usize,
    pub table_spec_count: usize,
    pub total_args: usize,
    pub total_array_elements: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_ref_lookup_rejects_stale_ids() {
        let mut arena = AstArena::new();
        let name = arena.strings_mut().intern("N");
        let node = arena.insert_reference("N", CompactRefType::NamedRange(name));
        let Some(AstNodeData::Reference { ref_type, .. }) = arena.get(node).cloned() else {
            panic!("reference node");
        };
        assert!(arena.get_compact_ref(ref_type).is_some());
        arena.clear();
        assert!(arena.get_compact_ref(ref_type).is_none());
    }

    #[test]
    fn sparse_metadata_survives_compaction_and_clear() {
        let mut arena = AstArena::new();
        let _garbage = arena.insert_omitted();
        let data = AstNodeData::Literal(ValueRef::boolean(true));
        let meta = AstNodeMetadata {
            canonical_hash: 123,
            ..Default::default()
        };
        let root = arena.insert_with_meta(data.clone(), meta);
        assert_eq!(arena.insert(data), root);
        assert_eq!(arena.metadata(root), Some(meta));
        assert_eq!(arena.metadata.len(), 1);
        let (remap, _) = arena.compact([root]);
        let mapped = remap
            .get(root.as_u32() as usize)
            .copied()
            .map(AstNodeId::from_u32);
        assert_eq!(mapped.and_then(|id| arena.metadata(id)), Some(meta));
        arena.clear();
        assert!(arena.metadata.is_empty());
        let raw = arena.insert_omitted();
        assert_eq!(arena.metadata(raw), Some(AstNodeMetadata::default()));
        assert!(arena.metadata.is_empty());
    }

    #[test]
    fn reference_compaction_preserves_payload_and_structural_hash() {
        let mut arena = AstArena::new();
        let dead = arena.strings.intern("Dead");
        arena.insert_reference("Dead", CompactRefType::NamedRange(dead));
        let sheet = arena.strings.intern("Other");
        let reference = CompactRefType::Range {
            sheet: Some(SheetKey::Name(sheet)),
            start_row: 1,
            start_col: 2,
            end_row: 4,
            end_col: 3,
            start_row_abs: false,
            start_col_abs: true,
            end_row_abs: true,
            end_col_abs: false,
        };
        let root = arena.insert_reference("Other!$B1:C$4", reference);
        let expanded = arena.get(root).map(|node| arena.expand_node(node));
        let hash = expanded.as_ref().map(|node| arena.hash_node(node));
        let duplicate = arena.insert_reference("Other!$B1:C$4", reference);
        assert_eq!(duplicate, root);
        assert_eq!(arena.references.len(), 2);
        let (remap, _) = arena.compact([root]);
        let mapped = remap
            .get(root.as_u32() as usize)
            .copied()
            .map(AstNodeId::from_u32);
        let compacted = mapped
            .and_then(|id| arena.get(id))
            .map(|node| arena.expand_node(node));
        assert_eq!(compacted, expanded);
        assert_eq!(compacted.as_ref().map(|node| arena.hash_node(node)), hash);
        assert_eq!(arena.references.len(), 1);
        assert_eq!(
            Some(arena.insert_reference("Other!$B1:C$4", reference)),
            mapped
        );
        assert_eq!(arena.resolve_string(sheet), "Other");
    }

    #[test]
    fn arena_entry_layout_without_inline_metadata() {
        assert_eq!(std::mem::size_of::<AstNodeData>(), 52);
        assert_eq!(std::mem::size_of::<AstNodeData<RefId>>(), 12);
        assert_eq!(std::mem::size_of::<AstNodeEntry>(), 16);
    }

    #[test]
    fn test_ast_arena_literal() {
        let mut arena = AstArena::new();

        let lit1 = arena.insert_literal(ValueRef::small_int(42).unwrap());
        let lit2 = arena.insert_literal(ValueRef::boolean(true));

        assert_ne!(lit1, lit2);

        match arena.get(lit1) {
            Some(AstNodeData::Literal(v)) => {
                assert_eq!(v.as_small_int(), Some(42));
            }
            _ => panic!("Expected literal node"),
        }
    }

    #[test]
    fn test_ast_arena_deduplication() {
        let mut arena = AstArena::new();

        // Insert same literal twice
        let lit1 = arena.insert_literal(ValueRef::small_int(42).unwrap());
        let lit2 = arena.insert_literal(ValueRef::small_int(42).unwrap());

        assert_eq!(lit1, lit2); // Should be deduplicated
        assert_eq!(arena.stats().dedup_hits, 1);
    }

    #[test]
    fn test_ast_arena_binary_op() {
        let mut arena = AstArena::new();

        let left = arena.insert_literal(ValueRef::small_int(1).unwrap());
        let right = arena.insert_literal(ValueRef::small_int(2).unwrap());
        let add = arena.insert_binary_op(BinaryOperator::Add, left, right);

        match arena.get(add) {
            Some(AstNodeData::BinaryOp {
                operator,
                left_id,
                right_id,
            }) => {
                assert_eq!(*operator, BinaryOperator::Add);
                assert_eq!(*left_id, left);
                assert_eq!(*right_id, right);
            }
            _ => panic!("Expected binary op node"),
        }
    }

    #[test]
    fn test_ast_arena_function() {
        let mut arena = AstArena::new();

        let arg1 = arena.insert_literal(ValueRef::small_int(10).unwrap());
        let arg2 = arena.insert_literal(ValueRef::small_int(20).unwrap());
        let arg3 = arena.insert_literal(ValueRef::small_int(30).unwrap());

        let func = arena.insert_function("SUM", vec![arg1, arg2, arg3]);

        match arena.get(func) {
            Some(AstNodeData::Function {
                name_id,
                args_count,
                ..
            }) => {
                assert_eq!(arena.resolve_string(*name_id), "SUM");
                assert_eq!(*args_count, 3);
            }
            _ => panic!("Expected function node"),
        }

        let args = arena.get_function_args(func).unwrap();
        assert_eq!(args, &[arg1, arg2, arg3]);
    }

    #[test]
    fn test_ast_arena_structural_sharing() {
        let mut arena = AstArena::new();

        // Create "A1" reference that will be shared
        let a1_ref = arena.insert_reference(
            "A1",
            CompactRefType::Cell {
                sheet: None,
                row: 1,
                col: 1,
                row_abs: false,
                col_abs: false,
            },
        );

        // Create "A1 + 1"
        let one = arena.insert_literal(ValueRef::small_int(1).unwrap());
        let expr1 = arena.insert_binary_op(BinaryOperator::Add, a1_ref, one);

        // Create "A1 * 2"
        let two = arena.insert_literal(ValueRef::small_int(2).unwrap());
        let expr2 = arena.insert_binary_op(BinaryOperator::try_from("*").unwrap(), a1_ref, two);

        // A1 reference should be shared
        assert_eq!(arena.stats().node_count, 5); // A1, 1, +expr, 2, *expr

        // Try to insert A1 again - should be deduplicated
        let a1_ref2 = arena.insert_reference(
            "A1",
            CompactRefType::Cell {
                sheet: None,
                row: 1,
                col: 1,
                row_abs: false,
                col_abs: false,
            },
        );
        assert_eq!(a1_ref, a1_ref2);
    }

    #[test]
    fn test_ast_arena_array() {
        let mut arena = AstArena::new();

        let elements = vec![
            arena.insert_literal(ValueRef::small_int(1).unwrap()),
            arena.insert_literal(ValueRef::small_int(2).unwrap()),
            arena.insert_literal(ValueRef::small_int(3).unwrap()),
            arena.insert_literal(ValueRef::small_int(4).unwrap()),
        ];

        let array = arena.insert_array(2, 2, elements.clone());

        match arena.get(array) {
            Some(AstNodeData::Array { rows, cols, .. }) => {
                assert_eq!(*rows, 2);
                assert_eq!(*cols, 2);
            }
            _ => panic!("Expected array node"),
        }

        let stored_elements = arena.get_array_elements(array).unwrap();
        assert_eq!(stored_elements, &elements[..]);
    }

    #[test]
    fn test_ast_arena_complex_expression() {
        let mut arena = AstArena::new();

        // Build: SUM(A1:A10) + IF(B1 > 0, C1, D1)

        // A1:A10 range
        let range = arena.insert_reference(
            "A1:A10",
            CompactRefType::Range {
                sheet: None,
                start_row: 1,
                start_col: 1,
                end_row: 10,
                end_col: 1,
                start_row_abs: false,
                start_col_abs: false,
                end_row_abs: false,
                end_col_abs: false,
            },
        );

        // SUM(A1:A10)
        let sum = arena.insert_function("SUM", vec![range]);

        // B1 reference
        let b1 = arena.insert_reference(
            "B1",
            CompactRefType::Cell {
                sheet: None,
                row: 1,
                col: 2,
                row_abs: false,
                col_abs: false,
            },
        );

        // 0 literal
        let zero = arena.insert_literal(ValueRef::small_int(0).unwrap());

        // B1 > 0
        let condition = arena.insert_binary_op(BinaryOperator::try_from(">").unwrap(), b1, zero);

        // C1 and D1 references
        let c1 = arena.insert_reference(
            "C1",
            CompactRefType::Cell {
                sheet: None,
                row: 1,
                col: 3,
                row_abs: false,
                col_abs: false,
            },
        );
        let d1 = arena.insert_reference(
            "D1",
            CompactRefType::Cell {
                sheet: None,
                row: 1,
                col: 4,
                row_abs: false,
                col_abs: false,
            },
        );

        // IF(B1 > 0, C1, D1)
        let if_expr = arena.insert_function("IF", vec![condition, c1, d1]);

        // Final: SUM(...) + IF(...)
        let final_expr = arena.insert_binary_op(BinaryOperator::Add, sum, if_expr);

        // Verify structure
        assert!(arena.get(final_expr).is_some());
        // Note: zero literal gets deduplicated if used multiple times
        // We have: range, sum, b1, zero, condition(>), c1, d1, if_expr, final_expr(+)
        // That's 9 unique nodes (zero is deduplicated)
        assert_eq!(arena.stats().node_count, 9); // All unique nodes except deduplicated zero
    }

    #[test]
    fn test_ast_arena_string_deduplication() {
        let mut arena = AstArena::new();

        // Use same operator multiple times
        let one = arena.insert_literal(ValueRef::small_int(1).unwrap());
        let two = arena.insert_literal(ValueRef::small_int(2).unwrap());
        let three = arena.insert_literal(ValueRef::small_int(3).unwrap());

        let add1 = arena.insert_binary_op(BinaryOperator::Add, one, two);
        let add2 = arena.insert_binary_op(BinaryOperator::Add, two, three);
        let add3 = arena.insert_binary_op(BinaryOperator::Add, one, three);

        // Operators are stored directly, not interned as strings.
        assert_eq!(arena.strings().len(), 0);
    }

    #[test]
    fn test_ast_arena_clear() {
        let mut arena = AstArena::new();

        arena.insert_literal(ValueRef::small_int(1).unwrap());
        arena.insert_literal(ValueRef::small_int(2).unwrap());
        let left = arena.insert_literal(ValueRef::small_int(3).unwrap());
        let right = arena.insert_literal(ValueRef::small_int(4).unwrap());
        arena.insert_binary_op(BinaryOperator::Add, left, right);

        assert_eq!(arena.stats().node_count, 5);

        arena.clear();

        assert_eq!(arena.stats().node_count, 0);
        assert_eq!(arena.strings().len(), 0);
    }
}
