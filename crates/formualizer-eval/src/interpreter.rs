mod filtered_rank;
mod sumproduct;
mod vector_predicate;
pub(crate) use vector_predicate::VectorPredicate;

use crate::{
    CellRef,
    broadcast::broadcast_shape,
    coercion,
    traits::{ArgumentHandle, DefaultFunctionContext, EvaluationContext},
};
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::{ASTNode, ASTNodeType, ReferenceType};
use formualizer_parse::{BinaryOperator, UnaryOperator};
use rustc_hash::FxHashMap;
use std::{borrow::Cow, cell::Cell, sync::Arc};

use crate::engine::arena::ast::{CALL_NODE_NAME, SheetKey, XLSX_DATA_TABLE_NODE_NAME};
use crate::engine::arena::{AstNodeData, AstNodeId, CompactRefType, DataStore};
use crate::engine::sheet_registry::SheetRegistry;
use crate::engine::template::canonical::LiteralSlotId;
use crate::engine::used_extent::{
    ExtentPolicy, OpenRangeBounds, resolve_used_extent_with_fallback,
};
use crate::function_registry::ProviderReporting;

/// A spill reference whose operand is not a single-cell reference or name.
fn spill_operand_error() -> ExcelError {
    ExcelError::new(ExcelErrorKind::Ref)
        .with_message("Spill reference operand must be a single cell or a name")
}

/// A postfix call's callee must evaluate to a callable.
fn call_expression_error() -> ExcelError {
    ExcelError::new_value().with_message("Expression is not callable")
}

pub(crate) fn is_lambda_formula(ast: &ASTNode) -> bool {
    matches!(
        &ast.node_type,
        ASTNodeType::Function { name, .. }
            if name.eq_ignore_ascii_case("LAMBDA") || name.eq_ignore_ascii_case("_xlfn.LAMBDA")
    )
}

pub(crate) fn probe_range_dimensions<C: EvaluationContext + ?Sized>(
    context: &C,
    current_sheet: &str,
    reference: &ReferenceType,
) -> Option<(u32, u32)> {
    match reference {
        ReferenceType::Range {
            sheet,
            start_row,
            start_col,
            end_row,
            end_col,
            ..
        } => {
            let sheet_name = sheet.as_deref().unwrap_or(current_sheet);
            let extent = resolve_used_extent_with_fallback(
                OpenRangeBounds {
                    start_row: *start_row,
                    start_column: *start_col,
                    end_row: *end_row,
                    end_column: *end_col,
                },
                ExtentPolicy::EvaluationCompat {
                    fallback_row: None,
                    fallback_column: None,
                },
                || context.sheet_bounds(sheet_name).map(|bounds| bounds.0),
                || context.sheet_bounds(sheet_name).map(|bounds| bounds.1),
                |first, last| context.used_rows_for_columns(sheet_name, first, last),
                |first, last| context.used_cols_for_rows(sheet_name, first, last),
            );
            let Some(extent) = extent else {
                return Some((0, 0));
            };
            Some((
                extent.end_row - extent.start_row + 1,
                extent.end_column - extent.start_column + 1,
            ))
        }
        ReferenceType::Cell { .. } => Some((1, 1)),
        _ => None,
    }
}

#[derive(Clone)]
pub enum LocalBinding {
    Value(LiteralValue),
    /// A local bound to a spreadsheet reference expression.
    ///
    /// `value` is exactly what [`LocalBinding::Value`] would have carried, so the
    /// value path is unchanged; `reference` additionally lets a by-ref argument
    /// slot see the range the local was bound to.
    ValueWithReference {
        value: LiteralValue,
        reference: ReferenceType,
    },
    Callable(Arc<dyn crate::traits::CustomCallable>),
}

#[derive(Clone, Default)]
pub struct LocalEnv {
    head: Option<Arc<EnvFrame>>,
}

#[derive(Clone)]
struct EnvFrame {
    parent: Option<Arc<EnvFrame>>,
    /// Names are upper case. A frame holds one binding (`LET`) or one call's
    /// parameters (`LAMBDA`, names distinct), so a linear scan beats a map.
    bindings: smallvec::SmallVec<[FrameSlot; 2]>,
}

#[derive(Clone)]
struct FrameSlot {
    name: Arc<str>,
    binding: LocalBinding,
    omitted: bool,
}

impl LocalEnv {
    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    fn norm(name: &str) -> String {
        name.to_ascii_uppercase()
    }

    pub(crate) fn contains_name(&self, name: &str) -> bool {
        if self.head.is_none() {
            return false;
        }
        let mut current = self.head.as_deref();
        while let Some(frame) = current {
            if frame.slot(name).is_some() {
                return true;
            }
            current = frame.parent.as_deref();
        }
        false
    }

    pub fn lookup(&self, name: &str) -> Option<LocalBinding> {
        self.lookup_slot(name).map(|(value, _)| value.clone())
    }

    fn lookup_slot(&self, name: &str) -> Option<(&LocalBinding, bool)> {
        let mut current = Some(self.head.as_deref()?);
        while let Some(frame) = current {
            if let Some(slot) = frame.slot(name) {
                return Some((&slot.binding, slot.omitted));
            }
            current = frame.parent.as_deref();
        }
        None
    }

    pub(crate) fn is_omitted(&self, name: &str) -> bool {
        self.lookup_slot(name).is_some_and(|(_, omitted)| omitted)
    }

    pub fn with_binding(&self, name: &str, value: LocalBinding) -> Self {
        self.with_parameter(name, value, false)
    }

    pub(crate) fn with_parameter(&self, name: &str, value: LocalBinding, omitted: bool) -> Self {
        self.with_parameters([(Arc::from(Self::norm(name)), value, omitted)])
    }

    /// One frame for all of a call's parameters. `name` is upper case and the
    /// names are distinct.
    pub(crate) fn with_parameters(
        &self,
        parameters: impl IntoIterator<Item = (Arc<str>, LocalBinding, bool)>,
    ) -> Self {
        Self {
            head: Some(Arc::new(EnvFrame {
                parent: self.head.clone(),
                bindings: parameters
                    .into_iter()
                    .map(|(name, binding, omitted)| FrameSlot {
                        name,
                        binding,
                        omitted,
                    })
                    .collect(),
            })),
        }
    }
}

impl EnvFrame {
    #[inline]
    fn slot(&self, name: &str) -> Option<&FrameSlot> {
        self.bindings
            .iter()
            .find(|slot| slot.name.eq_ignore_ascii_case(name))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct InterpreterParameterBindings<'a> {
    pub(crate) literal_slots_by_node: &'a FxHashMap<AstNodeId, LiteralSlotId>,
    pub(crate) literal_values: &'a [LiteralValue],
    /// Program 3: values of a family template's run-invariant calls,
    /// computed once per run (the same cells for every member).
    pub(crate) invariant_values: Option<&'a InvariantValues>,
    /// The template's calls that the run can answer from an index.
    pub(crate) indexed_calls: Option<&'a dyn IndexedCalls>,
}

/// Calls of a family template that its run answers from an index when a
/// member's evaluation reaches them.
pub(crate) trait IndexedCalls {
    /// The value of call `node` at the member's offset. `None`: evaluate it.
    fn value(
        &self,
        node: AstNodeId,
        interpreter: &Interpreter<'_>,
        row_delta: i64,
        col_delta: i64,
    ) -> Result<Option<LiteralValue>, ExcelError>;
}

/// Values of run-invariant calls by node (see `InterpreterParameterBindings`).
pub(crate) type InvariantValues =
    FxHashMap<AstNodeId, (LiteralValue, Option<crate::format::FormatId>)>;

/// Internal fast path; recording contexts deliberately retain their read hooks.
pub(crate) trait ArenaCellResolver {
    fn cached_vector_mask(
        &self,
        view: &crate::engine::range_view::RangeView<'_>,
        pred: VectorPredicate<'_>,
        build: &mut dyn FnMut() -> Option<std::sync::Arc<arrow_array::BooleanArray>>,
    ) -> Option<std::sync::Arc<arrow_array::BooleanArray>>;

    fn three_dimensional_areas(
        &self,
        reference: &ReferenceType,
    ) -> Result<Vec<ReferenceType>, ExcelError>;

    fn resolve_arena_range(
        &self,
        reference: &CompactRefType,
        current: crate::SheetId,
        row_delta: i64,
        col_delta: i64,
    ) -> Result<crate::engine::range_view::RangeView<'_>, ExcelError>;

    fn resolve_arena_cell(
        &self,
        sheet: Option<SheetKey>,
        current: crate::SheetId,
        row: u32,
        col: u32,
    ) -> Result<(LiteralValue, Option<crate::format::FormatId>), ExcelError>;
}

type ResolvedCallable = (
    Option<std::sync::Arc<dyn crate::function::Function>>,
    Option<crate::function::FnCaps>,
    ProviderReporting,
);

/// Immutable function snapshot shared by every interpreter in one evaluation request.
#[derive(Default)]
pub(crate) struct ResolvedFunctions {
    callback_state: Option<std::sync::Arc<crate::external_callbacks::CallbackState>>,
    functions: Vec<Option<std::sync::Arc<dyn crate::function::Function>>>,
    slots: rustc_hash::FxHashMap<crate::engine::arena::StringId, usize>,
    revision: Option<(u64, Option<u64>, u64)>,
    ast_revision: Option<(u64, Option<u64>, u64, usize, u64)>,
    ast_functions: rustc_hash::FxHashMap<Box<str>, ResolvedCallable>,
    capabilities: Vec<Option<crate::function::FnCaps>>,
    reporting: Vec<ProviderReporting>,
    /// The provider's `IF` is the sealed builtin, so `IFS` may be evaluated as the
    /// `IF` chain it stands for (see `IFS_CHAIN_MAX_PAIRS`).
    if_is_sealed_builtin: bool,
}

/// `IFS(c1,v1,...,cn,vn)` is evaluated as `IF(c1,v1,IF(c2,v2,...,IF(cn,vn,#N/A)))` for an even
/// argument count of at most this many pairs, Excel's own limit. A longer chain, and an odd or
/// empty argument list, stay with `IfsFn`.
pub(crate) const IFS_CHAIN_MAX_PAIRS: usize = 127;

/// Whether `IFS` called with `argument_count` arguments is evaluated as an `IF` chain.
pub(crate) fn ifs_chain_arity(argument_count: usize) -> bool {
    argument_count >= 2
        && argument_count.is_multiple_of(2)
        && argument_count / 2 <= IFS_CHAIN_MAX_PAIRS
}

impl ResolvedFunctions {
    pub(crate) fn refresh(
        &mut self,
        store: &DataStore,
        provider: &dyn crate::traits::FunctionProvider,
    ) {
        self.callback_state = crate::external_callbacks::active();
        let revision = (
            crate::function_registry::semantic_epoch_lock_free(),
            provider.planning_semantic_revision(),
            store.resolution_revision(),
        );
        if self.revision != Some(revision) || revision.1.is_none() {
            self.functions.clear();
            self.capabilities.clear();
            self.reporting.clear();
            self.slots.clear();
            self.ast_revision = None;
        }
        // New names append without invalidating existing slots. Non-function
        // edits do not change the reset revision or allocate here.
        for id in store.function_names() {
            if self.slots.contains_key(&id) {
                continue;
            }
            let name = store.resolve_ast_string(id);
            let function = if name == CALL_NODE_NAME {
                None
            } else {
                provider.get_function("", name)
            };
            let caps = function.as_ref().map(|function| {
                crate::external_callbacks::metadata(
                    function.as_ref(),
                    crate::function::FnCaps::empty,
                    || function.caps(),
                )
            });
            let reporting = function
                .as_ref()
                .map_or(ProviderReporting::Unverified, |function| {
                    crate::function_registry::operation_reporting_contract("", name, function)
                });
            self.reporting.push(reporting);
            self.slots.insert(id, self.functions.len());
            self.functions.push(function);
            self.capabilities.push(caps);
        }
        // Only an `IFS` call reads this flag: any other arena makes no extra provider lookup.
        self.if_is_sealed_builtin = store
            .function_names()
            .any(|id| store.resolve_ast_string(id) == "IFS")
            && provider.get_function("", "IF").is_some_and(|function| {
                crate::function_registry::operation_reporting_contract("", "IF", &function)
                    == ProviderReporting::SealedBuiltin
            });
        // Capture before resolving so racing registration invalidates next pass.
        self.revision = Some(revision);
    }

    /// Whether the call `id` (a function name in the arena) is the sealed builtin `IFS`
    /// and the provider's `IF` is the sealed builtin: the call is evaluated as an `IF`
    /// chain when its argument count allows (`ifs_chain_arity`).
    pub(crate) fn is_ifs_if_chain(
        &self,
        store: &DataStore,
        id: crate::engine::arena::StringId,
    ) -> bool {
        self.if_is_sealed_builtin
            && store.resolve_ast_string(id) == "IFS"
            && !crate::external_callbacks::planning_failed()
            && self
                .get_with_reporting(id)
                .is_some_and(|(_, reporting)| reporting == ProviderReporting::SealedBuiltin)
    }

    /// Whether the table describes `store` and `provider` as they are now:
    /// same registry epoch, a known and unchanged provider revision, same
    /// arena reset revision, and every function name in the arena resolved.
    /// Callers outside an evaluation request (which refreshes the table) use
    /// this to decide between the table and live provider lookups.
    pub(crate) fn is_current(
        &self,
        store: &DataStore,
        provider: &dyn crate::traits::FunctionProvider,
    ) -> bool {
        let Some((epoch, Some(provider_revision), arena_revision)) = self.revision else {
            return false;
        };
        epoch == crate::function_registry::semantic_epoch_lock_free()
            && provider.planning_semantic_revision() == Some(provider_revision)
            && store.resolution_revision() == arena_revision
            // Names only append within a revision. The table contains every
            // name present at refresh, so equal counts exclude any new ones.
            && store.function_names().len() == self.slots.len()
    }

    pub(crate) fn refresh_ast_functions<'n>(
        &mut self,
        store: &DataStore,
        provider: &dyn crate::traits::FunctionProvider,
        named: impl Iterator<Item = &'n ASTNode>,
        symbol_revision: u64,
    ) {
        let Some((epoch, provider_revision, arena_revision)) = self.revision else {
            return;
        };
        let revision = (
            epoch,
            provider_revision,
            arena_revision,
            self.functions.len(),
            symbol_revision,
        );
        if self.ast_revision == Some(revision) {
            return;
        }
        fn collect(node: &ASTNode, names: &mut std::collections::BTreeSet<String>) {
            match &node.node_type {
                ASTNodeType::Function { name, args } => {
                    names.insert(name.clone());
                    for arg in args {
                        collect(arg, names);
                    }
                }
                ASTNodeType::UnaryOp { expr, .. } => collect(expr, names),
                ASTNodeType::BinaryOp { left, right, .. } => {
                    collect(left, names);
                    collect(right, names);
                }
                ASTNodeType::Array(rows) => {
                    for node in rows.iter().flatten() {
                        collect(node, names);
                    }
                }
                _ => {}
            }
        }
        let mut names = std::collections::BTreeSet::new();
        let definitions_changed = self
            .ast_revision
            .is_none_or(|previous| previous.4 != symbol_revision);
        if definitions_changed {
            for node in named {
                collect(node, &mut names);
            }
            self.ast_functions.clear();
        }
        for (id, slot) in &self.slots {
            let name = store.resolve_ast_string(*id);
            if self.ast_functions.contains_key(name) {
                continue;
            }
            let function = self.functions.get(*slot).cloned().flatten();
            let caps = self.capabilities.get(*slot).copied().flatten();
            self.ast_functions
                .insert(name.into(), (function, caps, self.reporting[*slot]));
        }
        for name in names {
            self.ast_functions
                .entry(name.into_boxed_str())
                .or_insert_with_key(|name| {
                    let function = provider.get_function("", name);
                    let caps = function.as_ref().map(|function| {
                        crate::external_callbacks::metadata(
                            function.as_ref(),
                            crate::function::FnCaps::empty,
                            || function.caps(),
                        )
                    });
                    let reporting =
                        function
                            .as_ref()
                            .map_or(ProviderReporting::Unverified, |function| {
                                crate::function_registry::operation_reporting_contract(
                                    "", name, function,
                                )
                            });
                    (function, caps, reporting)
                });
        }
        self.ast_revision = Some(revision);
    }

    /// Runtime snapshot lookup for run planners; intentionally not the provider's
    /// potentially distinct `get_function_for_planning` contract.
    pub(crate) fn get_named(&self, name: &str) -> Option<&dyn crate::function::Function> {
        if crate::external_callbacks::planning_failed() {
            return None;
        }
        self.ast_functions.get(name)?.0.as_deref()
    }

    pub(crate) fn get(
        &self,
        id: crate::engine::arena::StringId,
    ) -> Option<&dyn crate::function::Function> {
        if crate::external_callbacks::planning_failed() {
            return None;
        }
        self.get_with_reporting(id).map(|(function, _)| function)
    }

    /// Specialized kernels bypass FunctionContext reports. While evidence is
    /// active, only the sealed builtin instance can inherit their reporting
    /// obligation; arbitrary providers execute through observable dispatch.
    pub(crate) fn get_for_optimized_call(
        &self,
        id: crate::engine::arena::StringId,
        evidence: bool,
    ) -> Option<&dyn crate::function::Function> {
        if crate::external_callbacks::planning_failed() {
            return None;
        }
        let (function, reporting) = self.get_with_reporting(id)?;
        (crate::external_callbacks::metadata_error(function, "").is_none()
            && (!evidence || reporting == ProviderReporting::SealedBuiltin))
            .then_some(function)
    }

    fn get_with_reporting(
        &self,
        id: crate::engine::arena::StringId,
    ) -> Option<(&dyn crate::function::Function, ProviderReporting)> {
        let slot = *self.slots.get(&id)?;
        Some((self.functions.get(slot)?.as_deref()?, self.reporting[slot]))
    }

    pub(crate) fn pure_builtin_capabilities(
        &self,
        id: crate::engine::arena::StringId,
    ) -> Option<crate::function::FnCaps> {
        let slot = *self.slots.get(&id)?;
        let caps = self.capabilities.get(slot).copied().flatten()?;
        (self.reporting.get(slot) == Some(&ProviderReporting::SealedBuiltin)
            && caps.contains(crate::function::FnCaps::PURE))
        .then_some(caps)
    }
}

pub(crate) enum ResolvedFunction<'a> {
    Borrowed(&'a dyn crate::function::Function, ProviderReporting),
    Owned(
        std::sync::Arc<dyn crate::function::Function>,
        ProviderReporting,
    ),
}
impl ResolvedFunction<'_> {
    pub(crate) fn reports_known_limitations(&self) -> bool {
        match self {
            Self::Borrowed(_, reporting) | Self::Owned(_, reporting) => {
                *reporting != ProviderReporting::Unverified
            }
        }
    }
    fn is_sealed_builtin(&self) -> bool {
        match self {
            Self::Borrowed(_, reporting) | Self::Owned(_, reporting) => {
                *reporting == ProviderReporting::SealedBuiltin
            }
        }
    }

    fn owned(name: &str, function: std::sync::Arc<dyn crate::function::Function>) -> Self {
        let reporting = crate::function_registry::operation_reporting_contract("", name, &function);
        Self::Owned(function, reporting)
    }
}
impl std::ops::Deref for ResolvedFunction<'_> {
    type Target = dyn crate::function::Function;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(f, _) => *f,
            Self::Owned(f, _) => f.as_ref(),
        }
    }
}

/// A failed ':' combination is a spreadsheet value. An error evaluating
/// either endpoint propagates out of the expression instead.
pub(crate) enum BindingReference {
    Reference(ReferenceType),
    ErrorValue(ExcelError),
}

/// The evaluated arguments of a LAMBDA call, by position.
struct CallArguments {
    values: Vec<LiteralValue>,
    references: Vec<Option<ReferenceType>>,
    omissions: smallvec::SmallVec<[bool; 4]>,
    callables: smallvec::SmallVec<[Option<Arc<dyn crate::traits::CustomCallable>>; 4]>,
}

pub struct Interpreter<'a> {
    pub context: &'a dyn EvaluationContext,
    pub(crate) diagnostics: Option<&'a crate::operation_diagnostics::OperationDiagnosticCollector>,
    resolved_functions: Option<&'a ResolvedFunctions>,
    arena_cells: Option<&'a dyn ArenaCellResolver>,
    current_sheet: &'a str,
    current_cell: Option<crate::CellRef>,
    local_env: LocalEnv,
    // Set only on the interpreter passed across a callable boundary. A
    // closure consumes the slot flags when it constructs its lexical frame.
    call_omissions: smallvec::SmallVec<[bool; 4]>,
    // Set alongside `call_omissions`: the callable each argument evaluated
    // to, when it did, so a LAMBDA argument binds as a callable parameter.
    call_callables: smallvec::SmallVec<[Option<Arc<dyn crate::traits::CustomCallable>>; 4]>,
    allow_missing_trailing_args: bool,
    reference_row_delta: i64,
    reference_col_delta: i64,
    defined_name_depth: u8,
    /// Operator and call levels open on this thread's stack for the cell
    /// being evaluated. An interpreter derived from this one (a defined
    /// name's body, a LAMBDA call, a LET scope) starts at its parent's
    /// current depth, so the count runs across those boundaries.
    eval_depth: Cell<u16>,
    /// The function and LAMBDA calls among those levels.
    call_depth: Cell<u16>,
    /// Whether [`MAX_NESTED_EVAL_DEPTH`] and [`MAX_NESTED_CALL_DEPTH`] apply:
    /// set inside a defined name's body and a local scope, the two places a
    /// formula re-enters another expression at its current depth.
    depth_limited: bool,
    disable_ast_planner: bool,
    parameter_bindings: Option<InterpreterParameterBindings<'a>>,
    /// The stop check of the callables this interpreter invokes.
    call_checkpoint: crate::engine::cancel::CallCheckpoint,
}

/// Most operator and call levels a cell's evaluation may have open once it is
/// inside a defined name's body or a local (LET / LAMBDA) scope.
///
/// The parser bounds one formula: 256 levels of height by default, of which
/// at most 72 can be nested calls (its Pratt-frame limit). That is what the
/// evaluator's stack use is sized and tested for. A caller-relative defined
/// name is evaluated inline, on the caller's stack, at whatever depth it is
/// referenced, and so is a LAMBDA body at its call. Without a shared count
/// each of those starts a fresh formula's worth: 31 nested names of height
/// 250 are 7,750 levels and overflow an 8 MiB stack. With it, everything a
/// cell evaluates nests no deeper than one formula at the parser's default
/// limits. A formula outside any name or local scope is not limited here; its
/// shape is the parser's to bound.
const MAX_NESTED_EVAL_DEPTH: u16 = 256;

/// Most function and LAMBDA calls among those levels. A call level uses
/// several times the stack of an operator level (argument handles, the
/// function's own frames, the panic boundary), so calls are bounded on their
/// own, at the parser's default Pratt-frame limit.
const MAX_NESTED_CALL_DEPTH: u16 = 72;

/// One operator or call level on the evaluation stack. Dropping it closes the
/// level.
struct EvalFrame<'i> {
    depth: &'i Cell<u16>,
    calls: Option<&'i Cell<u16>>,
}

impl Drop for EvalFrame<'_> {
    #[inline]
    fn drop(&mut self) {
        self.depth.set(self.depth.get().saturating_sub(1));
        if let Some(calls) = self.calls {
            calls.set(calls.get().saturating_sub(1));
        }
    }
}

#[cold]
#[inline(never)]
fn nesting_limit_error() -> ExcelError {
    ExcelError::new(ExcelErrorKind::Num).with_message("Formula nesting limit exceeded")
}

impl<'a> Interpreter<'a> {
    pub(crate) fn reference_diagnostic_scope(
        &self,
    ) -> Option<crate::operation_diagnostics::Scope<'a>> {
        self.diagnostics
            .map(|collector| collector.reference_scope(self.current_cell))
    }

    fn unavailable(&self, operation: crate::operation_diagnostics::UnavailableOperation) {
        if let Some(collector) = self.diagnostics {
            collector.record(self.current_cell, operation);
        }
    }

    fn unknown_function(&self, name: &str) {
        self.unavailable(
            crate::operation_diagnostics::UnavailableOperation::UnknownFunction {
                name: name.to_owned(),
            },
        );
    }

    /// Catch function/callable code without changing healthy dispatch telemetry.
    fn function_call<T: crate::function::PanicResult>(
        &self,
        name: &str,
        run: impl FnOnce() -> T,
    ) -> T {
        let result = self.function_catch(name, run);
        // Custom callables have no resolved Function instance for the combined
        // dispatch check. Avoid TLS unless the owning snapshot saw a fault.
        let failed = self
            .resolved_functions
            .and_then(|t| t.callback_state.as_deref())
            .is_none_or(crate::external_callbacks::CallbackState::failed);
        if failed {
            crate::external_callbacks::pending().map_or(result, T::panicked)
        } else {
            result
        }
    }
    fn function_catch<T: crate::function::PanicResult>(
        &self,
        name: &str,
        run: impl FnOnce() -> T,
    ) -> T {
        match crate::function::catch_function_panic(name, run) {
            Ok(result) => result,
            Err(error) => {
                self.unavailable(
                    crate::operation_diagnostics::UnavailableOperation::FunctionPanicked {
                        name: name.to_ascii_uppercase(),
                    },
                );
                T::panicked(error)
            }
        }
    }

    #[inline(always)]
    fn execution_error(
        &self,
        function: &dyn crate::function::Function,
        name: &str,
    ) -> Option<ExcelError> {
        match self
            .resolved_functions
            .and_then(|table| table.callback_state.as_deref())
        {
            Some(state) if !state.failed() => None,
            Some(state) => state.execution_error(function, name),
            None => crate::external_callbacks::execution_error(function, name),
        }
    }

    pub(crate) fn diagnostic_dispatch<T: crate::function::PanicResult>(
        &self,
        name: &str,
        function: &dyn crate::function::Function,
        reporting: bool,
        run: impl FnOnce() -> T,
        unimplemented: impl FnOnce(&T) -> bool,
    ) -> T {
        // Ordinary evaluation has no evidence scope. Keep healthy dispatch to
        // the required invocation catch and two borrowed request-fault checks;
        // materialize attribution only after a callback actually failed.
        if self.diagnostics.is_none()
            && let Some(state) = self
                .resolved_functions
                .and_then(|table| table.callback_state.as_deref())
            && !state.failed()
        {
            let value = self.function_catch(name, run);
            return if state.failed() {
                state
                    .execution_error(function, name)
                    .map_or(value, T::panicked)
            } else {
                value
            };
        }
        let collector = self.diagnostics;
        if let Some(collector) = collector {
            collector.dispatch_started();
        }
        let scope = collector.map(|c| c.scope(crate::operation_diagnostics::Mode::Inherit));
        let result = if let Some(error) = self.execution_error(function, name) {
            let operation_name = match error.extra() {
                formualizer_common::ExcelErrorExtra::FunctionPanicked { function, .. } => {
                    function.clone()
                }
                _ => name.to_ascii_uppercase(),
            };
            self.unavailable(
                crate::operation_diagnostics::UnavailableOperation::FunctionPanicked {
                    name: operation_name,
                },
            );
            T::panicked(error)
        } else {
            let value = self.function_call(name, run);
            if let Some(error) = self.execution_error(function, name) {
                let operation_name = match error.extra() {
                    formualizer_common::ExcelErrorExtra::FunctionPanicked { function, .. } => {
                        function.clone()
                    }
                    _ => name.to_ascii_uppercase(),
                };
                self.unavailable(
                    crate::operation_diagnostics::UnavailableOperation::FunctionPanicked {
                        name: operation_name,
                    },
                );
                T::panicked(error)
            } else {
                value
            }
        };
        if let Some(scope) = scope {
            if !scope.tainted() && unimplemented(&result) {
                self.unavailable(
                    crate::operation_diagnostics::UnavailableOperation::UnimplementedFunction {
                        name: name.to_ascii_uppercase(),
                    },
                );
            }
            if !reporting
                && collector.is_some_and(|collector| collector.tracks_unverified_providers())
            {
                self.unavailable(
                    crate::operation_diagnostics::UnavailableOperation::UnverifiedProvider {
                        name: name.to_ascii_uppercase(),
                    },
                );
            }
        }
        result
    }

    pub fn new(context: &'a dyn EvaluationContext, current_sheet: &'a str) -> Self {
        Self {
            context,
            diagnostics: context.operation_diagnostic_collector(),
            resolved_functions: None,
            arena_cells: None,
            current_sheet,
            current_cell: None,
            local_env: LocalEnv::default(),
            call_omissions: smallvec::SmallVec::new(),
            call_callables: smallvec::SmallVec::new(),
            allow_missing_trailing_args: false,
            reference_row_delta: 0,
            reference_col_delta: 0,
            defined_name_depth: 0,
            eval_depth: Cell::new(0),
            call_depth: Cell::new(0),
            depth_limited: false,
            disable_ast_planner: false,
            parameter_bindings: None,
            call_checkpoint: Default::default(),
        }
    }

    pub fn new_with_cell(
        context: &'a dyn EvaluationContext,
        current_sheet: &'a str,
        cell: crate::CellRef,
    ) -> Self {
        Self {
            context,
            diagnostics: context.operation_diagnostic_collector(),
            resolved_functions: None,
            arena_cells: None,
            current_sheet,
            current_cell: Some(cell),
            local_env: LocalEnv::default(),
            call_omissions: smallvec::SmallVec::new(),
            call_callables: smallvec::SmallVec::new(),
            allow_missing_trailing_args: false,
            reference_row_delta: 0,
            reference_col_delta: 0,
            defined_name_depth: 0,
            eval_depth: Cell::new(0),
            call_depth: Cell::new(0),
            depth_limited: false,
            disable_ast_planner: false,
            parameter_bindings: None,
            call_checkpoint: Default::default(),
        }
    }

    /// An interpreter for another cell's formula that is evaluated inline (a
    /// database function's computed criterion). It runs on the stack this one
    /// is using, so it continues this one's depth count and is depth-limited.
    pub(crate) fn inline_cell_interpreter<'s>(
        &self,
        sheet: &'s str,
        cell: crate::CellRef,
    ) -> Interpreter<'s>
    where
        'a: 's,
    {
        let mut interp = Interpreter::new_with_cell(self.context, sheet, cell);
        interp.eval_depth = Cell::new(self.eval_depth.get());
        interp.call_depth = Cell::new(self.call_depth.get());
        interp.depth_limited = true;
        interp
    }

    pub(crate) fn with_arena_cells(mut self, resolver: &'a dyn ArenaCellResolver) -> Self {
        self.arena_cells = Some(resolver);
        self
    }

    pub(crate) fn with_resolved_functions(mut self, table: &'a ResolvedFunctions) -> Self {
        self.resolved_functions = Some(table);
        self
    }

    pub(crate) fn ast_function(&self, name: &str) -> Option<ResolvedFunction<'_>> {
        if let Some(table) = self.resolved_functions
            && let Some(function) = table.ast_functions.get(name)
        {
            return function
                .0
                .as_deref()
                .map(|f| ResolvedFunction::Borrowed(f, function.2));
        }
        self.context
            .get_function("", name)
            .map(|function| ResolvedFunction::owned(name, function))
    }

    pub(crate) fn ast_function_capabilities(&self, name: &str) -> Option<crate::function::FnCaps> {
        if let Some(table) = self.resolved_functions
            && let Some(caps) = table.ast_functions.get(name)
        {
            return caps.1;
        }
        self.context.function_capabilities("", name)
    }

    pub(crate) fn ast_function_arc(
        &self,
        ns: &str,
        name: &str,
    ) -> Option<std::sync::Arc<dyn crate::function::Function>> {
        if ns.is_empty()
            && let Some(table) = self.resolved_functions
            && let Some(function) = table.ast_functions.get(name)
        {
            return function.0.clone();
        }
        self.context.get_function(ns, name)
    }

    fn arena_function(
        &self,
        id: crate::engine::arena::StringId,
        store: &DataStore,
    ) -> Option<ResolvedFunction<'_>> {
        if let Some(table) = self.resolved_functions {
            table
                .get_with_reporting(id)
                .map(|(f, reporting)| ResolvedFunction::Borrowed(f, reporting))
        } else {
            let name = store.resolve_ast_string(id);
            if name == CALL_NODE_NAME {
                return None;
            }
            self.context
                .get_function("", name)
                .map(|function| ResolvedFunction::owned(name, function))
        }
    }

    pub(crate) fn arena_function_capabilities(
        &self,
        id: crate::engine::arena::StringId,
        store: &DataStore,
    ) -> Option<crate::function::FnCaps> {
        if let Some(table) = self.resolved_functions {
            table
                .capabilities
                .get(*table.slots.get(&id)?)
                .copied()
                .flatten()
        } else {
            self.context
                .function_capabilities("", store.resolve_ast_string(id))
        }
    }

    pub fn current_sheet(&self) -> &'a str {
        self.current_sheet
    }

    pub(crate) fn current_cell(&self) -> Option<crate::CellRef> {
        self.current_cell
    }

    pub fn local_env(&self) -> &LocalEnv {
        &self.local_env
    }

    pub(crate) fn with_current_cell(&self, cell: crate::CellRef) -> Self {
        Self {
            context: self.context,
            diagnostics: self.diagnostics,
            resolved_functions: self.resolved_functions,
            arena_cells: self.arena_cells,
            current_sheet: self.current_sheet,
            current_cell: Some(cell),
            local_env: self.local_env.clone(),
            call_omissions: smallvec::SmallVec::new(),
            call_callables: smallvec::SmallVec::new(),
            allow_missing_trailing_args: false,
            reference_row_delta: self.reference_row_delta,
            reference_col_delta: self.reference_col_delta,
            defined_name_depth: self.defined_name_depth,
            eval_depth: Cell::new(self.eval_depth.get()),
            call_depth: Cell::new(self.call_depth.get()),
            depth_limited: self.depth_limited,
            disable_ast_planner: self.disable_ast_planner,
            parameter_bindings: self.parameter_bindings,
            call_checkpoint: Default::default(),
        }
    }

    pub fn with_local_env(&self, env: LocalEnv) -> Self {
        Self {
            context: self.context,
            diagnostics: self.diagnostics,
            resolved_functions: self.resolved_functions,
            arena_cells: self.arena_cells,
            current_sheet: self.current_sheet,
            current_cell: self.current_cell,
            local_env: env,
            call_omissions: smallvec::SmallVec::new(),
            call_callables: smallvec::SmallVec::new(),
            allow_missing_trailing_args: false,
            reference_row_delta: self.reference_row_delta,
            reference_col_delta: self.reference_col_delta,
            defined_name_depth: self.defined_name_depth,
            eval_depth: Cell::new(self.eval_depth.get()),
            call_depth: Cell::new(self.call_depth.get()),
            depth_limited: true,
            disable_ast_planner: self.disable_ast_planner,
            parameter_bindings: self.parameter_bindings,
            call_checkpoint: Default::default(),
        }
    }

    /// Whether the member has other literals than the template of its family.
    pub(crate) fn has_own_literals(&self) -> bool {
        self.parameter_bindings
            .is_some_and(|bindings| !bindings.literal_slots_by_node.is_empty())
    }

    /// This interpreter without the run's indexed calls.
    #[cfg(debug_assertions)]
    pub(crate) fn without_indexed_calls(&self) -> Self {
        match self.parameter_bindings {
            Some(bindings) => self.with_parameter_bindings(InterpreterParameterBindings {
                indexed_calls: None,
                ..bindings
            }),
            None => self.with_local_env(self.local_env.clone()),
        }
    }

    pub(crate) fn with_parameter_bindings(
        &self,
        bindings: InterpreterParameterBindings<'a>,
    ) -> Self {
        Self {
            context: self.context,
            diagnostics: self.diagnostics,
            resolved_functions: self.resolved_functions,
            arena_cells: self.arena_cells,
            current_sheet: self.current_sheet,
            current_cell: self.current_cell,
            local_env: self.local_env.clone(),
            call_omissions: smallvec::SmallVec::new(),
            call_callables: smallvec::SmallVec::new(),
            allow_missing_trailing_args: false,
            reference_row_delta: self.reference_row_delta,
            reference_col_delta: self.reference_col_delta,
            defined_name_depth: self.defined_name_depth,
            eval_depth: Cell::new(self.eval_depth.get()),
            call_depth: Cell::new(self.call_depth.get()),
            depth_limited: self.depth_limited,
            disable_ast_planner: self.disable_ast_planner,
            parameter_bindings: Some(bindings),
            call_checkpoint: Default::default(),
        }
    }

    /// Opens one operator level. `#NUM!` when a defined name's body or a
    /// local scope would nest deeper than [`MAX_NESTED_EVAL_DEPTH`].
    #[inline]
    fn enter_frame(&self) -> Result<EvalFrame<'_>, ExcelError> {
        let depth = self.eval_depth.get().saturating_add(1);
        if self.depth_limited && depth > MAX_NESTED_EVAL_DEPTH {
            return Err(nesting_limit_error());
        }
        self.eval_depth.set(depth);
        Ok(EvalFrame {
            depth: &self.eval_depth,
            calls: None,
        })
    }

    /// Opens one function or LAMBDA call level, which is also bounded by
    /// [`MAX_NESTED_CALL_DEPTH`].
    #[inline]
    fn enter_call_frame(&self) -> Result<EvalFrame<'_>, ExcelError> {
        let depth = self.eval_depth.get().saturating_add(1);
        let calls = self.call_depth.get().saturating_add(1);
        if self.depth_limited && (depth > MAX_NESTED_EVAL_DEPTH || calls > MAX_NESTED_CALL_DEPTH) {
            return Err(nesting_limit_error());
        }
        self.eval_depth.set(depth);
        self.call_depth.set(calls);
        Ok(EvalFrame {
            depth: &self.eval_depth,
            calls: Some(&self.call_depth),
        })
    }

    /// The level an arena node opens; a leaf opens none: it evaluates nothing
    /// below itself.
    #[inline]
    fn enter_arena_frame<R>(
        &self,
        node: &AstNodeData<R>,
    ) -> Result<Option<EvalFrame<'_>>, ExcelError> {
        match node {
            AstNodeData::Literal(_) | AstNodeData::Omitted | AstNodeData::Reference { .. } => {
                Ok(None)
            }
            AstNodeData::Function { .. } => self.enter_call_frame().map(Some),
            _ => self.enter_frame().map(Some),
        }
    }

    /// The level an AST node opens; a leaf opens none.
    #[inline]
    fn enter_tree_frame(&self, node: &ASTNode) -> Result<Option<EvalFrame<'_>>, ExcelError> {
        match &node.node_type {
            ASTNodeType::Literal(_) | ASTNodeType::Omitted | ASTNodeType::Reference { .. } => {
                Ok(None)
            }
            ASTNodeType::Function { .. } | ASTNodeType::Call { .. } => {
                self.enter_call_frame().map(Some)
            }
            _ => self.enter_frame().map(Some),
        }
    }

    /// How far this interpreter's offset may move a relative reference. The
    /// offset inside a defined name's body is the position of the cell using
    /// the name; anywhere else it is a shared formula's placement.
    #[inline]
    fn shift_bounds(&self) -> ShiftBounds {
        if self.defined_name_depth > 0 {
            ShiftBounds::GRID
        } else {
            ShiftBounds::PLACEMENT
        }
    }

    #[inline]
    fn shift_row(&self, row: u32, is_absolute: bool) -> Result<u32, ExcelError> {
        let max_row = self.shift_bounds().max_row;
        shift_axis_within(row, self.reference_row_delta, is_absolute, max_row)
    }

    #[inline]
    fn shift_col(&self, col: u32, is_absolute: bool) -> Result<u32, ExcelError> {
        let max_col = self.shift_bounds().max_col;
        shift_axis_within(col, self.reference_col_delta, is_absolute, max_col)
    }

    fn effective_reference<'r>(
        &self,
        reference: &'r ReferenceType,
    ) -> Result<Cow<'r, ReferenceType>, ExcelError> {
        if self.reference_row_delta == 0 && self.reference_col_delta == 0 {
            return Ok(Cow::Borrowed(reference));
        }

        Ok(Cow::Owned(relocate_reference_for_offset(
            reference,
            self.reference_row_delta,
            self.reference_col_delta,
            self.shift_bounds(),
        )?))
    }

    fn resolve_local_reference(
        &self,
        reference: &ReferenceType,
    ) -> Option<crate::traits::CalcValue<'a>> {
        if self.local_env.is_empty() {
            return None;
        }
        let name = match reference {
            ReferenceType::NamedRange(name) => name,
            _ => return None,
        };
        match self.local_env.lookup(name)? {
            LocalBinding::Value(v) => Some(crate::traits::CalcValue::Scalar(v)),
            LocalBinding::ValueWithReference { value, .. } => {
                Some(crate::traits::CalcValue::Scalar(value))
            }
            LocalBinding::Callable(c) => Some(crate::traits::CalcValue::Callable(c)),
        }
    }

    fn resolve_local_callable(&self, name: &str) -> Option<Arc<dyn crate::traits::CustomCallable>> {
        if self.local_env.is_empty() {
            return None;
        }
        match self.local_env.lookup(name)? {
            LocalBinding::Callable(c) => Some(c),
            LocalBinding::Value(_) | LocalBinding::ValueWithReference { .. } => None,
        }
    }

    fn for_defined_name(&self, sheet: Option<&'a str>, relative: bool) -> Result<Self, ExcelError> {
        const MAX_DEFINED_NAME_DEPTH: u8 = 32;
        if self.defined_name_depth >= MAX_DEFINED_NAME_DEPTH {
            return Err(ExcelError::new(ExcelErrorKind::Num)
                .with_message("Defined name recursion limit exceeded"));
        }
        let mut scoped = Self::new(self.context, sheet.unwrap_or(self.current_sheet));
        scoped.current_cell = self.current_cell;
        scoped.resolved_functions = self.resolved_functions;
        scoped.defined_name_depth = self.defined_name_depth + 1;
        // The body runs on the caller's stack, below everything the caller
        // already has open.
        scoped.eval_depth = Cell::new(self.eval_depth.get());
        scoped.call_depth = Cell::new(self.call_depth.get());
        scoped.depth_limited = true;
        if relative && let Some(cell) = self.current_cell {
            scoped.reference_row_delta = i64::from(cell.coord.row());
            scoped.reference_col_delta = i64::from(cell.coord.col());
        }
        scoped.disable_ast_planner = true;
        Ok(scoped)
    }

    pub(crate) fn evaluate_contextual_name(
        &self,
        name: &str,
    ) -> Option<Result<crate::traits::CalcValue<'a>, ExcelError>> {
        if self.has_local_name(name) {
            return None;
        }
        let (ast, sheet, relative) = self
            .context
            .contextual_formula_name(name, self.current_sheet)?;
        if !relative {
            return None;
        }
        Some(
            self.for_defined_name(sheet, relative)
                .and_then(|scoped| scoped.evaluate_ast(ast)),
        )
    }

    fn defined_name_reference(&self, name: &str) -> Option<Result<ReferenceType, ExcelError>> {
        if self.has_local_name(name) {
            return None;
        }
        let (ast, sheet, relative) = self
            .context
            .contextual_formula_name(name, self.current_sheet)?;
        match &ast.node_type {
            ASTNodeType::Reference {
                reference: ReferenceType::Cell { .. } | ReferenceType::Range { .. },
                ..
            } => {}
            ASTNodeType::Function { name, .. }
                if self.ast_function_capabilities(name).is_some_and(|caps| {
                    caps.contains(crate::function::FnCaps::RETURNS_REFERENCE)
                }) => {}
            _ => return None,
        }
        let scoped = match self.for_defined_name(sheet, relative) {
            Ok(scoped) => scoped,
            Err(error) => return Some(Err(error)),
        };
        scoped.try_evaluate_ast_as_reference(ast).map(|result| {
            result.map(|mut reference| {
                if let ReferenceType::Cell { sheet, .. } | ReferenceType::Range { sheet, .. } =
                    &mut reference
                    && sheet.is_none()
                {
                    *sheet = Some(scoped.current_sheet.to_owned());
                }
                reference
            })
        })
    }

    fn invoke_defined_lambda<'b>(
        &self,
        name: &str,
        args: impl IntoIterator<Item = ArgumentHandle<'b, 'a>>,
    ) -> Option<Result<crate::traits::CalcValue<'a>, ExcelError>>
    where
        'a: 'b,
    {
        if self.has_local_name(name) {
            return None;
        }
        let (ast, sheet, relative) = self
            .context
            .contextual_formula_name(name, self.current_sheet)?;
        if !relative || !is_lambda_formula(ast) {
            return None;
        }
        Some((|| {
            let mut scoped = self.for_defined_name(sheet, relative)?;
            let crate::traits::CalcValue::Callable(callable) = scoped.evaluate_ast(ast)? else {
                return Err(ExcelError::new(ExcelErrorKind::Value));
            };
            let CallArguments {
                values,
                references,
                callables,
                ..
            } = self.evaluate_call_arguments(args)?;
            scoped.call_callables = callables;
            self.callable_checkpoint()?;
            self.function_call(name, || {
                callable.invoke_with_references(&scoped, &values, &references)
            })
        })())
    }

    pub(crate) fn has_local_name(&self, name: &str) -> bool {
        self.local_env.contains_name(name)
    }

    pub fn resolve_local_name(&self, name: &str) -> Option<LocalBinding> {
        self.local_env.lookup(name)
    }

    /// The spreadsheet reference a LET/LAMBDA local was bound to, when it was
    /// bound to a reference expression rather than a computed value.
    pub(crate) fn resolve_local_bound_reference(&self, name: &str) -> Option<ReferenceType> {
        if self.local_env.is_empty() {
            return None;
        }
        match self.local_env.lookup(name)? {
            LocalBinding::ValueWithReference { reference, .. } => Some(reference),
            LocalBinding::Value(_) | LocalBinding::Callable(_) => None,
        }
    }

    pub fn resolve_range_view<'c>(
        &'c self,
        reference: &ReferenceType,
        current_sheet: &str,
    ) -> Result<crate::engine::range_view::RangeView<'c>, ExcelError> {
        self.context
            .resolve_range_view_at(reference, current_sheet, self.current_cell)
            .map(|view| view.with_cell_budget(self.context.materialized_array_cells()))
    }

    pub(crate) fn three_dimensional_areas(
        &self,
        reference: &ReferenceType,
    ) -> Result<Vec<ReferenceType>, ExcelError> {
        self.arena_cells
            .ok_or_else(|| ExcelError::new(ExcelErrorKind::Ref))?
            .three_dimensional_areas(reference)
    }

    fn single_reference_area(
        areas: Result<Vec<ReferenceType>, ExcelError>,
    ) -> Result<ReferenceType, ExcelError> {
        let mut areas = areas?;
        if areas.len() != 1 {
            return Err(ExcelError::new_value());
        }
        Ok(areas.remove(0))
    }

    /// Variadic reducers already stream every argument as its own range.
    /// Pass each area as a separate range so errors, blanks, text and
    /// repeated cells follow the same rules as ordinary references.
    fn with_reduction_areas<'h>(
        &self,
        args: &[ArgumentHandle<'h, 'a>],
        evaluate: impl FnOnce(
            &[ArgumentHandle<'_, 'a>],
        ) -> Result<crate::traits::CalcValue<'a>, ExcelError>,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let mut replacements = Vec::new();
        for (index, arg) in args.iter().enumerate() {
            if let Some(areas) = arg.reduction_areas() {
                let nodes: Vec<_> = areas?
                    .into_iter()
                    .map(|reference| {
                        // Areas have already been rebased. Mark every axis absolute
                        // so a compressed formula's offset isn't applied twice.
                        let reference = match reference {
                            ReferenceType::Cell {
                                sheet, row, col, ..
                            } => ReferenceType::Range {
                                sheet,
                                start_row: Some(row),
                                start_col: Some(col),
                                end_row: Some(row),
                                end_col: Some(col),
                                start_row_abs: true,
                                start_col_abs: true,
                                end_row_abs: true,
                                end_col_abs: true,
                            },
                            ReferenceType::Range {
                                sheet,
                                start_row,
                                start_col,
                                end_row,
                                end_col,
                                ..
                            } => ReferenceType::Range {
                                sheet,
                                start_row,
                                start_col,
                                end_row,
                                end_col,
                                start_row_abs: true,
                                start_col_abs: true,
                                end_row_abs: true,
                                end_col_abs: true,
                            },
                            other => other,
                        };
                        ASTNode::new(
                            ASTNodeType::Reference {
                                original: String::new(),
                                reference,
                            },
                            None,
                        )
                    })
                    .collect();
                replacements.push((index, nodes));
            }
        }
        if replacements.is_empty() {
            return evaluate(args);
        }
        let mut expanded = Vec::with_capacity(args.len());
        let mut replacements = replacements.iter().peekable();
        for (index, arg) in args.iter().enumerate() {
            if replacements.peek().is_some_and(|(idx, _)| *idx == index) {
                let (_, nodes) = replacements.next().expect("peeked replacement");
                expanded.extend(nodes.iter().map(|node| ArgumentHandle::new(node, self)));
            } else {
                expanded.push(arg.duplicate());
            }
        }
        evaluate(&expanded)
    }

    fn dispatch_reference_aware(
        &self,
        fun: &ResolvedFunction<'_>,
        args: &[ArgumentHandle<'_, 'a>],
        ctx: &dyn crate::traits::FunctionContext<'a>,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        // Range argument preparation opens a view and records a value
        // read. These builtins need only the fixed written bounds (cells,
        // finite ranges, whole rows like `1:12`, and whole columns like
        // `A:C`). Their one Any argument requires no coercion. Keep normal
        // dispatch for non-whole open ranges, arrays, computed arguments,
        // and provider overrides.
        if fun.is_sealed_builtin()
            && matches!(fun.name(), "ROWS" | "COLUMNS")
            && let [arg] = args
            && arg.is_static_reference()
        {
            return fun
                .eval(args, ctx)
                .map(|result| fun.apply_format_propagation(result));
        }
        if fun.is_sealed_builtin()
            && matches!(
                fun.name(),
                "SUM"
                    | "AVERAGE"
                    | "AVERAGEA"
                    | "COUNT"
                    | "COUNTA"
                    | "MIN"
                    | "MAX"
                    | "MINA"
                    | "MAXA"
                    | "PRODUCT"
                    | "STDEV"
                    | "STDEV.S"
                    | "STDEVP"
                    | "STDEV.P"
                    | "STDEVA"
                    | "STDEVPA"
                    | "VAR"
                    | "VAR.S"
                    | "VARP"
                    | "VAR.P"
                    | "VARA"
                    | "VARPA"
                    | "MEDIAN"
                    | "SUMSQ"
                    | "GEOMEAN"
                    | "HARMEAN"
            )
        {
            self.with_reduction_areas(args, |args| fun.dispatch(args, ctx))
        } else {
            fun.dispatch(args, ctx)
        }
        .map(crate::numeric_cmp::canonicalize_zero_result)
    }

    /// Evaluate an AST node in a reference context and return a ReferenceType.
    /// This is used for range combinators (e.g., ":"), by-ref argument flows,
    /// and spill planning. Functions that can return references must set
    /// `FnCaps::RETURNS_REFERENCE` and override `eval_reference`.
    pub fn evaluate_ast_as_reference(&self, node: &ASTNode) -> Result<ReferenceType, ExcelError> {
        let _root = crate::external_callbacks::root(self.current_cell);
        if let Some(error) = crate::external_callbacks::pending() {
            return Err(error);
        }

        let _frame = self.enter_tree_frame(node)?;
        match &node.node_type {
            ASTNodeType::Reference { reference, .. } => {
                self.reference_for_current_offset(reference)
            }
            ASTNodeType::Function { name, args } => {
                if let Some(fun) = self.ast_function(name) {
                    // Build handles; allow function to decide reference semantics
                    let handles: smallvec::SmallVec<[ArgumentHandle; 4]> =
                        args.iter().map(|n| ArgumentHandle::new(n, self)).collect();
                    let fctx = DefaultFunctionContext::new_with_sheet(
                        self.context,
                        self.current_cell,
                        self.current_sheet,
                    );
                    let _origin = self.reference_diagnostic_scope();
                    if let Some(res) = self.diagnostic_dispatch(
                        name,
                        &*fun,
                        fun.reports_known_limitations(),
                        || fun.eval_reference(&handles, &fctx),
                        crate::operation_diagnostics::is_unimplemented_reference,
                    ) {
                        res
                    } else {
                        Err(ExcelError::new(ExcelErrorKind::Ref)
                            .with_message("Function does not return a reference"))
                    }
                } else {
                    self.unknown_function(name);
                    Err(ExcelError::new(ExcelErrorKind::Name)
                        .with_message(format!("Unknown function: {name}")))
                }
            }
            ASTNodeType::BinaryOp {
                op: BinaryOperator::Intersection | BinaryOperator::Union,
                ..
            } => Self::single_reference_area(
                ArgumentHandle::new(node, self)
                    .operator_areas()
                    .expect("reference operator"),
            ),
            ASTNodeType::BinaryOp { op, left, right } if *op == BinaryOperator::Range => {
                let lref = self.evaluate_ast_as_reference(left)?;
                let rref = self.evaluate_ast_as_reference(right)?;
                self.combine_range_operands(lref, rref)
            }
            ASTNodeType::UnaryOp { op, expr } if *op == UnaryOperator::Spill => {
                self.ast_spill_reference(expr)
            }
            ASTNodeType::Array(_)
            | ASTNodeType::UnaryOp { .. }
            | ASTNodeType::BinaryOp { .. }
            | ASTNodeType::Call { .. }
            | ASTNodeType::Literal(_)
            | ASTNodeType::Omitted => Err(ExcelError::new(ExcelErrorKind::Ref)
                .with_message("Expression cannot be used as a reference")),
        }
    }

    pub(crate) fn try_evaluate_ast_as_reference(
        &self,
        node: &ASTNode,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        if matches!(node.node_type, ASTNodeType::Call { .. }) {
            return None;
        }
        let ASTNodeType::Function { name, args } = &node.node_type else {
            return Some(self.evaluate_ast_as_reference(node));
        };
        let _frame = match self.enter_call_frame() {
            Ok(frame) => frame,
            Err(error) => return Some(Err(error)),
        };
        let fun = match self.ast_function(name) {
            Some(fun) => fun,
            None => {
                self.unknown_function(name);
                return Some(Err(ExcelError::new(ExcelErrorKind::Name)
                    .with_message(format!("Unknown function: {name}"))));
            }
        };
        let handles: smallvec::SmallVec<[ArgumentHandle; 4]> = args
            .iter()
            .map(|arg| ArgumentHandle::new(arg, self))
            .collect();
        let fctx = DefaultFunctionContext::new_with_sheet(
            self.context,
            self.current_cell,
            self.current_sheet,
        );
        let _origin = self.reference_diagnostic_scope();
        self.diagnostic_dispatch(
            name,
            &*fun,
            fun.reports_known_limitations(),
            || fun.eval_reference(&handles, &fctx),
            crate::operation_diagnostics::is_unimplemented_reference,
        )
    }

    pub(crate) fn evaluate_arena_ast_as_reference(
        &self,
        node_id: AstNodeId,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<ReferenceType, ExcelError> {
        let _root = crate::external_callbacks::root(self.current_cell);
        if let Some(error) = crate::external_callbacks::pending() {
            return Err(error);
        }

        let node = data_store.get_node(node_id).ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Value).with_message("Missing AST node")
        })?;

        let _frame = self.enter_arena_frame(node)?;
        match node {
            AstNodeData::Reference { ref_type, .. } => {
                let ref_type = data_store.compact_ref(*ref_type);
                let reference =
                    data_store.reconstruct_reference_type_for_eval(ref_type, sheet_registry);
                self.reference_for_current_offset(&reference)
            }
            AstNodeData::Function { name_id, .. } => {
                let fun = self.arena_function(*name_id, data_store).ok_or_else(|| {
                    let name = data_store.resolve_ast_string(*name_id);
                    if name == CALL_NODE_NAME {
                        ExcelError::new(ExcelErrorKind::Ref)
                            .with_message("Expression cannot be used as a reference")
                    } else {
                        self.unknown_function(name);
                        ExcelError::new(ExcelErrorKind::Name)
                            .with_message(format!("Unknown function: {name}"))
                    }
                })?;

                let args = data_store.get_args(node_id).ok_or_else(|| {
                    ExcelError::new(ExcelErrorKind::Value).with_message("Missing function args")
                })?;

                let handles: smallvec::SmallVec<[ArgumentHandle; 4]> = args
                    .iter()
                    .copied()
                    .map(|arg_id| {
                        ArgumentHandle::new_arena(arg_id, self, data_store, sheet_registry)
                    })
                    .collect();

                let fctx = DefaultFunctionContext::new_with_sheet(
                    self.context,
                    self.current_cell,
                    self.current_sheet,
                );

                let _origin = self.reference_diagnostic_scope();
                self.diagnostic_dispatch(
                    data_store.resolve_ast_string(*name_id),
                    &*fun,
                    fun.reports_known_limitations(),
                    || fun.eval_reference(&handles, &fctx),
                    crate::operation_diagnostics::is_unimplemented_reference,
                )
                .ok_or_else(|| {
                    ExcelError::new(ExcelErrorKind::Ref)
                        .with_message("Function does not return a reference")
                })?
            }
            AstNodeData::BinaryOp {
                operator,
                left_id,
                right_id,
            } => {
                let op = *operator;
                if matches!(op, BinaryOperator::Intersection | BinaryOperator::Union) {
                    return Self::single_reference_area(
                        ArgumentHandle::new_arena(node_id, self, data_store, sheet_registry)
                            .operator_areas()
                            .expect("reference operator"),
                    );
                }
                if op != BinaryOperator::Range {
                    return Err(ExcelError::new(ExcelErrorKind::Ref)
                        .with_message("Expression cannot be used as a reference"));
                }
                let lref =
                    self.evaluate_arena_ast_as_reference(*left_id, data_store, sheet_registry)?;
                let rref =
                    self.evaluate_arena_ast_as_reference(*right_id, data_store, sheet_registry)?;
                self.combine_range_operands(lref, rref)
            }
            AstNodeData::UnaryOp { operator, expr_id } if *operator == UnaryOperator::Spill => {
                self.arena_spill_reference(*expr_id, data_store, sheet_registry)
            }
            _ => Err(ExcelError::new(ExcelErrorKind::Ref)
                .with_message("Expression cannot be used as a reference")),
        }
    }

    /// Keep the value semantics of eval_binary without evaluating either
    /// endpoint again. The outer operator consumes its usual evaluation frame.
    pub(crate) fn binding_range(
        &self,
        endpoints: impl FnOnce() -> Result<(ReferenceType, ReferenceType), ExcelError>,
    ) -> Result<BindingReference, ExcelError> {
        let _root = crate::external_callbacks::root(self.current_cell);
        if let Some(error) = crate::external_callbacks::pending() {
            return Err(error);
        }
        let _frame = self.enter_frame()?;
        let (left, right) = endpoints()?;
        Ok(match self.combine_range_operands(left, right) {
            Ok(reference) => BindingReference::Reference(reference),
            Err(error) => BindingReference::ErrorValue(error),
        })
    }

    /// The bounding range of `a:b`. A defined name as an endpoint stands for
    /// the cell or range it refers to (`Start:End`, `Start:B9`), and an
    /// endpoint without a sheet is on the formula's sheet.
    fn combine_range_operands(
        &self,
        a: ReferenceType,
        b: ReferenceType,
    ) -> Result<ReferenceType, ExcelError> {
        let resolve = |r: ReferenceType| match &r {
            ReferenceType::NamedRange(name) if !self.has_local_name(name) => self
                .context
                .named_reference(name, self.current_sheet)
                .unwrap_or(r),
            _ => r,
        };
        let (mut a, mut b) = (resolve(a), resolve(b));
        fn sheet_of(r: &mut ReferenceType) -> Option<&mut Option<String>> {
            match r {
                ReferenceType::Cell { sheet, .. } | ReferenceType::Range { sheet, .. } => {
                    Some(sheet)
                }
                _ => None,
            }
        }
        let current = self.current_sheet.to_string();
        if let (Some(sa), Some(sb)) = (sheet_of(&mut a), sheet_of(&mut b))
            && sa.is_some() != sb.is_some()
        {
            sa.get_or_insert_with(|| current.clone());
            sb.get_or_insert(current);
        }
        crate::reference::combine_references(&a, &b)
    }

    /// The anchor a spill operand names: a single-cell reference or a name,
    /// including a LET/LAMBDA local bound to one. Anything else is `#REF!`.
    fn spill_anchor_operand(&self, reference: &ReferenceType) -> Result<ReferenceType, ExcelError> {
        let anchor = match reference {
            ReferenceType::NamedRange(name) if self.resolve_local_name(name).is_some() => self
                .resolve_local_bound_reference(name)
                .ok_or_else(spill_operand_error)?,
            _ => self
                .reference_for_current_offset(reference)
                .map_err(|_| spill_operand_error())?,
        };
        match anchor {
            ReferenceType::Cell { .. } | ReferenceType::NamedRange(_) => Ok(anchor),
            _ => Err(spill_operand_error()),
        }
    }

    /// Resolve a spill reference (`A1#`, `ANCHORARRAY(A1)`) whose operand is
    /// the written `reference`, to the anchor's current spill rectangle.
    pub(crate) fn resolve_spill_reference(
        &self,
        reference: &ReferenceType,
    ) -> Result<ReferenceType, ExcelError> {
        let anchor = self.spill_anchor_operand(reference)?;
        self.context
            .resolve_spill_reference(&anchor, self.current_sheet)
    }

    /// The `#` operator on an AST operand: only a written reference qualifies.
    pub(crate) fn ast_spill_reference(
        &self,
        operand: &ASTNode,
    ) -> Result<ReferenceType, ExcelError> {
        match &operand.node_type {
            ASTNodeType::Reference { reference, .. } => self.resolve_spill_reference(reference),
            _ => Err(spill_operand_error()),
        }
    }

    /// The `#` operator on an arena operand: only a written reference qualifies.
    pub(crate) fn arena_spill_reference(
        &self,
        operand: AstNodeId,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<ReferenceType, ExcelError> {
        match data_store.get_node(operand) {
            Some(AstNodeData::Reference { ref_type, .. }) => {
                let ref_type = data_store.compact_ref(*ref_type);
                let reference =
                    data_store.reconstruct_reference_type_for_eval(ref_type, sheet_registry);
                self.resolve_spill_reference(&reference)
            }
            _ => Err(spill_operand_error()),
        }
    }

    pub(crate) fn try_evaluate_arena_ast_as_reference(
        &self,
        node_id: AstNodeId,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        let node = match data_store.get_node(node_id) {
            Some(node) => node,
            None => {
                return Some(Err(
                    ExcelError::new(ExcelErrorKind::Value).with_message("Missing AST node")
                ));
            }
        };
        let AstNodeData::Function { name_id, .. } = node else {
            return Some(self.evaluate_arena_ast_as_reference(node_id, data_store, sheet_registry));
        };
        let _frame = match self.enter_call_frame() {
            Ok(frame) => frame,
            Err(error) => return Some(Err(error)),
        };
        let fun = match self.arena_function(*name_id, data_store) {
            Some(fun) => fun,
            None => {
                let name = data_store.resolve_ast_string(*name_id);
                if name == CALL_NODE_NAME {
                    return None;
                }
                self.unknown_function(name);
                return Some(Err(ExcelError::new(ExcelErrorKind::Name)
                    .with_message(format!("Unknown function: {name}"))));
            }
        };
        let args = match data_store.get_args(node_id) {
            Some(args) => args,
            None => {
                return Some(Err(
                    ExcelError::new(ExcelErrorKind::Value).with_message("Missing function args")
                ));
            }
        };
        let handles: smallvec::SmallVec<[ArgumentHandle; 4]> = args
            .iter()
            .copied()
            .map(|arg_id| ArgumentHandle::new_arena(arg_id, self, data_store, sheet_registry))
            .collect();
        let fctx = DefaultFunctionContext::new_with_sheet(
            self.context,
            self.current_cell,
            self.current_sheet,
        );
        let _origin = self.reference_diagnostic_scope();
        self.diagnostic_dispatch(
            data_store.resolve_ast_string(*name_id),
            &*fun,
            fun.reports_known_limitations(),
            || fun.eval_reference(&handles, &fctx),
            crate::operation_diagnostics::is_unimplemented_reference,
        )
    }

    /* ===================  public  =================== */
    pub fn evaluate_ast(&self, node: &ASTNode) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let _root = crate::external_callbacks::root(self.current_cell);
        if let Some(error) = crate::external_callbacks::pending() {
            return Err(error);
        }

        let result = self.evaluate_ast_root(node);
        crate::external_callbacks::pending().map_or(result, Err)
    }

    fn evaluate_ast_root(
        &self,
        node: &ASTNode,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if !node.is_parenthesized() {
            match &node.node_type {
                ASTNodeType::BinaryOp {
                    op: op @ (BinaryOperator::Add | BinaryOperator::Subtract),
                    left,
                    right,
                } => {
                    let _frame = self.enter_frame()?;
                    let left_calc = self.evaluate_ast_uncached(left)?;
                    let right_calc = self.evaluate_ast_uncached(right);
                    return self.apply_binary_op_calc_with_snap(*op, left_calc, right_calc, true);
                }
                ASTNodeType::Function { name, args } => {
                    if let Some(fun) = self.ast_function(name)
                        && fun.is_builtin_sum()
                    {
                        let _frame = self.enter_call_frame()?;
                        let handles: smallvec::SmallVec<[ArgumentHandle; 4]> =
                            args.iter().map(|n| ArgumentHandle::new(n, self)).collect();
                        let fctx = DefaultFunctionContext::new_with_sheet(
                            self.context,
                            self.current_cell,
                            self.current_sheet,
                        );
                        return self.diagnostic_dispatch(
                            name,
                            &*fun,
                            fun.reports_known_limitations(),
                            || {
                                self.with_reduction_areas(&handles, |args| {
                                    crate::builtins::math::aggregate::eval_sum_snapped(args, &fctx)
                                })
                            },
                            crate::operation_diagnostics::is_unimplemented,
                        );
                    }
                }
                _ => {}
            }
        }
        self.evaluate_ast_uncached(node)
    }

    pub(crate) fn evaluate_ast_with_offset(
        &self,
        node: &ASTNode,
        row_delta: i64,
        col_delta: i64,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let offset = Self {
            context: self.context,
            diagnostics: self.diagnostics,
            resolved_functions: self.resolved_functions,
            arena_cells: self.arena_cells,
            current_sheet: self.current_sheet,
            current_cell: self.current_cell,
            local_env: self.local_env.clone(),
            call_omissions: smallvec::SmallVec::new(),
            call_callables: smallvec::SmallVec::new(),
            allow_missing_trailing_args: false,
            reference_row_delta: row_delta,
            reference_col_delta: col_delta,
            defined_name_depth: self.defined_name_depth,
            eval_depth: Cell::new(self.eval_depth.get()),
            call_depth: Cell::new(self.call_depth.get()),
            depth_limited: self.depth_limited,
            disable_ast_planner: true,
            parameter_bindings: self.parameter_bindings,
            call_checkpoint: Default::default(),
        };
        offset.evaluate_ast(node)
    }

    pub(crate) fn reference_for_current_offset(
        &self,
        reference: &ReferenceType,
    ) -> Result<ReferenceType, ExcelError> {
        if let ReferenceType::NamedRange(name) = reference
            && let Some(resolved) = self.defined_name_reference(name)
        {
            return resolved;
        }
        self.effective_reference(reference)
            .map(|reference| reference.into_owned())
    }

    /// Evaluate a formula given as a template plus offset (a compressed
    /// family member, or a formula on its own cell at offset zero).
    pub(crate) fn evaluate_formula_view(
        &self,
        view: crate::engine::graph::FormulaView,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if view.row_delta == 0 && view.col_delta == 0 {
            self.evaluate_arena_ast_root(view.template, data_store, sheet_registry)
        } else {
            self.evaluate_arena_ast_root_with_offset(
                view.template,
                view.row_delta,
                view.col_delta,
                data_store,
                sheet_registry,
            )
        }
    }

    pub(crate) fn evaluate_arena_ast_root_with_offset(
        &self,
        node_id: AstNodeId,
        row_delta: i64,
        col_delta: i64,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let offset = Self {
            context: self.context,
            diagnostics: self.diagnostics,
            resolved_functions: self.resolved_functions,
            arena_cells: self.arena_cells,
            current_sheet: self.current_sheet,
            current_cell: self.current_cell,
            local_env: self.local_env.clone(),
            call_omissions: smallvec::SmallVec::new(),
            call_callables: smallvec::SmallVec::new(),
            allow_missing_trailing_args: false,
            reference_row_delta: row_delta,
            reference_col_delta: col_delta,
            defined_name_depth: self.defined_name_depth,
            eval_depth: Cell::new(self.eval_depth.get()),
            call_depth: Cell::new(self.call_depth.get()),
            depth_limited: self.depth_limited,
            disable_ast_planner: true,
            parameter_bindings: self.parameter_bindings,
            call_checkpoint: Default::default(),
        };
        offset.evaluate_arena_ast_root(node_id, data_store, sheet_registry)
    }

    pub(crate) fn evaluate_arena_ast_with_offset(
        &self,
        node_id: AstNodeId,
        row_delta: i64,
        col_delta: i64,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let offset = Self {
            context: self.context,
            diagnostics: self.diagnostics,
            resolved_functions: self.resolved_functions,
            arena_cells: self.arena_cells,
            current_sheet: self.current_sheet,
            current_cell: self.current_cell,
            local_env: self.local_env.clone(),
            call_omissions: smallvec::SmallVec::new(),
            call_callables: smallvec::SmallVec::new(),
            allow_missing_trailing_args: false,
            reference_row_delta: row_delta,
            reference_col_delta: col_delta,
            defined_name_depth: self.defined_name_depth,
            eval_depth: Cell::new(self.eval_depth.get()),
            call_depth: Cell::new(self.call_depth.get()),
            depth_limited: self.depth_limited,
            disable_ast_planner: true,
            parameter_bindings: self.parameter_bindings,
            call_checkpoint: Default::default(),
        };
        offset.evaluate_arena_ast(node_id, data_store, sheet_registry)
    }

    #[inline]
    fn annotated(
        value: LiteralValue,
        format: Option<crate::format::FormatId>,
    ) -> crate::traits::CalcValue<'a> {
        match format {
            Some(format) => crate::traits::CalcValue::AnnotatedScalar(value, format),
            None => crate::traits::CalcValue::Scalar(value),
        }
    }

    fn annotate_cell_value(
        &self,
        sheet: Option<&str>,
        row: u32,
        col: u32,
        value: LiteralValue,
    ) -> crate::traits::CalcValue<'a> {
        match self
            .context
            .resolve_cell_format(sheet, row, col, self.current_sheet)
        {
            Some(format) => crate::traits::CalcValue::AnnotatedScalar(value, format),
            None => crate::traits::CalcValue::Scalar(value),
        }
    }

    fn binary_format(
        &self,
        op: char,
        left: Option<crate::format::FormatId>,
        right: Option<crate::format::FormatId>,
    ) -> Option<crate::format::FormatId> {
        use formualizer_common::numfmt::FormatClass;
        let class =
            |id: Option<crate::format::FormatId>| id.and_then(|id| self.context.format_class(id));
        let left = class(left);
        let right = class(right);
        let is_plain = |class: &Option<FormatClass>| {
            matches!(
                class,
                None | Some(FormatClass::General | FormatClass::Number { .. })
            )
        };
        // This table is intentionally closed. LibreOffice measurement establishes
        // Date+Time and Date+Percent; unlisted pairs (including Date+Date,
        // Duration+Date, Date+Currency, DateTime+Time, and Date+Text) drop the
        // annotation rather than guessing a display class.
        match (op, left.as_ref(), right.as_ref()) {
            ('+', Some(FormatClass::Date), Some(FormatClass::Time))
            | ('+', Some(FormatClass::Time), Some(FormatClass::Date)) => {
                Some(crate::format::FormatId::DATETIME)
            }
            ('+', Some(FormatClass::Date), Some(FormatClass::Percent { .. }))
            | ('+', Some(FormatClass::Percent { .. }), Some(FormatClass::Date)) => {
                Some(crate::format::FormatId::DATE)
            }
            ('+' | '-', Some(FormatClass::Date), r) if is_plain(&r.cloned()) => {
                Some(crate::format::FormatId::DATE)
            }
            ('+', l, Some(FormatClass::Date)) if is_plain(&l.cloned()) => {
                Some(crate::format::FormatId::DATE)
            }
            ('+' | '-', Some(FormatClass::Time), r) if is_plain(&r.cloned()) => {
                Some(crate::format::FormatId::TIME)
            }
            ('+', l, Some(FormatClass::Time)) if is_plain(&l.cloned()) => {
                Some(crate::format::FormatId::TIME)
            }
            ('+' | '-', Some(FormatClass::DateTime), r) if is_plain(&r.cloned()) => {
                Some(crate::format::FormatId::DATETIME)
            }
            ('+', l, Some(FormatClass::DateTime)) if is_plain(&l.cloned()) => {
                Some(crate::format::FormatId::DATETIME)
            }
            ('+' | '-', Some(FormatClass::Duration), r) if is_plain(&r.cloned()) => {
                Some(crate::format::FormatId::DURATION)
            }
            ('+', l, Some(FormatClass::Duration)) if is_plain(&l.cloned()) => {
                Some(crate::format::FormatId::DURATION)
            }
            _ => None,
        }
    }

    fn annotate_numeric_result(
        &self,
        value: LiteralValue,
        format: Option<crate::format::FormatId>,
    ) -> crate::traits::CalcValue<'a> {
        match (value, format) {
            (value @ LiteralValue::Number(_), Some(format)) => {
                crate::traits::CalcValue::AnnotatedScalar(value, format)
            }
            (value, _) => crate::traits::CalcValue::Scalar(value),
        }
    }

    /// A unary operator other than `@` on an evaluated operand (shared by
    /// the AST walk and the elementwise lift).
    pub(crate) fn apply_unary_op(
        &self,
        op: UnaryOperator,
        expr: crate::traits::CalcValue<'a>,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if let crate::traits::CalcValue::Range(ref rv) = expr {
            let dims = rv.dims();
            if dims == (1, 1) {
                return self
                    .eval_unary_scalar(op, rv.get_cell(0, 0))
                    .map(crate::traits::CalcValue::Scalar);
            }
            if rv.has_uniform_tail() {
                if let Some(error) = crate::engine::resource_ledger::materialized_cells_exceed(
                    dims.0,
                    dims.1,
                    self.context.materialized_array_cells(),
                ) {
                    return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
                }
                let active = rv.active_dims();
                let view = crate::engine::range_view::build_tailed_range_view(
                    dims,
                    active,
                    self.context.date_system(),
                    self.context.cancellation_token(),
                    self.context.materialized_array_cells(),
                    self.context.materialized_array_text_bytes(),
                    |pos| {
                        let cell = match pos {
                            crate::engine::range_view::TailPos::Core(r, c) => rv.get_cell(r, c),
                            crate::engine::range_view::TailPos::Right(r) => rv.right_tail_cell(r),
                            crate::engine::range_view::TailPos::Bottom(c) => rv.bottom_tail_cell(c),
                            crate::engine::range_view::TailPos::Corner => rv.corner_tail_cell(),
                        };
                        Ok(self
                            .eval_unary_scalar(op, cell)
                            .unwrap_or_else(LiteralValue::Error))
                    },
                )?;
                return Ok(crate::traits::CalcValue::Range(view));
            }
        }
        let v = expr.into_literal();
        match v {
            LiteralValue::Array(arr) => self
                .map_array(arr, |cell| self.eval_unary_scalar(op, cell))
                .map(crate::traits::CalcValue::Scalar),
            other => self
                .eval_unary_scalar(op, other)
                .map(crate::traits::CalcValue::Scalar),
        }
    }

    /// A binary operator other than `:` on `CalcValue` operands, preserving
    /// uniform tails on large sparse/open-ended `RangeView` operands.
    fn apply_binary_op_calc(
        &self,
        op: BinaryOperator,
        left_calc: crate::traits::CalcValue<'a>,
        right_calc: Result<crate::traits::CalcValue<'a>, ExcelError>,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        self.apply_binary_op_calc_with_snap(op, left_calc, right_calc, false)
    }

    fn apply_binary_op_calc_with_snap(
        &self,
        op: BinaryOperator,
        left_calc: crate::traits::CalcValue<'a>,
        right_calc: Result<crate::traits::CalcValue<'a>, ExcelError>,
        snap_to_zero: bool,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        use crate::traits::CalcValue;

        let right_calc = match right_calc {
            Ok(value) => value,
            Err(error) if crate::builtins::logical_ext::is_live_fault(&error) => return Err(error),
            Err(error) => {
                // A scalar left error takes precedence over a failed right
                // expression. Inspect only singleton views, exactly once.
                let left = match left_calc {
                    CalcValue::Scalar(v) | CalcValue::AnnotatedScalar(v, _) => Some(v),
                    CalcValue::Range(view) => view.as_1x1(),
                    CalcValue::Callable(_) => None,
                };
                return match left {
                    Some(value @ LiteralValue::Error(_)) => Ok(CalcValue::Scalar(value)),
                    _ => Err(error),
                };
            }
        };

        // Singleton views scalarize in binary operators even when the value
        // lives in a uniform tail to preserve error metadata.
        let needs_tail = |value: &CalcValue<'_>| matches!(value, CalcValue::Range(rv) if rv.has_uniform_tail() && rv.dims() != (1, 1));
        if !needs_tail(&left_calc) && !needs_tail(&right_calc) {
            // A text joined to every element of an array is in every result.
            // When that alone is over the array text budget, refuse before
            // either operand is copied into a dense array.
            if op == BinaryOperator::Concat
                && let Some(error) = self.repeated_concat_text_exceeds(&left_calc, &right_calc)
            {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error)));
            }
            let left_format = left_calc.format_id();
            let left = left_calc.into_literal();
            let right_format = right_calc.format_id();
            let right = right_calc.into_literal();
            return self.apply_binary_op_with_snap(
                op,
                left,
                left_format,
                right,
                right_format,
                snap_to_zero,
            );
        }

        let is_comparison = matches!(
            op,
            BinaryOperator::Equal
                | BinaryOperator::NotEqual
                | BinaryOperator::Greater
                | BinaryOperator::Less
                | BinaryOperator::GreaterEqual
                | BinaryOperator::LessEqual
        );

        let left_op = crate::engine::range_view::TailedOperand::from_calc_value(left_calc);
        let right_op = crate::engine::range_view::TailedOperand::from_calc_value(right_calc);

        if is_comparison {
            if let crate::engine::range_view::TailedOperand::Scalar(LiteralValue::Error(e)) =
                &left_op
            {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    e.clone(),
                )));
            }
            if let crate::engine::range_view::TailedOperand::Scalar(LiteralValue::Error(e)) =
                &right_op
            {
                return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                    e.clone(),
                )));
            }
        }

        // An operand with no rows or columns (an open range whose used rows
        // end before it starts) has no value at any position: it pads to
        // `#N/A`, as it does between two arrays that have no tail. A single
        // value (a cell, or a one-cell range) still broadcasts over it and
        // reads it as a blank, as it does when written as a cell reference.
        let has_no_cells = |(rows, cols): (usize, usize)| rows == 0 || cols == 0;
        let single = |op: &crate::engine::range_view::TailedOperand<'_>| {
            matches!(op, crate::engine::range_view::TailedOperand::Scalar(_))
        };
        let target = match broadcast_shape(&[left_op.dims(), right_op.dims()]) {
            Ok(s)
                if single(&left_op)
                    || single(&right_op)
                    || (!has_no_cells(left_op.dims()) && !has_no_cells(right_op.dims())) =>
            {
                s
            }
            _ => return self.padded_binary(op, &left_op, &right_op, snap_to_zero),
        };
        if let Some(e) = crate::engine::resource_ledger::materialized_cells_exceed(
            target.0,
            target.1,
            self.context.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }

        let active =
            crate::engine::range_view::combined_active_dims(target, &[&left_op, &right_op]);
        let eval_pair = |lv: LiteralValue, rv: LiteralValue| -> Result<LiteralValue, ExcelError> {
            match self.eval_binary_scalar_with_snap(op, lv, rv, snap_to_zero) {
                Ok(v) => Ok(v),
                Err(e) => Ok(LiteralValue::Error(e)),
            }
        };

        let view = crate::engine::range_view::build_tailed_range_view(
            target,
            active,
            self.context.date_system(),
            self.context.cancellation_token(),
            self.context.materialized_array_cells(),
            self.context.materialized_array_text_bytes(),
            |pos| match pos {
                crate::engine::range_view::TailPos::Core(r, c) => {
                    eval_pair(left_op.get_core(r, c), right_op.get_core(r, c))
                }
                crate::engine::range_view::TailPos::Right(r) => {
                    eval_pair(left_op.get_right_tail(r), right_op.get_right_tail(r))
                }
                crate::engine::range_view::TailPos::Bottom(c) => {
                    eval_pair(left_op.get_bottom_tail(c), right_op.get_bottom_tail(c))
                }
                crate::engine::range_view::TailPos::Corner => {
                    eval_pair(left_op.get_corner_tail(), right_op.get_corner_tail())
                }
            },
        )?;
        Ok(crate::traits::CalcValue::Range(view))
    }

    /// Operands of different sizes: Excel sizes the result to the larger
    /// extent on each axis, repeats a single row or column, and gives `#N/A`
    /// where an operand has no value, as `combine_arrays` does. An empty
    /// operand has no value anywhere. The result keeps uniform tails, so a
    /// short operand next to an open-ended range is not materialized.
    fn padded_binary(
        &self,
        op: BinaryOperator,
        left: &crate::engine::range_view::TailedOperand<'_>,
        right: &crate::engine::range_view::TailedOperand<'_>,
        snap_to_zero: bool,
    ) -> Result<crate::traits::CalcValue<'static>, ExcelError> {
        use crate::engine::range_view::{TailPos, TailedOperand};
        let target = crate::broadcast::padded_shape(&[left.dims(), right.dims()]);
        if let Some(e) = crate::engine::resource_ledger::materialized_cells_exceed(
            target.0,
            target.1,
            self.context.materialized_array_cells(),
        ) {
            return Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e)));
        }
        let active = crate::engine::range_view::padded_active_dims(target, &[left, right]);
        // `None` is a position past an operand's extent.
        let value_at = |operand: &TailedOperand<'_>, pos: TailPos| match pos {
            TailPos::Core(r, c) => operand.get_padded_core(r, c),
            TailPos::Right(r) => operand.get_padded_right_tail(r, active.1),
            TailPos::Bottom(c) => operand.get_padded_bottom_tail(c, active.0),
            TailPos::Corner => operand.get_padded_corner_tail(active),
        };
        let view = crate::engine::range_view::build_tailed_range_view(
            target,
            active,
            self.context.date_system(),
            self.context.cancellation_token(),
            self.context.materialized_array_cells(),
            self.context.materialized_array_text_bytes(),
            |pos| {
                Ok(match (value_at(left, pos), value_at(right, pos)) {
                    (Some(lv), Some(rv)) => self
                        .eval_binary_scalar_with_snap(op, lv, rv, snap_to_zero)
                        .unwrap_or_else(LiteralValue::Error),
                    _ => LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)),
                })
            },
        )?;
        Ok(crate::traits::CalcValue::Range(view))
    }

    fn eval_binary_scalar_with_snap(
        &self,
        op: BinaryOperator,
        left: LiteralValue,
        right: LiteralValue,
        snap_to_zero: bool,
    ) -> Result<LiteralValue, ExcelError> {
        match op {
            BinaryOperator::Equal
            | BinaryOperator::NotEqual
            | BinaryOperator::Greater
            | BinaryOperator::Less
            | BinaryOperator::GreaterEqual
            | BinaryOperator::LessEqual => self.compare(op, left, right),
            BinaryOperator::Add
            | BinaryOperator::Subtract
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Power => {
                let byte = match op {
                    BinaryOperator::Add => b'+',
                    BinaryOperator::Subtract => b'-',
                    BinaryOperator::Multiply => b'*',
                    BinaryOperator::Divide => b'/',
                    BinaryOperator::Power => b'^',
                    _ => unreachable!(),
                };
                let a = crate::coercion::to_arithmetic_number_with_locale(
                    &left,
                    &self.context.locale(),
                    self.context.date_system(),
                );
                let b = crate::coercion::to_arithmetic_number_with_locale(
                    &right,
                    &self.context.locale(),
                    self.context.date_system(),
                );
                match (a, b) {
                    (Ok(a), Ok(b)) => {
                        let out = if snap_to_zero && matches!(byte, b'+' | b'-') {
                            arith_f64_snapped(byte, a, b)
                        } else {
                            arith_f64(byte, a, b)
                        };
                        match out {
                            Ok(n) => Ok(LiteralValue::Number(n)),
                            Err(e) => Ok(LiteralValue::Error(e)),
                        }
                    }
                    (Err(e), _) | (_, Err(e)) => Ok(LiteralValue::Error(e)),
                }
            }
            BinaryOperator::Concat => Ok(concat_scalar(left, right)),
            _ => {
                Err(ExcelError::new(ExcelErrorKind::NImpl)
                    .with_message(format!("Binary op '{op}'")))
            }
        }
    }

    /// A binary operator other than `:` on evaluated operands and their
    /// format annotations (shared by the AST walk and the elementwise lift).
    pub(crate) fn apply_binary_op(
        &self,
        op: BinaryOperator,
        left: LiteralValue,
        left_format: Option<crate::format::FormatId>,
        right: LiteralValue,
        right_format: Option<crate::format::FormatId>,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        self.apply_binary_op_with_snap(op, left, left_format, right, right_format, false)
    }

    pub(crate) fn apply_binary_op_with_snap(
        &self,
        op: BinaryOperator,
        left: LiteralValue,
        left_format: Option<crate::format::FormatId>,
        right: LiteralValue,
        right_format: Option<crate::format::FormatId>,
        snap_to_zero: bool,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if matches!(
            op,
            BinaryOperator::Equal
                | BinaryOperator::NotEqual
                | BinaryOperator::Greater
                | BinaryOperator::Less
                | BinaryOperator::GreaterEqual
                | BinaryOperator::LessEqual
        ) {
            return self
                .compare(op, left, right)
                .map(crate::traits::CalcValue::Scalar);
        }

        match op {
            BinaryOperator::Add | BinaryOperator::Subtract => {
                let byte = if op == BinaryOperator::Add {
                    b'+'
                } else {
                    b'-'
                };
                let value = self.numeric_binary_with_snap(left, right, byte, snap_to_zero)?;
                if left_format.is_none() && right_format.is_none() {
                    // The closed temporal-format algebra cannot produce an
                    // annotation from two unformatted operands. Avoid both its
                    // classification/matching and the numeric annotation pass.
                    Ok(crate::traits::CalcValue::Scalar(value))
                } else {
                    Ok(self.annotate_numeric_result(
                        value,
                        self.binary_format(char::from(byte), left_format, right_format),
                    ))
                }
            }
            BinaryOperator::Multiply => self
                .numeric_binary_with_snap(left, right, b'*', false)
                .map(crate::traits::CalcValue::Scalar),
            BinaryOperator::Divide => self
                .numeric_binary_with_snap(left, right, b'/', false)
                .map(crate::traits::CalcValue::Scalar),
            BinaryOperator::Power => self
                .numeric_binary_with_snap(left, right, b'^', false)
                .map(crate::traits::CalcValue::Scalar),
            BinaryOperator::Concat => self
                .concat_values(left, right)
                .map(crate::traits::CalcValue::Scalar),
            _ => {
                Err(ExcelError::new(ExcelErrorKind::NImpl)
                    .with_message(format!("Binary op '{op}'")))
            }
        }
    }

    /// A comparison discards both operands' formats. Keep scalar point reads
    /// on the recording context so dynamic formulas retain their dependencies.
    fn arena_comparison_operand(
        &self,
        id: AstNodeId,
        ds: &DataStore,
        reg: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        use crate::traits::CalcValue;
        match ds.get_node(id) {
            Some(AstNodeData::Literal(v)) if self.parameter_bindings.is_none() => {
                return Ok(CalcValue::Scalar(ds.retrieve_value(*v)));
            }
            Some(AstNodeData::Reference { ref_type, .. }) if self.local_env.is_empty() => {
                if let CompactRefType::Cell {
                    sheet,
                    row,
                    col,
                    row_abs,
                    col_abs,
                } = ds.compact_ref(*ref_type)
                    && *row > 0
                    && *col > 0
                    && let Some(sheet_id) = match sheet {
                        None => self.current_cell.map(|cell| cell.sheet_id),
                        Some(SheetKey::Id(id)) => Some(*id),
                        _ => None,
                    }
                {
                    let row = shift_axis_for_offset(*row, self.reference_row_delta, *row_abs)?;
                    let col = shift_axis_for_offset(*col, self.reference_col_delta, *col_abs)?;
                    if let Some(value) = self.context.resolve_bound_cell_literal(sheet_id, row, col)
                    {
                        return Ok(CalcValue::Scalar(value));
                    }
                }
            }
            _ => {}
        }
        self.evaluate_arena_ast_inner(id, ds, reg)
    }

    fn arena_comparison(
        &self,
        op: BinaryOperator,
        left: AstNodeId,
        right: AstNodeId,
        ds: &DataStore,
        reg: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        use crate::traits::CalcValue;
        let left = self.arena_comparison_operand(left, ds, reg)?;
        let right = self.arena_comparison_operand(right, ds, reg);
        match (left, right) {
            (CalcValue::Scalar(left), Ok(CalcValue::Scalar(right))) => {
                self.compare(op, left, right).map(CalcValue::Scalar)
            }
            (left, right) => self.apply_binary_op_calc(op, left, right),
        }
    }

    /// Avoid the argument preparation and repeated reference conversion for a
    /// scalar exact MATCH against a worksheet range. Recording and parameterized
    /// evaluations preserve their normal reference and literal resolution.
    fn arena_exact_match(
        &self,
        args: &[AstNodeId],
        ds: &DataStore,
        reg: &SheetRegistry,
    ) -> Option<Result<crate::traits::CalcValue<'a>, ExcelError>> {
        use crate::traits::CalcValue;
        let [needle, table, mode] = args else {
            return None;
        };
        self.arena_cells?;
        if self.parameter_bindings.is_some()
            || !self.local_env.is_empty()
            || !matches!(
                self.arena_literal(ds, *mode)?,
                LiteralValue::Int(0) | LiteralValue::Number(0.0) | LiteralValue::Boolean(false)
            )
        {
            return None;
        }
        let direct_scalar = match ds.get_node(*needle)? {
            AstNodeData::Literal(_) => true,
            AstNodeData::Reference { ref_type, .. } => {
                matches!(ds.compact_ref(*ref_type), CompactRefType::Cell { .. })
            }
            _ => false,
        };
        if !direct_scalar {
            return None;
        }
        let needle = match self.evaluate_arena_ast_inner(*needle, ds, reg) {
            Ok(CalcValue::Scalar(v) | CalcValue::AnnotatedScalar(v, _)) => v,
            Ok(_) => return None,
            Err(error) => return Some(Err(error)),
        };
        if matches!(needle, LiteralValue::Array(_)) {
            return None;
        }
        if matches!(needle, LiteralValue::Error(_)) {
            return Some(Ok(CalcValue::Scalar(needle)));
        }
        let view = match self.resolve_arena_argument_range(*table, ds)? {
            Ok(view) => view
                .with_cancel_token(self.context.cancellation_token())
                .with_cell_budget(self.context.materialized_array_cells()),
            Err(error) => return Some(Ok(CalcValue::Scalar(LiteralValue::Error(error)))),
        };
        let ctx = DefaultFunctionContext::new_with_sheet(
            self.context,
            self.current_cell,
            self.current_sheet,
        );
        Some(
            crate::builtins::lookup::exact_position_in_view(&view, &needle, &ctx)
                .map(CalcValue::Scalar),
        )
    }

    /// Scalar IF reads its condition and selected branch once. Construct the
    /// full argument handles only for an array condition that needs them.
    fn arena_if_value(
        &self,
        args: &[AstNodeId],
        ds: &DataStore,
        reg: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        use crate::builtins::logical::{
            eval_array_if, report_if_selected_function_reference, select_if_value,
        };
        let condition = self.evaluate_arena_ast_inner(args[0], ds, reg)?;
        let ctx = DefaultFunctionContext::new_with_sheet(
            self.context,
            self.current_cell,
            self.current_sheet,
        );
        select_if_value(
            condition,
            args.len(),
            |condition| {
                let handles: smallvec::SmallVec<[ArgumentHandle; 3]> = args
                    .iter()
                    .map(|&id| ArgumentHandle::new_arena(id, self, ds, reg))
                    .collect();
                eval_array_if(&handles, &ctx, condition)
            },
            |index| {
                let id = args[index];
                if let Some(AstNodeData::Reference { ref_type, .. }) = ds.get_node(id)
                    && matches!(ds.compact_ref(*ref_type), CompactRefType::NamedRange(_))
                {
                    let handle = ArgumentHandle::new_arena(id, self, ds, reg);
                    report_if_selected_function_reference(&handle, &ctx);
                }
                self.evaluate_arena_ast_inner(id, ds, reg)
            },
        )
    }

    /// Whether the provider's `IF` is the sealed builtin (the table's answer when the
    /// interpreter has one, else a lookup).
    fn if_is_sealed_builtin(&self) -> bool {
        match self.resolved_functions {
            Some(table) => table.if_is_sealed_builtin,
            None => self.context.get_function("", "IF").is_some_and(|function| {
                crate::function_registry::operation_reporting_contract("", "IF", &function)
                    == ProviderReporting::SealedBuiltin
            }),
        }
    }

    /// `IFS(c1,v1,c2,v2,...)` with an even argument count, as the chain
    /// `IF(c1,v1,IF(c2,v2,...,#N/A))`. A scalar condition walks the chain in a loop, so a
    /// long chain is no deeper than a single `IF`; an array condition selects elementwise
    /// and continues with the rest of the chain for the elements that are FALSE.
    fn arena_ifs_value(
        &self,
        args: &[AstNodeId],
        ds: &DataStore,
        reg: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        use crate::builtins::logical::{select_elementwise, select_if_value};
        let ctx = DefaultFunctionContext::new_with_sheet(
            self.context,
            self.current_cell,
            self.current_sheet,
        );
        let no_match = || {
            Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
                ExcelError::new_na(),
            )))
        };
        let mut pairs = args;
        loop {
            let condition = self.evaluate_arena_ast_inner(pairs[0], ds, reg)?;
            let rest = &pairs[2..];
            let continue_with_rest = std::cell::Cell::new(false);
            let selected = select_if_value(
                condition,
                3,
                |condition| {
                    select_elementwise(
                        &ctx,
                        condition,
                        || self.evaluate_arena_ast_inner(pairs[1], ds, reg),
                        || {
                            if rest.is_empty() {
                                no_match()
                            } else {
                                self.arena_ifs_value(rest, ds, reg)
                            }
                        },
                    )
                },
                |branch| {
                    if branch == 1 {
                        self.evaluate_arena_ast_inner(pairs[1], ds, reg)
                    } else {
                        continue_with_rest.set(true);
                        no_match()
                    }
                },
            )?;
            if !continue_with_rest.get() {
                let format = selected.format_id();
                return Ok(selected.with_format(format));
            }
            if rest.is_empty() {
                return Ok(selected);
            }
            pairs = rest;
        }
    }

    fn builtin_args<'s>(
        &self,
        ds: &'s DataStore,
        id: AstNodeId,
        name: &str,
    ) -> Option<&'s [AstNodeId]> {
        let AstNodeData::Function { name_id, .. } = ds.get_node(id)? else {
            return None;
        };
        (ds.resolve_ast_string(*name_id) == name
            && self.arena_function(*name_id, ds)?.is_sealed_builtin())
        .then(|| ds.get_args(id))
        .flatten()
    }

    fn arena_literal(&self, ds: &DataStore, id: AstNodeId) -> Option<LiteralValue> {
        let AstNodeData::Literal(v) = ds.get_node(id)? else {
            return None;
        };
        Some(ds.retrieve_value(*v))
    }

    /// Resolve only a direct compact range, retaining local/recording fallbacks.
    /// The argument caller attaches its context's cancellation and cell budget.
    pub(crate) fn resolve_arena_argument_range(
        &self,
        node_id: AstNodeId,
        data_store: &DataStore,
    ) -> Option<Result<crate::engine::range_view::RangeView<'a>, ExcelError>> {
        let resolver = self.arena_cells?;
        let cell = self.current_cell?;
        if !self.local_env.is_empty() {
            return None;
        }
        let AstNodeData::Reference { ref_type, .. } = data_store.get_node(node_id)? else {
            return None;
        };
        let reference = data_store.compact_ref(*ref_type);
        if !matches!(reference, CompactRefType::Range { .. }) {
            return None;
        }
        Some(resolver.resolve_arena_range(
            reference,
            cell.sheet_id,
            self.reference_row_delta,
            self.reference_col_delta,
        ))
    }

    pub(crate) fn evaluate_arena_ast(
        &self,
        node_id: AstNodeId,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let _root = crate::external_callbacks::root(self.current_cell);
        if let Some(error) = crate::external_callbacks::pending() {
            return Err(error);
        }

        let result = self.evaluate_arena_ast_inner(node_id, data_store, sheet_registry);
        crate::external_callbacks::pending().map_or(result, Err)
    }

    pub(crate) fn evaluate_arena_ast_root(
        &self,
        node_id: AstNodeId,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let _root = crate::external_callbacks::root(self.current_cell);
        if let Some(error) = crate::external_callbacks::pending() {
            return Err(error);
        }

        let result = self.evaluate_arena_ast_root_inner(node_id, data_store, sheet_registry);
        crate::external_callbacks::pending().map_or(result, Err)
    }

    fn evaluate_arena_ast_root_inner(
        &self,
        node_id: AstNodeId,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if !data_store.ast_is_parenthesized(node_id)
            && let Some(node) = data_store.get_node(node_id)
        {
            match node {
                AstNodeData::BinaryOp {
                    operator: op @ (BinaryOperator::Add | BinaryOperator::Subtract),
                    left_id,
                    right_id,
                } => {
                    let _frame = self.enter_frame()?;
                    let left_calc =
                        self.evaluate_arena_ast_inner(*left_id, data_store, sheet_registry)?;
                    let right_calc =
                        self.evaluate_arena_ast_inner(*right_id, data_store, sheet_registry);
                    return self.apply_binary_op_calc_with_snap(*op, left_calc, right_calc, true);
                }
                AstNodeData::Function { name_id, .. } => {
                    if let Some(fun) = self.arena_function(*name_id, data_store)
                        && fun.is_builtin_sum()
                    {
                        let _frame = self.enter_call_frame()?;
                        let args = data_store.get_args(node_id).ok_or_else(|| {
                            ExcelError::new(ExcelErrorKind::Value)
                                .with_message("Missing function args")
                        })?;
                        let handles: smallvec::SmallVec<[ArgumentHandle; 4]> = args
                            .iter()
                            .copied()
                            .map(|arg_id| {
                                ArgumentHandle::new_arena(arg_id, self, data_store, sheet_registry)
                            })
                            .collect();
                        let fctx = DefaultFunctionContext::new_with_sheet(
                            self.context,
                            self.current_cell,
                            self.current_sheet,
                        );
                        return self.diagnostic_dispatch(
                            data_store.resolve_ast_string(*name_id),
                            &*fun,
                            fun.reports_known_limitations(),
                            || {
                                self.with_reduction_areas(&handles, |args| {
                                    crate::builtins::math::aggregate::eval_sum_snapped(args, &fctx)
                                })
                            },
                            crate::operation_diagnostics::is_unimplemented,
                        );
                    }
                }
                _ => {}
            }
        }
        self.evaluate_arena_ast_inner(node_id, data_store, sheet_registry)
    }

    pub(crate) fn evaluate_arena_ast_inner(
        &self,
        node_id: AstNodeId,
        data_store: &DataStore,
        sheet_registry: &SheetRegistry,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let node = data_store.get_node(node_id).ok_or_else(|| {
            ExcelError::new(ExcelErrorKind::Value).with_message("Missing AST node")
        })?;

        let _frame = self.enter_arena_frame(node)?;
        match node {
            AstNodeData::Literal(vref) => {
                if let Some(bindings) = self.parameter_bindings
                    && let Some(slot_id) = bindings.literal_slots_by_node.get(&node_id)
                    && let Some(value) = bindings.literal_values.get(slot_id.0 as usize)
                {
                    return Ok(crate::traits::CalcValue::Scalar(value.clone()));
                }
                Ok(crate::traits::CalcValue::Scalar(
                    data_store.retrieve_value(*vref),
                ))
            }
            AstNodeData::Omitted => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(0.0))),
            AstNodeData::Reference { ref_type, .. } => {
                let ref_type = data_store.compact_ref(*ref_type);
                if self.local_env.is_empty()
                    && matches!(
                        ref_type,
                        CompactRefType::Range { start_row, start_col, end_row, end_col, .. }
                            if !(*start_row == 0 && *end_row == u32::MAX
                                || *start_col == 0 && *end_col == u32::MAX)
                    )
                    && let (Some(resolver), Some(cell)) = (self.arena_cells, self.current_cell)
                {
                    let view = resolver
                        .resolve_arena_range(
                            ref_type,
                            cell.sheet_id,
                            self.reference_row_delta,
                            self.reference_col_delta,
                        )?
                        .with_cancel_token(self.context.cancellation_token())
                        .with_cell_budget(self.context.materialized_array_cells());
                    return Ok(crate::traits::CalcValue::Range(view));
                }
                if self.local_env.is_empty()
                    && let CompactRefType::Cell {
                        sheet,
                        row,
                        col,
                        row_abs,
                        col_abs,
                    } = ref_type
                    && *row > 0
                    && *col > 0
                {
                    let row = self.shift_row(*row, *row_abs)?;
                    let col = self.shift_col(*col, *col_abs)?;
                    if let (Some(resolver), Some(cell)) = (self.arena_cells, self.current_cell) {
                        let (value, format) =
                            resolver.resolve_arena_cell(*sheet, cell.sheet_id, row, col)?;
                        return Ok(Self::annotated(value, format));
                    }
                    let bound_sheet = match sheet {
                        Some(SheetKey::Id(id)) => Some(*id),
                        None => self.current_cell.map(|cell| cell.sheet_id),
                        Some(SheetKey::Name(_)) => None,
                    };
                    if let Some((value, format)) = bound_sheet.and_then(|id| {
                        self.context
                            .resolve_bound_cell_reference_value(id, row, col)
                    }) {
                        return Ok(Self::annotated(value, format));
                    }
                    let sheet_name = match sheet {
                        Some(SheetKey::Id(id)) => Some(sheet_registry.name(*id)),
                        Some(SheetKey::Name(name_id)) => {
                            Some(data_store.resolve_ast_string(*name_id))
                        }
                        None => None,
                    };
                    let (value, format) = self.context.resolve_cell_reference_value_formatted(
                        sheet_name,
                        row,
                        col,
                        self.current_sheet,
                    )?;
                    Ok(Self::annotated(value, format))
                } else {
                    let reference =
                        data_store.reconstruct_reference_type_for_eval(ref_type, sheet_registry);
                    let reference = self.effective_reference(&reference)?;
                    if let Some(local) = self.resolve_local_reference(&reference) {
                        return Ok(local);
                    }
                    self.eval_reference_to_calc(&reference)
                }
            }
            AstNodeData::UnaryOp { operator, expr_id } => {
                let op = *operator;
                if op == UnaryOperator::Spill {
                    let reference =
                        self.arena_spill_reference(*expr_id, data_store, sheet_registry)?;
                    return self.eval_reference_to_calc(&reference);
                }
                if op == UnaryOperator::ImplicitIntersection {
                    // Prefer reference-aware implicit intersection so we don't depend on
                    // RangeView absolute coordinates (important for lightweight test contexts).
                    // The reference is placed at this cell (a shared family's
                    // arena reference is in its origin frame), as on the
                    // plain-reference path above.
                    if let Some(AstNodeData::Reference { ref_type, .. }) =
                        data_store.get_node(*expr_id)
                    {
                        let reference = data_store.reconstruct_reference_type_for_eval(
                            data_store.compact_ref(*ref_type),
                            sheet_registry,
                        );
                        let v = match self.effective_reference(&reference) {
                            Ok(reference) => {
                                self.implicit_intersection_of_written_reference(&reference)
                            }
                            Err(e) => LiteralValue::Error(e),
                        };
                        return Ok(crate::traits::CalcValue::Scalar(v));
                    }

                    let expr =
                        self.evaluate_arena_ast_inner(*expr_id, data_store, sheet_registry)?;
                    let v = self.eval_implicit_intersection_calc(expr);
                    return Ok(crate::traits::CalcValue::Scalar(v));
                }
                let expr = self.evaluate_arena_ast_inner(*expr_id, data_store, sheet_registry)?;
                self.apply_unary_op(op, expr)
            }
            AstNodeData::BinaryOp {
                operator,
                left_id,
                right_id,
            } => {
                let op = *operator;
                if matches!(op, BinaryOperator::Intersection | BinaryOperator::Union) {
                    let reference =
                        self.evaluate_arena_ast_as_reference(node_id, data_store, sheet_registry)?;
                    return self.eval_reference_to_calc(&reference);
                }
                if op == BinaryOperator::Range {
                    let lref =
                        self.evaluate_arena_ast_as_reference(*left_id, data_store, sheet_registry)?;
                    let rref = self.evaluate_arena_ast_as_reference(
                        *right_id,
                        data_store,
                        sheet_registry,
                    )?;
                    // The combined reference is read like any other: `A1:A1:A1*2`
                    // is A1 times 2, as in Excel.
                    return match self.combine_range_operands(lref, rref) {
                        Ok(reference) => self.eval_reference_to_calc(&reference),
                        Err(e) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(e))),
                    };
                }

                if is_comparison(op) {
                    return self.arena_comparison(
                        op,
                        *left_id,
                        *right_id,
                        data_store,
                        sheet_registry,
                    );
                }

                let left_calc =
                    self.evaluate_arena_ast_inner(*left_id, data_store, sheet_registry)?;
                let right_calc =
                    self.evaluate_arena_ast_inner(*right_id, data_store, sheet_registry);
                self.apply_binary_op_calc(op, left_calc, right_calc)
            }
            AstNodeData::Array { .. } => {
                let (rows, cols, elements) =
                    data_store.get_array_elems(node_id).ok_or_else(|| {
                        ExcelError::new(ExcelErrorKind::Value).with_message("Invalid array")
                    })?;

                let rows_usize = rows as usize;
                let cols_usize = cols as usize;
                let mut out: Vec<Vec<LiteralValue>> = Vec::with_capacity(rows_usize);
                for r in 0..rows_usize {
                    let mut row = Vec::with_capacity(cols_usize);
                    for c in 0..cols_usize {
                        let idx = r * cols_usize + c;
                        if let Some(&elem_id) = elements.get(idx) {
                            row.push(
                                self.evaluate_arena_ast_inner(elem_id, data_store, sheet_registry)?
                                    .into_literal(),
                            );
                        }
                    }
                    out.push(row);
                }

                Ok(crate::traits::CalcValue::Range(
                    crate::engine::range_view::RangeView::from_owned_rows(
                        out,
                        self.context.date_system(),
                    ),
                ))
            }
            AstNodeData::Function { name_id, .. } => {
                if let Some(bindings) = self.parameter_bindings
                    && let Some(values) = bindings.invariant_values
                    && let Some((value, format)) = values.get(&node_id)
                {
                    return Ok(Self::annotated(value.clone(), *format));
                }
                if let Some(calls) = self.parameter_bindings.and_then(|b| b.indexed_calls)
                    && let Some(value) = calls.value(
                        node_id,
                        self,
                        self.reference_row_delta,
                        self.reference_col_delta,
                    )?
                {
                    return Ok(crate::traits::CalcValue::Scalar(value));
                }
                let function = self.arena_function(*name_id, data_store);
                let args = data_store.get_args(node_id).ok_or_else(|| {
                    ExcelError::new(ExcelErrorKind::Value).with_message("Missing function args")
                })?;
                let name = data_store.resolve_ast_string(*name_id);
                if name == XLSX_DATA_TABLE_NODE_NAME {
                    return self.eval_what_if_table(args, |arg| {
                        self.evaluate_arena_ast_as_reference(*arg, data_store, sheet_registry)
                    });
                }
                if name == CALL_NODE_NAME {
                    let (callee, args) = args.split_first().ok_or_else(ExcelError::new_value)?;
                    let callee =
                        self.evaluate_arena_ast_inner(*callee, data_store, sheet_registry)?;
                    return self.eval_callable_expression(
                        callee,
                        args.iter().copied().map(|id| {
                            ArgumentHandle::new_arena(id, self, data_store, sheet_registry)
                        }),
                    );
                }

                if let Some(fun) = function {
                    if name == "IF"
                        && (2..=3).contains(&args.len())
                        && self.diagnostics.is_none()
                        && fun.is_sealed_builtin()
                    {
                        return self
                            .diagnostic_dispatch(
                                name,
                                &*fun,
                                fun.reports_known_limitations(),
                                || self.arena_if_value(args, data_store, sheet_registry),
                                crate::operation_diagnostics::is_unimplemented,
                            )
                            .map(crate::numeric_cmp::canonicalize_zero_result);
                    }
                    // `IFS(c1,v1,...)` is `IF(c1,v1,IF(c2,v2,...,#N/A))`: the same direct
                    // path as `IF`, without a handle per argument.
                    if name == "IFS"
                        && ifs_chain_arity(args.len())
                        && self.diagnostics.is_none()
                        && fun.is_sealed_builtin()
                        && self.if_is_sealed_builtin()
                    {
                        return self
                            .diagnostic_dispatch(
                                name,
                                &*fun,
                                fun.reports_known_limitations(),
                                || self.arena_ifs_value(args, data_store, sheet_registry),
                                crate::operation_diagnostics::is_unimplemented,
                            )
                            .map(crate::numeric_cmp::canonicalize_zero_result);
                    }
                    if matches!(name, "IFERROR" | "IFNA")
                        && args.len() == 2
                        && self.diagnostics.is_none()
                        && fun.is_sealed_builtin()
                    {
                        return self
                            .diagnostic_dispatch(
                                name,
                                &*fun,
                                fun.reports_known_limitations(),
                                || {
                                    use crate::builtins::logical_ext::{ErrorGuard, error_guard};
                                    let ctx = DefaultFunctionContext::new_with_sheet(
                                        self.context,
                                        self.current_cell,
                                        self.current_sheet,
                                    );
                                    let guard = if name == "IFNA" {
                                        ErrorGuard::NaOnly
                                    } else {
                                        ErrorGuard::AnyError
                                    };
                                    error_guard(
                                        self.evaluate_arena_ast_inner(
                                            args[0],
                                            data_store,
                                            sheet_registry,
                                        ),
                                        &mut || {
                                            self.evaluate_arena_ast_inner(
                                                args[1],
                                                data_store,
                                                sheet_registry,
                                            )
                                        },
                                        &ctx,
                                        guard,
                                    )
                                },
                                crate::operation_diagnostics::is_unimplemented,
                            )
                            .map(crate::numeric_cmp::canonicalize_zero_result);
                    }
                    // AND and OR consume every argument once in written order.
                    // Stream those reads through the normal logical reducer so
                    // scalar comparisons need neither a handle vector nor memos.
                    if matches!(name, "AND" | "OR")
                        && !args.is_empty()
                        && self.diagnostics.is_none()
                        && fun.is_sealed_builtin()
                    {
                        return self.diagnostic_dispatch(
                            name,
                            &*fun,
                            fun.reports_known_limitations(),
                            || {
                                let inputs = args.iter().map(|&id| {
                                    if let Some(AstNodeData::BinaryOp {
                                        operator,
                                        left_id,
                                        right_id,
                                    }) = data_store.get_node(id)
                                        && is_comparison(*operator)
                                    {
                                        let value = self.arena_comparison(
                                            *operator,
                                            *left_id,
                                            *right_id,
                                            data_store,
                                            sheet_registry,
                                        )?;
                                        if matches!(
                                            &value,
                                            crate::traits::CalcValue::Scalar(
                                                LiteralValue::Boolean(_) | LiteralValue::Error(_)
                                            )
                                        ) {
                                            return Ok(crate::traits::ResolvedArgument::Value(
                                                value,
                                            ));
                                        }
                                        return ArgumentHandle::new_arena(
                                            id,
                                            self,
                                            data_store,
                                            sheet_registry,
                                        )
                                        .resolve_calc_value(value);
                                    }
                                    ArgumentHandle::new_arena(id, self, data_store, sheet_registry)
                                        .resolve_for_single_use()
                                });
                                let is_or = name == "OR";
                                let mut value = !is_or;
                                let error = crate::builtins::logical::scan_logical_values(
                                    inputs,
                                    if is_or { "OR" } else { "AND" },
                                    |b, _| {
                                        if b == is_or {
                                            value = is_or;
                                        }
                                    },
                                )?;
                                Ok(crate::traits::CalcValue::Scalar(
                                    error.unwrap_or(LiteralValue::Boolean(value)),
                                ))
                            },
                            crate::operation_diagnostics::is_unimplemented,
                        );
                    }
                    if name == "MATCH"
                        && self.diagnostics.is_none()
                        && fun.is_sealed_builtin()
                        && let Some(result) =
                            self.arena_exact_match(args, data_store, sheet_registry)
                    {
                        return result;
                    }
                    if name == "SUMPRODUCT"
                        && fun.is_sealed_builtin()
                        && let Some(value) =
                            self.vector_sumproduct(args, data_store, sheet_registry)
                    {
                        return value
                            .map(crate::traits::CalcValue::Scalar)
                            .map(crate::numeric_cmp::canonicalize_zero_result);
                    }
                    if matches!(name, "SMALL" | "LARGE")
                        && fun.is_sealed_builtin()
                        && let Some(value) =
                            self.filtered_coordinate_rank(name, args, data_store, sheet_registry)
                    {
                        return Ok(crate::numeric_cmp::canonicalize_zero_result(
                            crate::traits::CalcValue::Scalar(value),
                        ));
                    }
                    let handles: smallvec::SmallVec<[ArgumentHandle; 4]> = args
                        .iter()
                        .copied()
                        .map(|arg_id| {
                            ArgumentHandle::new_arena(arg_id, self, data_store, sheet_registry)
                        })
                        .collect();

                    let fctx = DefaultFunctionContext::new_with_sheet(
                        self.context,
                        self.current_cell,
                        self.current_sheet,
                    );

                    return self.diagnostic_dispatch(
                        data_store.resolve_ast_string(*name_id),
                        &*fun,
                        fun.reports_known_limitations(),
                        || self.dispatch_reference_aware(&fun, &handles, &fctx),
                        crate::operation_diagnostics::is_unimplemented,
                    );
                }

                if let Some(callable) = self.resolve_local_callable(name) {
                    return self.invoke_formula_callable(
                        name,
                        callable.as_ref(),
                        args.iter().copied().map(|id| {
                            ArgumentHandle::new_arena(id, self, data_store, sheet_registry)
                        }),
                        true,
                    );
                }
                if let Some(result) = self.invoke_defined_lambda(
                    name,
                    args.iter()
                        .map(|id| ArgumentHandle::new_arena(*id, self, data_store, sheet_registry)),
                ) {
                    return result;
                }

                self.unknown_function(name);
                Err(ExcelError::new(ExcelErrorKind::Name)
                    .with_message(format!("Unknown function: {name}")))
            }
        }
    }

    pub(crate) fn evaluate_ast_uncached(
        &self,
        node: &ASTNode,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if self.disable_ast_planner {
            return self.eval_tree_uncached(node);
        }

        // Plan-aware evaluation: build a plan for this node and execute accordingly.
        // Provide the planner with a lightweight range-dimension probe and function lookup
        // so it can select chunked reduction and arg-parallel strategies where appropriate.
        let current_sheet = self.current_sheet.to_string();
        let range_probe = |reference: &ReferenceType| {
            probe_range_dimensions(self.context, &current_sheet, reference)
        };
        let fn_lookup = |ns: &str, name: &str| self.ast_function_arc(ns, name);

        let mut planner = crate::planner::Planner::new(crate::planner::PlanConfig::default())
            .with_range_probe(&range_probe)
            .with_function_lookup(&fn_lookup);
        let plan = planner.plan(node);
        self.eval_with_plan(node, &plan.root)
    }

    /// `evaluate_ast_uncached` for a body evaluated many times (a LAMBDA called
    /// by `SCAN`, `REDUCE`, `MAP`, ...): the plan is made on the first call and
    /// kept in `plan`. A callable lives within one evaluation, so the range
    /// sizes and functions the plan was made from do not change under it.
    pub(crate) fn evaluate_ast_with_cached_plan(
        &self,
        node: &ASTNode,
        plan: &std::sync::OnceLock<crate::planner::ExecPlan>,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if self.disable_ast_planner {
            return self.eval_tree_uncached(node);
        }
        let plan = plan.get_or_init(|| {
            let current_sheet = self.current_sheet.to_string();
            let range_probe = |reference: &ReferenceType| {
                probe_range_dimensions(self.context, &current_sheet, reference)
            };
            let fn_lookup = |ns: &str, name: &str| self.ast_function_arc(ns, name);
            crate::planner::Planner::new(crate::planner::PlanConfig::default())
                .with_range_probe(&range_probe)
                .with_function_lookup(&fn_lookup)
                .plan(node)
        });
        self.eval_with_plan(node, &plan.root)
    }

    fn eval_tree_uncached(
        &self,
        node: &ASTNode,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let _frame = self.enter_tree_frame(node)?;
        match &node.node_type {
            ASTNodeType::Literal(v) => Ok(crate::traits::CalcValue::Scalar(v.clone())),
            ASTNodeType::Omitted => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(0.0))),
            ASTNodeType::Reference { reference, .. } => self.eval_ast_reference_to_calc(reference),
            ASTNodeType::UnaryOp { op, expr } if *op == UnaryOperator::Spill => {
                self.eval_reference_to_calc(&self.ast_spill_reference(expr)?)
            }
            ASTNodeType::UnaryOp { op, expr } => self.eval_unary(*op, expr),
            ASTNodeType::BinaryOp { op, left, right } => self.eval_binary(*op, left, right),
            ASTNodeType::Function { name, args } => self.eval_function_to_calc(name, args),
            ASTNodeType::Call { callee, args } => self.eval_postfix_call(callee, args),
            ASTNodeType::Array(rows) => self.eval_array_literal_to_calc(rows),
        }
    }

    fn eval_with_plan(
        &self,
        node: &ASTNode,
        plan_node: &crate::planner::PlanNode,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let _frame = self.enter_tree_frame(node)?;
        match &node.node_type {
            ASTNodeType::Literal(v) => Ok(crate::traits::CalcValue::Scalar(v.clone())),
            ASTNodeType::Omitted => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(0.0))),
            ASTNodeType::Reference { reference, .. } => self.eval_ast_reference_to_calc(reference),
            ASTNodeType::UnaryOp { op, expr } if *op == UnaryOperator::Spill => {
                self.eval_reference_to_calc(&self.ast_spill_reference(expr)?)
            }
            ASTNodeType::UnaryOp { op, expr } => {
                // For now, reuse existing unary implementation (which recurses).
                // In a later phase, we can map plan_node.children[0].
                self.eval_unary(*op, expr)
            }
            ASTNodeType::BinaryOp { op, left, right } => self.eval_binary(*op, left, right),
            ASTNodeType::Function { name, args } => {
                let strategy = plan_node.strategy;
                if let Some(fun) = self.ast_function(name) {
                    use crate::function::FnCaps;
                    use crate::planner::ExecStrategy;
                    let caps = crate::external_callbacks::metadata(
                        &*fun,
                        crate::function::FnCaps::empty,
                        || fun.caps(),
                    );

                    // Short-circuit or volatile: always sequential
                    if caps.contains(FnCaps::SHORT_CIRCUIT) || caps.contains(FnCaps::VOLATILE) {
                        return self.eval_function_to_calc(name, args);
                    }

                    // Windowed/chunked strategies are handled by the unified `eval()` path.

                    // Arg-parallel: prewarm subexpressions and then dispatch
                    if matches!(strategy, ExecStrategy::ArgParallel)
                        && caps.contains(FnCaps::PARALLEL_ARGS)
                    {
                        // Sequential prewarm of subexpressions (safe without Sync bounds)
                        for arg in args {
                            match &arg.node_type {
                                ASTNodeType::Reference { reference, .. } => {
                                    if let Ok(reference) = self.effective_reference(reference) {
                                        let _ = self.context.resolve_range_view_at(
                                            &reference,
                                            self.current_sheet,
                                            self.current_cell,
                                        );
                                    }
                                }
                                _ => {
                                    let _ = self.evaluate_ast_uncached(arg);
                                }
                            }
                        }
                        return self.eval_function_to_calc(name, args);
                    }

                    // Default path
                    return self.eval_function_to_calc(name, args);
                }
                self.eval_function_to_calc(name, args)
            }
            ASTNodeType::Call { callee, args } => self.eval_postfix_call(callee, args),
            ASTNodeType::Array(rows) => self.eval_array_literal_to_calc(rows),
        }
    }

    /* ===================  reference  =================== */
    fn eval_ast_reference_to_calc(
        &self,
        reference: &ReferenceType,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if !self.local_env.is_empty() {
            let reference = self.effective_reference(reference)?;
            if let Some(local) = self.resolve_local_reference(&reference) {
                return Ok(local);
            }
            return self.eval_reference_to_calc(&reference);
        }

        if let ReferenceType::Cell {
            sheet,
            row,
            col,
            row_abs,
            col_abs,
        } = reference
        {
            let row = self.shift_row(*row, *row_abs)?;
            let col = self.shift_col(*col, *col_abs)?;
            let (value, format) = self.context.resolve_cell_reference_value_formatted(
                sheet.as_deref(),
                row,
                col,
                self.current_sheet,
            )?;
            return Ok(Self::annotated(value, format));
        }

        let reference = self.effective_reference(reference)?;
        self.eval_reference_to_calc(&reference)
    }

    pub(crate) fn eval_reference_to_calc(
        &self,
        reference: &ReferenceType,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if let ReferenceType::NamedRange(name) = reference
            && let Some(value) = self.evaluate_contextual_name(name)
        {
            return value;
        }
        if let ReferenceType::Cell {
            sheet, row, col, ..
        } = reference
        {
            let value = self.context.resolve_cell_reference_value(
                sheet.as_deref(),
                *row,
                *col,
                self.current_sheet,
            )?;
            return Ok(self.annotate_cell_value(sheet.as_deref(), *row, *col, value));
        }

        let bounded = crate::reference::bounded_whole_axis(
            reference,
            Some(self.context.materialized_array_cells()),
        );
        let reference = bounded.as_ref().unwrap_or(reference);
        let view = self
            .context
            .resolve_range_view_at(reference, self.current_sheet, self.current_cell)?
            .with_cancel_token(self.context.cancellation_token())
            .with_cell_budget(self.context.materialized_array_cells());
        Ok(crate::traits::CalcValue::Range(view))
    }

    fn eval_reference(&self, reference: &ReferenceType) -> Result<LiteralValue, ExcelError> {
        self.eval_reference_to_calc(reference)
            .map(|cv| cv.into_literal())
    }

    /* ===================  unary ops  =================== */
    fn eval_unary(
        &self,
        op: UnaryOperator,
        expr: &ASTNode,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if op == UnaryOperator::ImplicitIntersection {
            if let ASTNodeType::Reference { reference, .. } = &expr.node_type {
                let reference = self.effective_reference(reference)?;
                return Ok(crate::traits::CalcValue::Scalar(
                    self.implicit_intersection_of_written_reference(&reference),
                ));
            }

            let cv = self.evaluate_ast_uncached(expr)?;
            return Ok(crate::traits::CalcValue::Scalar(
                self.eval_implicit_intersection_calc(cv),
            ));
        }

        let cv = self.evaluate_ast_uncached(expr)?;
        self.apply_unary_op(op, cv)
    }

    fn eval_unary_scalar(
        &self,
        op: UnaryOperator,
        v: LiteralValue,
    ) -> Result<LiteralValue, ExcelError> {
        match op {
            // Excel/LibreOffice treat unary `+` as a pass-through (identity) operator,
            // not as a numeric coercion. `=+"2014F"` returns the text "2014F"; only the
            // unary `-` form coerces operands to numbers. The `=+A1` idiom is common in
            // finance models (Lotus 1-2-3 carry-over) and must preserve text labels.
            UnaryOperator::Plus => Ok(v),
            UnaryOperator::Minus => self.apply_number_unary(v, b'-'),
            UnaryOperator::Percent => self.apply_number_unary(v, b'%'),
            _ => {
                Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!("Unary op '{op}'")))
            }
        }
    }

    pub(crate) fn eval_implicit_intersection_calc(
        &self,
        cv: crate::traits::CalcValue<'a>,
    ) -> LiteralValue {
        let (cur_r0, cur_c0) = match self.current_cell {
            Some(cell) => (cell.coord.row() as usize, cell.coord.col() as usize),
            None => (0usize, 0usize),
        };

        match cv {
            crate::traits::CalcValue::Scalar(v)
            | crate::traits::CalcValue::AnnotatedScalar(v, _) => match v {
                LiteralValue::Array(arr) => {
                    if arr.is_empty() || arr.first().map(|r| r.is_empty()).unwrap_or(true) {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    arr[0][0].clone()
                }
                other => other,
            },
            crate::traits::CalcValue::Range(rv) => {
                if rv.is_empty() {
                    return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                }

                // Array results (array literals and many dynamic-array functions) are materialized
                // into an owned RangeView with a temporary backing sheet ("__tmp").
                // For explicit @, interpret these as anchored at the formula cell and select the
                // top-left element.
                if rv.sheet_name() == "__tmp" {
                    return rv.get_cell(0, 0);
                }

                if let Some(v) = rv.as_1x1() {
                    return v;
                }

                let (rows, cols) = rv.dims();
                let sr = rv.start_row();
                let sc = rv.start_col();
                let er = rv.end_row();
                let ec = rv.end_col();

                // Excel-compatible implicit intersection (simplified):
                // - Nx1: pick by row
                // - 1xM: pick by column
                // - NxM: pick by (row,col)
                if cols == 1 {
                    if cur_r0 < sr || cur_r0 > er {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    let rel_r = cur_r0 - sr;
                    return rv.get_cell(rel_r, 0);
                }

                if rows == 1 {
                    if cur_c0 < sc || cur_c0 > ec {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    let rel_c = cur_c0 - sc;
                    return rv.get_cell(0, rel_c);
                }

                if cur_r0 < sr || cur_r0 > er || cur_c0 < sc || cur_c0 > ec {
                    return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                }
                let rel_r = cur_r0 - sr;
                let rel_c = cur_c0 - sc;
                rv.get_cell(rel_r, rel_c)
            }
            crate::traits::CalcValue::Callable(_) => LiteralValue::Error(
                ExcelError::new(ExcelErrorKind::Calc).with_message("LAMBDA value must be invoked"),
            ),
        }
    }

    /// `@` applied to a reference written in the formula. A LET/LAMBDA local
    /// shadows a workbook name of the same spelling, as it does everywhere else:
    /// a local bound to a reference intersects that reference, and any other
    /// local is reduced like a computed value. `SINGLE` gets the same result
    /// through `ArgumentHandle::implicit_intersection`.
    fn implicit_intersection_of_written_reference(
        &self,
        reference: &ReferenceType,
    ) -> LiteralValue {
        let local = match reference {
            ReferenceType::NamedRange(name) => self.local_env.lookup(name),
            _ => None,
        };
        match local {
            // Already placed when it was bound: no offset is applied again.
            Some(LocalBinding::ValueWithReference { reference, .. }) => {
                self.implicit_intersection_from_reference(&reference)
            }
            Some(LocalBinding::Value(value)) => {
                self.eval_implicit_intersection_calc(crate::traits::CalcValue::Scalar(value))
            }
            Some(LocalBinding::Callable(callable)) => {
                self.eval_implicit_intersection_calc(crate::traits::CalcValue::Callable(callable))
            }
            None => self.implicit_intersection_from_reference(reference),
        }
    }

    pub(crate) fn implicit_intersection_from_reference(
        &self,
        reference: &ReferenceType,
    ) -> LiteralValue {
        let (cur_r1, cur_c1) = match self.current_cell {
            Some(cell) => (
                cell.coord.row().saturating_add(1),
                cell.coord.col().saturating_add(1),
            ),
            None => (1u32, 1u32),
        };

        match reference {
            ReferenceType::Cell {
                sheet, row, col, ..
            } => {
                let sheet_name = sheet.as_deref().unwrap_or(self.current_sheet);
                match self
                    .context
                    .resolve_cell_reference(Some(sheet_name), *row, *col)
                {
                    Ok(v) => v,
                    Err(e) => LiteralValue::Error(e),
                }
            }
            ReferenceType::Range {
                sheet,
                start_row,
                start_col,
                end_row,
                end_col,
                ..
            } => {
                let sheet_name = sheet.as_deref().unwrap_or(self.current_sheet);

                // Open-ended references (`A:A`, `21:21`, `A5:A`) intersect by
                // their declared sheet bounds, not by a used-region view: a
                // whole row's intersection with column G is G on that row even
                // when the row's used cells end before G.
                const SHEET_ROWS: u32 = 1_048_576;
                const SHEET_COLS: u32 = 16_384;
                let (sr, sc, er, ec) = (
                    start_row.unwrap_or(1),
                    start_col.unwrap_or(1),
                    end_row.unwrap_or(SHEET_ROWS),
                    end_col.unwrap_or(SHEET_COLS),
                );

                // Normalize bounds (A10:A1 is legal syntax; treat as swapped).
                let (mut sr, mut er) = (sr, er);
                let (mut sc, mut ec) = (sc, ec);
                if sr > er {
                    std::mem::swap(&mut sr, &mut er);
                }
                if sc > ec {
                    std::mem::swap(&mut sc, &mut ec);
                }

                let pick = if sc == ec {
                    // Column vector: intersect by row
                    if cur_r1 < sr || cur_r1 > er {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    (cur_r1, sc)
                } else if sr == er {
                    // Row vector: intersect by column
                    if cur_c1 < sc || cur_c1 > ec {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    (sr, cur_c1)
                } else {
                    // 2D: require both axes
                    if cur_r1 < sr || cur_r1 > er || cur_c1 < sc || cur_c1 > ec {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    (cur_r1, cur_c1)
                };

                match self
                    .context
                    .resolve_cell_reference(Some(sheet_name), pick.0, pick.1)
                {
                    Ok(v) => v,
                    Err(e) => LiteralValue::Error(e),
                }
            }
            // A bounded external range intersects by its declared bounds, like
            // a range on a worksheet; its values come from the source view.
            ReferenceType::External(ext) => {
                let formualizer_parse::parser::ExternalRefKind::Range {
                    start_row: Some(sr),
                    start_col: Some(sc),
                    end_row: Some(er),
                    end_col: Some(ec),
                    ..
                } = ext.kind
                else {
                    return match self.eval_reference_to_calc(reference) {
                        Ok(cv) => self.eval_implicit_intersection_calc(cv),
                        Err(e) => LiteralValue::Error(e),
                    };
                };
                let (sr, er) = (sr.min(er), sr.max(er));
                let (sc, ec) = (sc.min(ec), sc.max(ec));
                let (row, col) = if sc == ec {
                    if cur_r1 < sr || cur_r1 > er {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    (cur_r1, sc)
                } else if sr == er {
                    if cur_c1 < sc || cur_c1 > ec {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    (sr, cur_c1)
                } else {
                    if cur_r1 < sr || cur_r1 > er || cur_c1 < sc || cur_c1 > ec {
                        return LiteralValue::Error(ExcelError::new(ExcelErrorKind::Value));
                    }
                    (cur_r1, cur_c1)
                };
                match self.eval_reference_to_calc(reference) {
                    Ok(crate::traits::CalcValue::Range(rv)) => {
                        rv.get_cell((row - sr) as usize, (col - sc) as usize)
                    }
                    Ok(cv) => self.eval_implicit_intersection_calc(cv),
                    Err(e) => LiteralValue::Error(e),
                }
            }
            // Named ranges / tables: fall back to materializing and intersecting.
            other => {
                let cv = match self.eval_reference_to_calc(other) {
                    Ok(cv) => cv,
                    Err(e) => return LiteralValue::Error(e),
                };
                self.eval_implicit_intersection_calc(cv)
            }
        }
    }

    fn apply_number_unary(&self, v: LiteralValue, op: u8) -> Result<LiteralValue, ExcelError> {
        match crate::coercion::to_arithmetic_number_with_locale(
            &v,
            &self.context.locale(),
            self.context.date_system(),
        ) {
            Ok(n) => match unary_f64(op, n) {
                Ok(n2) => Ok(LiteralValue::Number(n2)),
                Err(e) => Ok(LiteralValue::Error(e)),
            },
            Err(e) => Ok(LiteralValue::Error(e)),
        }
    }

    /* ===================  binary ops  =================== */
    fn eval_binary(
        &self,
        op: BinaryOperator,
        left_node: &ASTNode,
        right_node: &ASTNode,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if matches!(op, BinaryOperator::Intersection | BinaryOperator::Union) {
            let left = ArgumentHandle::new(left_node, self);
            let right = ArgumentHandle::new(right_node, self);
            let reference = Self::single_reference_area(ArgumentHandle::apply_reference_operator(
                op, &left, &right,
            ))?;
            return self.eval_reference_to_calc(&reference);
        }
        if op == BinaryOperator::Range {
            let left_ref = self.evaluate_ast_as_reference(left_node)?;
            let right_ref = self.evaluate_ast_as_reference(right_node)?;
            return match self.combine_range_operands(left_ref, right_ref) {
                Ok(reference) => self.eval_reference_to_calc(&reference),
                Err(error) => Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(error))),
            };
        }
        let left_calc = self.evaluate_ast_uncached(left_node)?;
        let right_calc = self.evaluate_ast_uncached(right_node);
        self.apply_binary_op_calc(op, left_calc, right_calc)
    }

    fn eval_what_if_table<T>(
        &self,
        args: &[T],
        reference: impl Fn(&T) -> Result<ReferenceType, ExcelError>,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        // The final eight arguments on an anchor preserve source attributes
        // for XLSX export. They are constant metadata, never scenario inputs.
        let args = match args.len() {
            3 | 5 => args,
            11 | 13 => &args[..args.len() - 8],
            _ => return Err(ExcelError::new_ref()),
        };
        let header = reference(&args[0]).map_err(|_| ExcelError::new_ref())?;
        let inputs = args[1..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| Ok((reference(&pair[0])?, reference(&pair[1])?)))
            .collect::<Result<smallvec::SmallVec<[_; 2]>, ExcelError>>()
            .map_err(|_| ExcelError::new_ref())?;
        self.context
            .evaluate_what_if_table(self.current_sheet, &header, &inputs)
            .map(crate::traits::CalcValue::Scalar)
    }

    /* ===================  function calls  =================== */
    fn eval_function_to_calc(
        &self,
        name: &str,
        args: &[ASTNode],
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        if name == XLSX_DATA_TABLE_NODE_NAME {
            return self.eval_what_if_table(args, |arg| self.evaluate_ast_as_reference(arg));
        }
        if let Some(fun) = self.ast_function(name) {
            let handles: smallvec::SmallVec<[ArgumentHandle; 4]> =
                args.iter().map(|n| ArgumentHandle::new(n, self)).collect();
            // Use the function's built-in dispatch method with a narrow FunctionContext
            let fctx = DefaultFunctionContext::new_with_sheet(
                self.context,
                self.current_cell,
                self.current_sheet,
            );
            return self.diagnostic_dispatch(
                name,
                &*fun,
                fun.reports_known_limitations(),
                || self.dispatch_reference_aware(&fun, &handles, &fctx),
                crate::operation_diagnostics::is_unimplemented,
            );
        }

        if let Some(callable) = self.resolve_local_callable(name) {
            return self.invoke_formula_callable(
                name,
                callable.as_ref(),
                args.iter().map(|arg| ArgumentHandle::new(arg, self)),
                true,
            );
        }
        if let Some(result) =
            self.invoke_defined_lambda(name, args.iter().map(|arg| ArgumentHandle::new(arg, self)))
        {
            return result;
        }

        self.unknown_function(name);
        // Include the function name in the error message for better debugging
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Error(
            ExcelError::new(ExcelErrorKind::Name).with_message(format!("Unknown function: {name}")),
        )))
    }

    fn eval_postfix_call(
        &self,
        callee: &ASTNode,
        args: &[ASTNode],
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let callee = self.evaluate_ast_uncached(callee)?;
        self.eval_callable_expression(
            callee,
            args.iter().map(|arg| ArgumentHandle::new(arg, self)),
        )
    }

    fn eval_callable_expression<'h>(
        &'h self,
        callee: crate::traits::CalcValue<'a>,
        args: impl Iterator<Item = ArgumentHandle<'h, 'a>>,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        use crate::traits::CalcValue;
        match callee {
            CalcValue::Callable(callable) => {
                self.invoke_formula_callable("LAMBDA", callable.as_ref(), args, false)
            }
            CalcValue::Scalar(LiteralValue::Error(error)) => Err(error),
            _ => Err(call_expression_error()),
        }
    }

    fn invoke_formula_callable<'h>(
        &'h self,
        name: &str,
        callable: &dyn crate::traits::CustomCallable,
        args: impl Iterator<Item = ArgumentHandle<'h, 'a>>,
        allow_missing_trailing_args: bool,
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let CallArguments {
            values,
            references,
            omissions,
            callables,
        } = self.evaluate_call_arguments(args)?;
        let mut scoped = self.with_local_env(self.local_env.clone());
        scoped.call_omissions = omissions;
        scoped.call_callables = callables;
        scoped.allow_missing_trailing_args = allow_missing_trailing_args;
        self.callable_checkpoint()?;
        self.function_call(name, || {
            callable.invoke_with_references(&scoped, &values, &references)
        })
    }

    pub(crate) fn is_call_argument_omitted(&self, index: usize) -> bool {
        self.call_omissions.get(index).copied().unwrap_or(false)
    }

    /// The callable call argument `index` evaluated to (a LAMBDA passed to a
    /// LAMBDA), when it did. Like [`Self::is_call_argument_omitted`], set only
    /// on the interpreter passed across a callable boundary.
    pub(crate) fn call_argument_callable(
        &self,
        index: usize,
    ) -> Option<Arc<dyn crate::traits::CustomCallable>> {
        self.call_callables.get(index).cloned().flatten()
    }

    /// Evaluate the arguments of a LAMBDA call left to right. Each argument
    /// is evaluated once, together with the reference it was written as, and
    /// one that evaluates to a callable is kept as one beside its value.
    fn evaluate_call_arguments<'h>(
        &self,
        args: impl IntoIterator<Item = ArgumentHandle<'h, 'a>>,
    ) -> Result<CallArguments, ExcelError>
    where
        'a: 'h,
    {
        let args = args.into_iter();
        let capacity = args.size_hint().0;
        let mut out = CallArguments {
            values: Vec::with_capacity(capacity),
            references: Vec::with_capacity(capacity),
            omissions: smallvec::SmallVec::with_capacity(capacity),
            callables: smallvec::SmallVec::with_capacity(capacity),
        };
        for arg in args {
            out.omissions.push(arg.is_omitted_slot());
            let (value, reference) = arg.value_and_bound_reference()?;
            out.references.push(reference);
            out.callables.push(match &value {
                crate::traits::CalcValue::Callable(callable) => Some(Arc::clone(callable)),
                _ => None,
            });
            out.values.push(value.into_literal());
        }
        Ok(out)
    }

    pub(crate) fn allows_missing_trailing_args(&self) -> bool {
        self.allow_missing_trailing_args
    }

    pub(crate) fn invoke_callable(
        &self,
        name: &str,
        callable: &dyn crate::traits::CustomCallable,
        args: &[LiteralValue],
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        self.callable_checkpoint()?;
        self.function_call(name, || callable.invoke(self, args))
    }

    /// The stop check before a LAMBDA body runs. A body may cost anything, so
    /// each call is checked, whatever the size of the array that drives it
    /// (`MAP`, `BYROW`, `REDUCE`, ...) and however a callable recurses.
    #[inline]
    fn callable_checkpoint(&self) -> Result<(), ExcelError> {
        self.call_checkpoint
            .check(|| self.context.cancellation_token())
    }

    fn eval_function(&self, name: &str, args: &[ASTNode]) -> Result<LiteralValue, ExcelError> {
        self.eval_function_to_calc(name, args)
            .map(|cv| cv.into_literal())
    }

    pub fn function_context(&self, cell_ref: Option<&CellRef>) -> DefaultFunctionContext<'_> {
        DefaultFunctionContext::new_with_sheet(self.context, cell_ref.cloned(), self.current_sheet)
    }

    /* ===================  array literal  =================== */
    fn eval_array_literal_to_calc(
        &self,
        rows: &[Vec<ASTNode>],
    ) -> Result<crate::traits::CalcValue<'a>, ExcelError> {
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let mut r = Vec::with_capacity(row.len());
            for cell in row {
                r.push(self.evaluate_ast_uncached(cell)?.into_literal());
            }
            out.push(r);
        }
        Ok(crate::traits::CalcValue::Range(
            crate::engine::range_view::RangeView::from_owned_rows(out, self.context.date_system()),
        ))
    }

    fn eval_array_literal(&self, rows: &[Vec<ASTNode>]) -> Result<LiteralValue, ExcelError> {
        self.eval_array_literal_to_calc(rows)
            .map(|cv| cv.into_literal())
    }

    fn numeric_binary(
        &self,
        left: LiteralValue,
        right: LiteralValue,
        op: u8,
    ) -> Result<LiteralValue, ExcelError> {
        self.numeric_binary_with_snap(left, right, op, false)
    }

    /// `+ - * / ^` on two operands: arrays broadcast, each element pair is
    /// coerced to numbers (first error wins, left first) and combined by
    /// [`arith_f64`] (or [`arith_f64_snapped`] for top-level unparenthesized
    /// `+`/`-`).
    fn numeric_binary_with_snap(
        &self,
        left: LiteralValue,
        right: LiteralValue,
        op: u8,
        snap_to_zero: bool,
    ) -> Result<LiteralValue, ExcelError> {
        self.broadcast_apply(left, right, |l, r| {
            let a = crate::coercion::to_arithmetic_number_with_locale(
                &l,
                &self.context.locale(),
                self.context.date_system(),
            );
            let b = crate::coercion::to_arithmetic_number_with_locale(
                &r,
                &self.context.locale(),
                self.context.date_system(),
            );
            match (a, b) {
                (Ok(a), Ok(b)) => {
                    let res = if snap_to_zero && matches!(op, b'+' | b'-') {
                        arith_f64_snapped(op, a, b)
                    } else {
                        arith_f64(op, a, b)
                    };
                    match res {
                        Ok(n) => Ok(LiteralValue::Number(n)),
                        Err(e) => Ok(LiteralValue::Error(e)),
                    }
                }
                (Err(e), _) | (_, Err(e)) => Ok(LiteralValue::Error(e)),
            }
        })
    }

    /// The `&` operator. Like the arithmetic operators it works element by
    /// element over arrays and ranges, and an error operand is the result (the
    /// left one when both are errors) instead of being spelled into the text.
    /// A result longer than a cell can hold is `#VALUE!` ([`concat_scalar`]).
    fn concat_values(
        &self,
        left: LiteralValue,
        right: LiteralValue,
    ) -> Result<LiteralValue, ExcelError> {
        // Scalars (every member of a lifted family) skip the broadcast.
        let cells = match (&left, &right) {
            (LiteralValue::Array(rows), scalar) | (scalar, LiteralValue::Array(rows))
                if !matches!(scalar, LiteralValue::Array(_)) =>
            {
                Some((rows.len() as u64).saturating_mul(rows.first().map_or(0, Vec::len) as u64))
            }
            (LiteralValue::Array(_), LiteralValue::Array(_)) => None,
            _ => return Ok(concat_scalar(left, right)),
        };
        // A scalar joined to every element of an array is in every result:
        // refuse the array before building any of it when that text alone is
        // over the budget (`REPT("x",32767)&SEQUENCE(1000,1000)`).
        if let Some(cells) = cells {
            let scalar = if matches!(left, LiteralValue::Array(_)) {
                &right
            } else {
                &left
            };
            let repeated = match scalar {
                LiteralValue::Text(text) => text.len() as u64,
                _ => 0,
            };
            if let Err(error) = self.array_text_meter().charge_bytes(repeated, cells) {
                return Ok(LiteralValue::Error(error));
            }
        }
        self.broadcast_apply(left, right, |l, r| Ok(concat_scalar(l, r)))
    }

    /// `#NUM!` when `text & array` (either order) repeats a text across so
    /// many cells that the result cannot fit the array text budget, decided
    /// from the operands' sizes alone.
    fn repeated_concat_text_exceeds(
        &self,
        left: &crate::traits::CalcValue<'_>,
        right: &crate::traits::CalcValue<'_>,
    ) -> Option<ExcelError> {
        use crate::traits::CalcValue;
        fn text_len(value: &CalcValue<'_>) -> Option<u64> {
            match value {
                CalcValue::Scalar(LiteralValue::Text(text))
                | CalcValue::AnnotatedScalar(LiteralValue::Text(text), _) => {
                    Some(text.len() as u64)
                }
                _ => None,
            }
        }
        fn cells(value: &CalcValue<'_>) -> Option<u64> {
            let (rows, cols) = match value {
                CalcValue::Range(view) => view.dims(),
                CalcValue::Scalar(LiteralValue::Array(rows))
                | CalcValue::AnnotatedScalar(LiteralValue::Array(rows), _) => {
                    (rows.len(), rows.first().map_or(0, Vec::len))
                }
                _ => return None,
            };
            Some((rows as u64).saturating_mul(cols as u64))
        }
        let (bytes, cells) = match (text_len(left), text_len(right)) {
            (Some(bytes), None) => (bytes, cells(right)?),
            (None, Some(bytes)) => (bytes, cells(left)?),
            _ => return None,
        };
        self.array_text_meter().charge_bytes(bytes, cells).err()
    }

    /// The meter for one array an operator is about to build.
    #[inline]
    fn array_text_meter(&self) -> crate::engine::resource_ledger::ArrayTextMeter {
        crate::engine::resource_ledger::ArrayTextMeter::new(
            self.context.materialized_array_text_bytes(),
        )
    }

    fn map_array<F>(
        &self,
        mut arr: Vec<Vec<LiteralValue>>,
        f: F,
    ) -> Result<LiteralValue, ExcelError>
    where
        F: Fn(LiteralValue) -> Result<LiteralValue, ExcelError> + Copy,
    {
        let mut text = self.array_text_meter();
        for row in &mut arr {
            for cell in row {
                let value = std::mem::replace(cell, LiteralValue::Empty);
                *cell = f(value).unwrap_or_else(LiteralValue::Error);
                if let Err(error) = text.charge(cell) {
                    return Ok(LiteralValue::Error(error));
                }
            }
        }
        Ok(LiteralValue::Array(arr))
    }

    fn combine_arrays<F>(
        &self,
        l: Vec<Vec<LiteralValue>>,
        r: Vec<Vec<LiteralValue>>,
        f: F,
    ) -> Result<LiteralValue, ExcelError>
    where
        F: Fn(LiteralValue, LiteralValue) -> Result<LiteralValue, ExcelError> + Copy,
    {
        // Excel pads operands of different sizes: a single row or column
        // repeats, and positions past an operand's extent are #N/A.
        let l_shape = (l.len(), l.first().map(|r| r.len()).unwrap_or(0));
        let r_shape = (r.len(), r.first().map(|r| r.len()).unwrap_or(0));
        let target = crate::broadcast::padded_shape(&[l_shape, r_shape]);
        // A column and a row broadcast to their product: check it before
        // allocating (the inputs were checked when they were materialised).
        if let Some(e) = crate::engine::resource_ledger::materialized_cells_exceed(
            target.0,
            target.1,
            self.context.materialized_array_cells(),
        ) {
            return Ok(LiteralValue::Error(e));
        }

        let mut text = self.array_text_meter();
        // Equal shapes consume both inputs exactly once. Reuse the left
        // rows for the result and move the right cells directly into the
        // operation. Keep the existing Empty padding for ragged rows.
        if l_shape == target && r_shape == target {
            let mut out = l;
            for (left_row, right_row) in out.iter_mut().zip(r) {
                left_row.resize(target.1, LiteralValue::Empty);
                let mut right_cells = right_row.into_iter();
                for cell in left_row {
                    let left = std::mem::replace(cell, LiteralValue::Empty);
                    let right = right_cells.next().unwrap_or(LiteralValue::Empty);
                    *cell = f(left, right).unwrap_or_else(LiteralValue::Error);
                    if let Err(error) = text.charge(cell) {
                        return Ok(LiteralValue::Error(error));
                    }
                }
            }
            return Ok(LiteralValue::Array(out));
        }

        let mut out = Vec::with_capacity(target.0);
        for i in 0..target.0 {
            let mut row = Vec::with_capacity(target.1);
            for j in 0..target.1 {
                let (Some((li, lj)), Some((ri, rj))) = (
                    crate::broadcast::padded_index((i, j), l_shape),
                    crate::broadcast::padded_index((i, j), r_shape),
                ) else {
                    row.push(LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)));
                    continue;
                };
                let lv = l
                    .get(li)
                    .and_then(|r| r.get(lj))
                    .cloned()
                    .unwrap_or(LiteralValue::Empty);
                let rv = r
                    .get(ri)
                    .and_then(|r| r.get(rj))
                    .cloned()
                    .unwrap_or(LiteralValue::Empty);
                let value = match f(lv, rv) {
                    Ok(v) => v,
                    Err(e) => LiteralValue::Error(e),
                };
                if let Err(error) = text.charge(&value) {
                    return Ok(LiteralValue::Error(error));
                }
                row.push(value);
            }
            out.push(row);
        }
        Ok(LiteralValue::Array(out))
    }

    fn broadcast_apply<F>(
        &self,
        left: LiteralValue,
        right: LiteralValue,
        f: F,
    ) -> Result<LiteralValue, ExcelError>
    where
        F: Fn(LiteralValue, LiteralValue) -> Result<LiteralValue, ExcelError> + Copy,
    {
        use LiteralValue::*;

        // The array already owns every cell and has the output shape for a
        // scalar broadcast. Reuse its rows, including their allocations.
        fn rectangularize(mut rows: Vec<Vec<LiteralValue>>) -> Vec<Vec<LiteralValue>> {
            let width = rows.first().map_or(1, |row| row.len().max(1));
            if rows.is_empty() {
                rows.push(Vec::new());
            }
            for row in &mut rows {
                row.resize(width, LiteralValue::Empty);
            }
            rows
        }

        match (left, right) {
            (Array(l), Array(r)) => self.combine_arrays(l, r, f),
            (Array(arr), v) => self.map_array(rectangularize(arr), |cell| f(cell, v.clone())),
            (v, Array(arr)) => self.map_array(rectangularize(arr), |cell| f(v.clone(), cell)),
            (l, r) => f(l, r),
        }
    }

    /* ---------- coercion helpers ---------- */
    fn coerce_number(&self, v: &LiteralValue) -> Result<f64, ExcelError> {
        coercion::to_number_lenient(v)
    }

    fn coerce_text(&self, v: &LiteralValue) -> String {
        coercion::to_text_invariant(v)
    }

    /* ---------- comparison ---------- */
    fn compare(
        &self,
        op: BinaryOperator,
        left: LiteralValue,
        right: LiteralValue,
    ) -> Result<LiteralValue, ExcelError> {
        use LiteralValue::*;
        if matches!(left, Error(_)) {
            return Ok(left);
        }
        if matches!(right, Error(_)) {
            return Ok(right);
        }

        // arrays: element‑wise with broadcasting
        match (left, right) {
            (Array(l), Array(r)) => self.combine_arrays(l, r, |a, b| self.compare(op, a, b)),
            (Array(arr), v) => self.broadcast_apply(Array(arr), v, |a, b| self.compare(op, a, b)),
            (v, Array(arr)) => self.broadcast_apply(v, Array(arr), |a, b| self.compare(op, a, b)),
            (l, r) => Ok(Boolean(self.compare_scalar(op, &l, &r))),
        }
    }

    /// Compare non-error scalars, borrowing both operands for repeated comparisons.
    fn compare_scalar(&self, op: BinaryOperator, l: &LiteralValue, r: &LiteralValue) -> bool {
        use LiteralValue::*;
        match (l, r) {
            // Same-rank fast paths preserve the ranked comparison below.
            (Number(a), Number(b)) => self.cmp_f64(*a, *b, op),
            (Int(a), Int(b)) => self.cmp_f64(*a as f64, *b as f64, op),
            (Int(a), Number(b)) => self.cmp_f64(*a as f64, *b, op),
            (Number(a), Int(b)) => self.cmp_f64(*a, *b as f64, op),
            (Boolean(a), Boolean(b)) => {
                self.cmp_f64(if *a { 1.0 } else { 0.0 }, if *b { 1.0 } else { 0.0 }, op)
            }
            (Text(a), Text(b)) => self.cmp_text(a, b, op),
            (a, b) => self.cmp_ranked(a, b, op),
        }
    }

    /// Mixed-type relational comparison.
    ///
    /// Excel does not coerce across types in `<`, `<=`, `>`, `>=`, `=`, `<>`.
    /// It applies a pure type rank, identical for all six operators:
    ///
    /// ```text
    /// number  <  text  <  boolean
    /// ```
    ///
    /// Only when both operands share a rank are they compared within the type
    /// (measured in Excel for Mac 16.105.3, en_US). Consequences of the rank: `TRUE=1` is FALSE, `1<TRUE` is TRUE,
    /// `"5"=5` is FALSE (numeric text never coerces), `"5">4` is TRUE,
    /// `"TRUE"=TRUE` is FALSE, and `"Z"<FALSE` is TRUE.
    ///
    /// Errors never reach here: `compare` short-circuits them above.
    fn cmp_ranked(&self, l: &LiteralValue, r: &LiteralValue, op: BinaryOperator) -> bool {
        use LiteralValue::*;

        // A never-written cell is polymorphic rather than ranked: it adopts the
        // other operand's type and behaves as that type's zero value, so
        // `Z1=0`, `Z1=""`, `Z1=FALSE` and `Z1<TRUE` are all TRUE.
        let zero;
        let (l, r) = match (l, r) {
            (Empty, Empty) => return self.cmp_f64(0.0, 0.0, op),
            (Empty, r) => {
                zero = empty_as_zero_of(r);
                (&zero, r)
            }
            (l, Empty) => {
                zero = empty_as_zero_of(l);
                (l, &zero)
            }
            (l, r) => (l, r),
        };

        let (lr, rr) = (excel_type_rank(l), excel_type_rank(r));
        if lr != rr {
            return self.cmp_f64(lr as f64, rr as f64, op);
        }

        match (l, r) {
            (Text(a), Text(b)) => self.cmp_text(a, b, op),
            (Boolean(a), Boolean(b)) => {
                self.cmp_f64(if *a { 1.0 } else { 0.0 }, if *b { 1.0 } else { 0.0 }, op)
            }
            // Same rank, number class: Int/Number and the date/time/duration
            // serial-bearing variants. Text is never parsed here.
            (a, b) => {
                let an = crate::coercion::to_number_strict(a).ok();
                let bn = crate::coercion::to_number_strict(b).ok();
                if let (Some(a), Some(b)) = (an, bn) {
                    self.cmp_f64(a, b, op)
                } else {
                    // Only `Pending` (and any future non-numeric, non-text,
                    // non-boolean variant) lands here; keep the legacy text
                    // fallback so those pairs behave as before.
                    self.cmp_text(
                        &crate::coercion::to_text_invariant(a),
                        &crate::coercion::to_text_invariant(b),
                        op,
                    )
                }
            }
        }
    }

    fn cmp_f64(&self, a: f64, b: f64, op: BinaryOperator) -> bool {
        cmp_f64(a, b, op)
    }
    fn cmp_text(&self, a: &str, b: &str, op: BinaryOperator) -> bool {
        match op {
            BinaryOperator::Equal => crate::text_collation::equal(a, b),
            BinaryOperator::NotEqual => !crate::text_collation::equal(a, b),
            _ => self.cmp_f64(crate::text_collation::compare(a, b) as i32 as f64, 0.0, op),
        }
    }
}

#[inline]
fn is_comparison(op: BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Equal
            | BinaryOperator::NotEqual
            | BinaryOperator::Less
            | BinaryOperator::LessEqual
            | BinaryOperator::Greater
            | BinaryOperator::GreaterEqual
    )
}

/// A numeric comparison operator on two numbers (shared by the walk and
/// the typed lift), using Excel's 15-significant-digit decimal rounding rule.
#[inline]
pub(crate) fn cmp_f64(a: f64, b: f64, op: BinaryOperator) -> bool {
    let ord = crate::numeric_cmp::cmp_f64_excel_15(a, b);
    match op {
        BinaryOperator::Equal => ord.is_eq(),
        BinaryOperator::NotEqual => ord.is_ne(),
        BinaryOperator::Greater => ord.is_gt(),
        BinaryOperator::Less => ord.is_lt(),
        BinaryOperator::GreaterEqual => ord.is_ge(),
        BinaryOperator::LessEqual => ord.is_le(),
        _ => unreachable!(),
    }
}

/// `base ^ exponent` as Excel computes it, before the finite-result check.
/// A negative base with a fractional exponent has a real result only when
/// the exponent is the reciprocal of an odd integer (`(-8)^(1/3)` is -2,
/// `(-32)^0.2` is -2): Excel reads `1/exponent` at 15 significant digits,
/// so `(-8)^0.333333333333333` is -2 but `(-8)^0.3333` is `#NUM!`. The
/// result is then `-(|base|^exponent)`. Any other negative base with a
/// fractional exponent (`(-8)^(2/3)`, `(-8)^(1/2)`) is `#NUM!`. Shared by
/// `^` and `POWER`.
pub(crate) fn excel_pow(base: f64, exponent: f64) -> Result<f64, ExcelError> {
    if base == 0.0 && exponent == 0.0 {
        return Err(ExcelError::new_num());
    }
    if base < 0.0 && exponent.fract() != 0.0 {
        let root = 1.0 / exponent;
        // 15 significant digits, as Excel displays and compares numbers.
        let root = format!("{root:.14e}").parse::<f64>().unwrap_or(f64::NAN);
        let odd = root.is_finite() && root.rem_euclid(2.0) == 1.0;
        if !odd {
            return Err(ExcelError::new_num());
        }
        return Ok(-(-base).powf(exponent));
    }
    Ok(base.powf(exponent))
}

/// `+ - * / ^` on two numbers after coercion: the result, or the error
/// the operator yields (`#DIV/0!`, `#NUM!` for a negative base with a
/// fractional exponent that is not the reciprocal of an odd integer, or a
/// non-finite result). Shared by the walk and the typed lift, so both are
/// bit-identical.
#[inline]
pub(crate) fn arith_f64(op: u8, a: f64, b: f64) -> Result<f64, ExcelError> {
    // Excel arithmetic treats numbers below the normal binary64 range as zero.
    let (a, b) = (flush_subnormal(a), flush_subnormal(b));
    let v = match op {
        b'+' => a + b,
        b'-' => a - b,
        b'*' => a * b,
        b'/' => {
            if b == 0.0 {
                return Err(ExcelError::from_error_string("#DIV/0!"));
            }
            a / b
        }
        b'^' => excel_pow(a, b)?,
        _ => unreachable!("arithmetic operator"),
    };
    crate::coercion::sanitize_numeric(flush_subnormal(v))
}

#[inline]
fn flush_subnormal(value: f64) -> f64 {
    if value.is_subnormal() { 0.0 } else { value }
}

/// Top-level unparenthesized `+` or `-` with Excel's `< 8` ULP cancellation
/// snap-to-zero adjustment. Shared by the AST walk and the typed lift.
#[inline]
pub(crate) fn arith_f64_snapped(op: u8, a: f64, b: f64) -> Result<f64, ExcelError> {
    let raw = arith_f64(op, a, b)?;
    let signed_rhs = match op {
        b'+' => b,
        b'-' => -b,
        _ => return Ok(raw),
    };
    Ok(crate::numeric_cmp::snap_cancellation_to_zero(
        a, signed_rhs, raw,
    ))
}

/// Unary `-` and `%` on a number after coercion (shared by the walk and
/// the typed lift).
#[inline]
pub(crate) fn unary_f64(op: u8, n: f64) -> Result<f64, ExcelError> {
    crate::coercion::sanitize_numeric(match op {
        b'-' => -n,
        b'%' => n / 100.0,
        _ => unreachable!("unary operator"),
    })
}

/// Excel's relational type rank: `number < text < boolean`.
///
/// The number class covers `Int`, `Number` and the serial-bearing temporal
/// variants (`Date`, `DateTime`, `Time`, `Duration`), because on a sheet a date
/// cell *is* a number. `Empty` is deliberately not ranked here — it is
/// polymorphic and must be resolved against the other operand before ranking
/// (see `Interpreter::cmp_ranked`). `Error` never reaches ranking.
/// `left & right` for two single values: an error operand is the result (the
/// left one when both are errors), and text longer than a cell can hold is
/// `#VALUE!`, refused before it is allocated.
#[inline]
fn concat_scalar(left: LiteralValue, right: LiteralValue) -> LiteralValue {
    match (left, right) {
        (LiteralValue::Error(error), _) | (_, LiteralValue::Error(error)) => {
            LiteralValue::Error(error)
        }
        (left, right) => match crate::text_limit::concat(
            &crate::coercion::to_text_invariant(&left),
            &crate::coercion::to_text_invariant(&right),
        ) {
            Ok(text) => LiteralValue::Text(text),
            Err(error) => LiteralValue::Error(error),
        },
    }
}

fn excel_type_rank(v: &LiteralValue) -> u8 {
    match v {
        LiteralValue::Text(_) => 1,
        LiteralValue::Boolean(_) => 2,
        _ => 0,
    }
}

/// The zero value of `other`'s type, used to give a blank operand the type of
/// whatever it is compared against: `0` against a number, `""` against text,
/// `FALSE` against a boolean.
fn empty_as_zero_of(other: &LiteralValue) -> LiteralValue {
    match other {
        LiteralValue::Text(_) => LiteralValue::Text(String::new()),
        LiteralValue::Boolean(_) => LiteralValue::Boolean(false),
        _ => LiteralValue::Number(0.0),
    }
}

/// The last row and column a relative reference may be moved to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ShiftBounds {
    max_row: u32,
    max_col: u32,
}

impl ShiftBounds {
    /// The grid: 1,048,576 rows and 16,384 columns, the largest coordinate
    /// `formualizer_common::Coord` represents. A caller-relative defined name
    /// is rebased by the position of the cell that uses it, which a workbook
    /// file chooses; past the grid the reference is `#REF!` (constructors
    /// downstream assert on such a coordinate).
    const GRID: Self = Self {
        max_row: 1_048_576,
        max_col: 16_384,
    };

    /// The bound placement offsets (a shared formula's members) have always
    /// had: the moved coordinate only has to fit `u32`. A member's reference
    /// past the last row reads as an empty cell, and stays that way.
    const PLACEMENT: Self = Self {
        max_row: u32::MAX,
        max_col: u32::MAX,
    };
}

fn relocate_reference_for_offset(
    reference: &ReferenceType,
    row_delta: i64,
    col_delta: i64,
    bounds: ShiftBounds,
) -> Result<ReferenceType, ExcelError> {
    let row = |value, is_absolute| shift_axis_within(value, row_delta, is_absolute, bounds.max_row);
    let col = |value, is_absolute| shift_axis_within(value, col_delta, is_absolute, bounds.max_col);
    match reference {
        ReferenceType::Cell {
            sheet,
            row: cell_row,
            col: cell_col,
            row_abs,
            col_abs,
        } => Ok(ReferenceType::Cell {
            sheet: sheet.clone(),
            row: row(*cell_row, *row_abs)?,
            col: col(*cell_col, *col_abs)?,
            row_abs: *row_abs,
            col_abs: *col_abs,
        }),
        ReferenceType::Range {
            sheet,
            start_row,
            start_col,
            end_row,
            end_col,
            start_row_abs,
            start_col_abs,
            end_row_abs,
            end_col_abs,
        } => Ok(ReferenceType::Range {
            sheet: sheet.clone(),
            start_row: start_row.map(|v| row(v, *start_row_abs)).transpose()?,
            start_col: start_col.map(|v| col(v, *start_col_abs)).transpose()?,
            end_row: end_row.map(|v| row(v, *end_row_abs)).transpose()?,
            end_col: end_col.map(|v| col(v, *end_col_abs)).transpose()?,
            start_row_abs: *start_row_abs,
            start_col_abs: *start_col_abs,
            end_row_abs: *end_row_abs,
            end_col_abs: *end_col_abs,
        }),
        // Defined names are placement-invariant: a relocated copy of the
        // formula references the same name, resolved at evaluation time.
        ReferenceType::NamedRange(name) => Ok(ReferenceType::NamedRange(name.clone())),
        // The table/column identity is fixed. #This Row is resolved by
        // resolve_range_view_at using the member's actual cell.
        ReferenceType::Table(t) if !t.name.is_empty() => Ok(reference.clone()),
        ReferenceType::Table(_)
        | ReferenceType::Cell3D { .. }
        | ReferenceType::Range3D { .. }
        | ReferenceType::External(_) => Err(unsupported_reference_relocation_error()),
    }
}

/// A relative row or column moved by a placement offset (see
/// [`ShiftBounds::PLACEMENT`]).
pub(crate) fn shift_axis_for_offset(
    value: u32,
    delta: i64,
    is_absolute: bool,
) -> Result<u32, ExcelError> {
    shift_axis_within(value, delta, is_absolute, u32::MAX)
}

/// A relative row or column moved by `delta`: `#REF!` when it leaves
/// `1..=axis_max`. An absolute one does not move.
#[inline]
fn shift_axis_within(
    value: u32,
    delta: i64,
    is_absolute: bool,
    axis_max: u32,
) -> Result<u32, ExcelError> {
    if is_absolute {
        return Ok(value);
    }
    match i64::from(value).checked_add(delta) {
        Some(shifted) if (1..=i64::from(axis_max)).contains(&shifted) => Ok(shifted as u32),
        _ => Err(unsupported_reference_relocation_error()),
    }
}

fn unsupported_reference_relocation_error() -> ExcelError {
    ExcelError::new(ExcelErrorKind::Ref)
        .with_message("Unsupported reference relocation for FormulaPlane span evaluation")
}

#[cfg(test)]
mod reference_shift_tests {
    use super::*;

    fn kind(result: Result<u32, ExcelError>) -> Result<u32, ExcelErrorKind> {
        result.map_err(|error| error.kind)
    }

    const MAX_ROW: u32 = ShiftBounds::GRID.max_row;
    const MAX_COL: u32 = ShiftBounds::GRID.max_col;

    #[test]
    fn a_relative_axis_moves_within_its_bound_and_no_further() {
        assert_eq!(kind(shift_axis_within(1, 0, false, MAX_ROW)), Ok(1));
        assert_eq!(
            kind(shift_axis_within(1_048_575, 1, false, MAX_ROW)),
            Ok(1_048_576)
        );
        assert_eq!(
            kind(shift_axis_within(16_383, 1, false, MAX_COL)),
            Ok(16_384)
        );
        assert_eq!(kind(shift_axis_within(5, -4, false, MAX_ROW)), Ok(1));

        for (value, delta) in [(1_048_576, 1), (1_048_573, 4), (1, -1), (5, -5)] {
            assert_eq!(
                kind(shift_axis_within(value, delta, false, MAX_ROW)),
                Err(ExcelErrorKind::Ref),
                "row {value} by {delta}"
            );
        }
        for (value, delta) in [(16_384, 1), (16_000, 385), (1, -1)] {
            assert_eq!(
                kind(shift_axis_within(value, delta, false, MAX_COL)),
                Err(ExcelErrorKind::Ref),
                "column {value} by {delta}"
            );
        }
        // A column is not a row: 16,385 is a valid row and no column.
        assert_eq!(
            kind(shift_axis_within(16_384, 1, false, MAX_ROW)),
            Ok(16_385)
        );
    }

    #[test]
    fn extreme_offsets_are_ref_not_overflow() {
        for delta in [i64::MAX, i64::MIN, i64::from(u32::MAX)] {
            for max in [MAX_ROW, MAX_COL, u32::MAX] {
                assert_eq!(
                    kind(shift_axis_within(u32::MAX, delta, false, max)),
                    Err(ExcelErrorKind::Ref)
                );
            }
            assert_eq!(
                kind(shift_axis_for_offset(u32::MAX, delta, false)),
                Err(ExcelErrorKind::Ref)
            );
        }
    }

    #[test]
    fn an_absolute_axis_does_not_move() {
        assert_eq!(
            kind(shift_axis_within(7, 1_000_000_000, true, MAX_ROW)),
            Ok(7)
        );
        assert_eq!(
            kind(shift_axis_within(7, -1_000_000_000, true, MAX_COL)),
            Ok(7)
        );
    }

    #[test]
    fn a_placement_offset_keeps_its_historical_bound() {
        // A shared formula's member may reference past the last row; that
        // reads as an empty cell, as it always has.
        assert_eq!(
            kind(shift_axis_for_offset(1_048_576, 1, false)),
            Ok(1_048_577)
        );
        assert_eq!(
            kind(shift_axis_for_offset(1, -1, false)),
            Err(ExcelErrorKind::Ref)
        );
        let cell = ReferenceType::Cell {
            sheet: None,
            row: 1_048_576,
            col: 16_384,
            row_abs: false,
            col_abs: false,
        };
        assert!(relocate_reference_for_offset(&cell, 4, 1, ShiftBounds::PLACEMENT).is_ok());
    }

    #[test]
    fn a_name_offset_is_bounded_by_the_grid_axis_by_axis() {
        let grid = ShiftBounds::GRID;
        let cell = ReferenceType::Cell {
            sheet: None,
            row: 1_048_576,
            col: 16_384,
            row_abs: false,
            col_abs: false,
        };
        assert!(relocate_reference_for_offset(&cell, 0, 0, grid).is_ok());
        for (rows, cols) in [(1, 0), (0, 1), (4, 1)] {
            let error = relocate_reference_for_offset(&cell, rows, cols, grid).unwrap_err();
            assert_eq!(error.kind, ExcelErrorKind::Ref, "by ({rows}, {cols})");
        }
        let range = ReferenceType::Range {
            sheet: None,
            start_row: Some(1_048_570),
            start_col: Some(1),
            end_row: Some(1_048_576),
            end_col: Some(2),
            start_row_abs: false,
            start_col_abs: false,
            end_row_abs: false,
            end_col_abs: false,
        };
        assert!(relocate_reference_for_offset(&range, 0, 16_382, grid).is_ok());
        for (rows, cols) in [(4, 1), (1, 0), (0, 16_383)] {
            let error = relocate_reference_for_offset(&range, rows, cols, grid).unwrap_err();
            assert_eq!(error.kind, ExcelErrorKind::Ref, "by ({rows}, {cols})");
        }
        // An open-ended axis (a whole column) has nothing to move.
        let column = ReferenceType::Range {
            sheet: None,
            start_row: None,
            start_col: Some(16_384),
            end_row: None,
            end_col: Some(16_384),
            start_row_abs: false,
            start_col_abs: true,
            end_row_abs: false,
            end_col_abs: true,
        };
        assert!(relocate_reference_for_offset(&column, 1_000_000, 5, grid).is_ok());
    }
}

#[cfg(test)]
mod format_algebra_tests {
    use super::*;

    #[test]
    fn compact_argument_ranges_match_owned_resolution() -> Result<(), Box<dyn std::error::Error>> {
        use crate::traits::ResolvedArgument;
        let mut config = EvalConfig::default();
        config.evaluation_budgets.scratch.materialized_array_cells = Some(4);
        let mut engine = Engine::new(TestWorkbook::new(), config);
        let sheet_id = engine.add_sheet("Other")?;
        engine.set_cell_value("Other", 2, 2, LiteralValue::Number(17.0))?;
        engine.set_cell_value("Other", 4, 3, LiteralValue::Text("end".into()))?;
        let template = formualizer_parse::parser::parse("=A1:C3")?;
        let cell = crate::CellRef::new(
            sheet_id,
            crate::reference::Coord::from_excel(1, 1, true, true),
        );
        for qualified in [false, true] {
            for open_rows in [false, true] {
                for open_cols in [false, true] {
                    // Cover reversed rows and columns independently; a copied
                    // relative endpoint can also cross an absolute endpoint.
                    for (sr, sc, er, ec, start_abs, end_abs) in [
                        (1, 1, 3, 3, false, false),
                        (1, 1, 3, 3, true, true),
                        (3, 1, 1, 3, true, true),
                        (1, 3, 3, 1, true, true),
                        (3, 3, 1, 1, true, true),
                        (2, 2, 3, 3, false, true),
                    ] {
                        for delta in [-2, 0, 2] {
                            let reference = ReferenceType::Range {
                                sheet: qualified.then(|| "Other".to_string()),
                                start_row: (!open_rows).then_some(sr),
                                start_col: (!open_cols).then_some(sc),
                                end_row: (!open_rows).then_some(er),
                                end_col: (!open_cols).then_some(ec),
                                start_row_abs: start_abs,
                                start_col_abs: start_abs,
                                end_row_abs: end_abs,
                                end_col_abs: end_abs,
                            };
                            let mut ast = template.clone();
                            ast.node_type = ASTNodeType::Reference {
                                original: reference.to_string(),
                                reference,
                            };
                            let mut store = DataStore::new();
                            let registry = engine.graph.sheet_reg();
                            let id = store.store_ast(&ast, registry);
                            let mut slow =
                                Interpreter::new(&engine, "Other").with_current_cell(cell);
                            slow.reference_row_delta = delta;
                            slow.reference_col_delta = delta;
                            let fast = slow.with_current_cell(cell).with_arena_cells(&engine);
                            assert!(fast.resolve_arena_argument_range(id, &store).is_some());
                            assert!(slow.resolve_arena_argument_range(id, &store).is_none());
                            let a = ArgumentHandle::new_arena(id, &fast, &store, registry)
                                .resolve_once();
                            let b = ArgumentHandle::new_arena(id, &slow, &store, registry)
                                .resolve_once();
                            match (a, b) {
                                (
                                    Ok(ResolvedArgument::Range(a)),
                                    Ok(ResolvedArgument::Range(b)),
                                ) => {
                                    assert_eq!(a.dims(), b.dims());
                                    assert_eq!(
                                        (a.start_row(), a.start_col()),
                                        (b.start_row(), b.start_col())
                                    );
                                    assert_eq!(
                                        a.materialization_error().map(|e| e.kind),
                                        b.materialization_error().map(|e| e.kind)
                                    );
                                    let (rows, cols) = a.dims();
                                    for row in 0..rows.min(8) {
                                        for col in 0..cols.min(8) {
                                            assert_eq!(a.get_cell(row, col), b.get_cell(row, col));
                                        }
                                    }
                                }
                                (
                                    Ok(ResolvedArgument::ReferenceError(a)),
                                    Ok(ResolvedArgument::ReferenceError(b)),
                                ) => assert_eq!(a, b),
                                (Err(a), Err(b)) => assert_eq!(a, b),
                                (a, b) => assert_eq!(format!("{a:?}"), format!("{b:?}")),
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn compact_ranges_match_owned_resolution_after_relocation() -> Result<(), ExcelError> {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        let sheet_id = engine.add_sheet("Other")?;
        engine.set_cell_value("Other", 2, 2, LiteralValue::Number(17.0))?;
        engine.set_cell_value("Other", 4, 3, LiteralValue::Text("end".into()))?;
        for qualified in [false, true] {
            for open_rows in [false, true] {
                for open_cols in [false, true] {
                    for absolute in [false, true] {
                        for delta in [-2, 0, 2] {
                            let compact = CompactRefType::Range {
                                sheet: qualified.then_some(SheetKey::Id(sheet_id)),
                                start_row: if open_rows { 0 } else { 1 },
                                start_col: if open_cols { 0 } else { 1 },
                                end_row: if open_rows { u32::MAX } else { 3 },
                                end_col: if open_cols { u32::MAX } else { 3 },
                                start_row_abs: absolute,
                                start_col_abs: absolute,
                                end_row_abs: absolute,
                                end_col_abs: absolute,
                            };
                            let owned = ReferenceType::Range {
                                sheet: qualified.then(|| "Other".to_string()),
                                start_row: (!open_rows).then_some(1),
                                start_col: (!open_cols).then_some(1),
                                end_row: (!open_rows).then_some(3),
                                end_col: (!open_cols).then_some(3),
                                start_row_abs: absolute,
                                start_col_abs: absolute,
                                end_row_abs: absolute,
                                end_col_abs: absolute,
                            };
                            let expected = relocate_reference_for_offset(
                                &owned,
                                delta,
                                delta,
                                ShiftBounds::PLACEMENT,
                            )
                            .and_then(|r| {
                                crate::traits::EvaluationContext::resolve_range_view(
                                    &engine, &r, "Other",
                                )
                            });
                            let actual =
                                engine.resolve_arena_range(&compact, sheet_id, delta, delta);
                            match (actual, expected) {
                                (Ok(a), Ok(b)) => {
                                    assert_eq!(a.dims(), b.dims());
                                    assert_eq!(
                                        (a.start_row(), a.start_col()),
                                        (b.start_row(), b.start_col())
                                    );
                                    let (rows, cols) = a.dims();
                                    for row in 0..rows.min(8) {
                                        for col in 0..cols.min(8) {
                                            assert_eq!(a.get_cell(row, col), b.get_cell(row, col));
                                        }
                                    }
                                }
                                (Err(a), Err(b)) => assert_eq!(a.kind, b.kind),
                                (a, b) => assert_eq!(format!("{a:?}"), format!("{b:?}")),
                            }
                        }
                    }
                }
            }
        }
        engine.rename_sheet(sheet_id, "Renamed")?;
        assert!(
            engine
                .arrow_sheet_by_id(sheet_id)
                .is_some_and(|s| s.name.as_ref() == "Renamed")
        );
        assert!(engine.arrow_sheet_by_id_mut(sheet_id).is_some());
        let other = engine.add_sheet("Third")?;
        engine.sheet_store_mut().sheets.reverse();
        assert!(
            engine
                .arrow_sheet_by_id(sheet_id)
                .is_some_and(|s| s.name.as_ref() == "Renamed")
        );
        engine.remove_sheet(other)?;
        assert!(engine.arrow_sheet_by_id(sheet_id).is_some());
        Ok(())
    }

    use crate::engine::{EvalConfig, eval::Engine};
    use crate::format::FormatId;
    use crate::test_workbook::TestWorkbook;

    #[test]
    fn binary_error_precedence_preserves_metadata_and_live_faults() {
        use crate::traits::CalcValue;
        use formualizer_common::{
            ExcelErrorExtra, ResourceExhaustionDetail, ResourceExhaustionReason,
        };

        let wb = TestWorkbook::new();
        let interp = wb.interpreter();
        let error = ExcelError::new_num().with_message("left error");
        let value = LiteralValue::Error(error);
        let resource = ExcelError::new_num().with_extra(ExcelErrorExtra::Resource {
            detail: Box::new(ResourceExhaustionDetail {
                reason: ResourceExhaustionReason::ScratchMemory,
                limit: 1,
                observed: 2,
                request_id: None,
            }),
        });
        for left in [
            CalcValue::AnnotatedScalar(value.clone(), FormatId::DATE),
            crate::builtins::utils::collapse_if_scalar(
                vec![vec![value.clone()]],
                crate::engine::DateSystem::Excel1900,
            ),
        ] {
            let apply =
                |right| interp.apply_binary_op_calc(BinaryOperator::Add, left.clone(), right);
            let result = apply(Err(ExcelError::new(ExcelErrorKind::Name))).unwrap();
            let LiteralValue::Error(kept) = result.into_literal() else {
                panic!("expected the left error");
            };
            assert_eq!(kept.message(), Some("left error"));
            for fault in [ExcelError::new(ExcelErrorKind::Cancelled), resource.clone()] {
                let err = apply(Err(fault)).unwrap_err();
                assert!(crate::builtins::logical_ext::is_live_fault(&err));
            }
        }
    }

    #[test]
    fn binary_fastpath_preserves_values_and_format_annotations() {
        let engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        let interpreter = Interpreter::new(&engine, "Sheet1");
        let values = [
            LiteralValue::Number(2.5),
            LiteralValue::Int(2),
            LiteralValue::Text("3".into()),
            LiteralValue::Text("not numeric".into()),
            LiteralValue::Boolean(true),
            LiteralValue::Empty,
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Na)),
            LiteralValue::Array(vec![vec![LiteralValue::Number(1.0)]]),
        ];
        let formats = [
            None,
            Some(FormatId::DATE),
            Some(FormatId::TIME),
            Some(FormatId(49)),
        ];
        for (op, byte) in [
            (BinaryOperator::Add, b'+'),
            (BinaryOperator::Subtract, b'-'),
        ] {
            for left in &values {
                for right in &values {
                    for left_format in formats {
                        for right_format in formats {
                            let expected = interpreter
                                .numeric_binary(left.clone(), right.clone(), byte)
                                .map(|value| {
                                    interpreter.annotate_numeric_result(
                                        value,
                                        interpreter.binary_format(
                                            char::from(byte),
                                            left_format,
                                            right_format,
                                        ),
                                    )
                                });
                            let actual = interpreter.apply_binary_op(
                                op,
                                left.clone(),
                                left_format,
                                right.clone(),
                                right_format,
                            );
                            match (actual, expected) {
                                (Ok(actual), Ok(expected)) => {
                                    assert_eq!(actual.format_id(), expected.format_id());
                                    assert_eq!(actual.into_literal(), expected.into_literal());
                                }
                                (Err(actual), Err(expected)) => assert_eq!(actual, expected),
                                _ => panic!("operator result kind changed"),
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn temporal_binary_format_algebra_pins_positive_and_negative_cases() {
        let engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        let interpreter = Interpreter::new(&engine, "Sheet1");

        assert_eq!(
            interpreter.binary_format('+', Some(FormatId::DATE), Some(FormatId::TIME)),
            Some(FormatId::DATETIME)
        );
        assert_eq!(
            interpreter.binary_format('+', Some(FormatId::DATE), Some(FormatId(9))),
            Some(FormatId::DATE),
            "Date + Percent follows the measured temporal-wins rule"
        );
        assert_eq!(
            interpreter.binary_format('-', Some(FormatId::DATE), Some(FormatId::DATE)),
            None,
            "Date - Date is an unformatted duration in days"
        );
        assert_eq!(
            interpreter.binary_format('+', Some(FormatId::DATE), Some(FormatId(49))),
            None,
            "Date + Text must not acquire a temporal annotation"
        );
        for (left, right) in [
            (FormatId::DATE, FormatId::DATE),
            (FormatId::DURATION, FormatId::DATE),
            (FormatId::DATE, FormatId(5)),
            (FormatId::DATETIME, FormatId::TIME),
        ] {
            assert_eq!(
                interpreter.binary_format('+', Some(left), Some(right)),
                None
            );
        }
    }
}

#[cfg(test)]
mod resolved_function_tests {
    use super::*;
    use crate::function::Function;
    use crate::traits::FunctionProvider;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, RwLock};

    struct TestFunction;
    impl Function for TestFunction {
        fn name(&self) -> &'static str {
            "FN_TABLE_GLOBAL_REFRESH_TEST"
        }
        fn eval<'a, 'b, 'c>(
            &self,
            _: &'c [ArgumentHandle<'a, 'b>],
            _: &dyn crate::traits::FunctionContext<'b>,
        ) -> Result<crate::traits::CalcValue<'b>, ExcelError> {
            Ok(crate::traits::CalcValue::Scalar(LiteralValue::Number(1.0)))
        }
    }
    #[derive(Default)]
    struct Provider {
        generation: AtomicU64,
        calls: AtomicUsize,
        function: RwLock<Option<Arc<dyn Function>>>,
    }
    impl FunctionProvider for Provider {
        fn planning_semantic_revision(&self) -> Option<u64> {
            Some(self.generation.load(Ordering::Acquire))
        }
        fn function_capabilities(&self, _: &str, _: &str) -> Option<crate::function::FnCaps> {
            self.function.read().unwrap().as_ref().map(|f| f.caps())
        }
        fn get_function(&self, _: &str, _: &str) -> Option<Arc<dyn Function>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.function.read().unwrap().clone()
        }
    }
    fn arena(name: &str) -> (DataStore, crate::engine::arena::StringId) {
        let mut store = DataStore::new();
        let registry = SheetRegistry::new();
        let ast = ASTNode::new(
            ASTNodeType::Function {
                name: name.into(),
                args: vec![],
            },
            None,
        );
        let node = store.store_ast(&ast, &registry);
        let Some(AstNodeData::Function { name_id, .. }) = store.get_node(node) else {
            panic!("function node")
        };
        let id = *name_id;
        (store, id)
    }
    #[test]
    fn function_table_tracks_distinct_names_not_interner_size() {
        let mut store = DataStore::new();
        let registry = SheetRegistry::new();
        for row in 1..=200_000 {
            store.store_ast(
                &formualizer_parse::parser::parse(format!("=A{row}+1")).unwrap(),
                &registry,
            );
        }
        store.store_ast(
            &formualizer_parse::parser::parse("=ABS(1)").unwrap(),
            &registry,
        );
        let mut table = ResolvedFunctions::default();
        table.refresh(&store, &Provider::default());
        assert_eq!(table.functions.len(), 1);
        assert_eq!(table.capabilities.len(), 1);
        assert_eq!(table.slots.len(), 1);
    }

    #[test]
    fn formula_edits_preserve_existing_function_slots() {
        let provider = Provider::default();
        let (mut store, id) = arena("EXISTING");
        let mut table = ResolvedFunctions::default();
        table.refresh(&store, &provider);
        let slot = table.slots[&id];
        let revision = table.revision;
        store.store_ast(
            &formualizer_parse::parser::parse("=EXISTING()+1").unwrap(),
            &SheetRegistry::new(),
        );
        table.refresh(&store, &provider);
        // Unrelated registry tests may advance the global epoch concurrently.
        // Slot reuse is guaranteed only while that semantic revision is stable.
        if table.revision == revision {
            assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        }
        let previous_calls = provider.calls.load(Ordering::Relaxed);
        let previous_revision = table.revision;
        store.store_ast(
            &formualizer_parse::parser::parse("=NEW_NAME()").unwrap(),
            &SheetRegistry::new(),
        );
        table.refresh(&store, &provider);
        if table.revision == previous_revision {
            assert_eq!(provider.calls.load(Ordering::Relaxed), previous_calls + 1);
        }
        if table.revision == revision {
            assert_eq!(table.slots[&id], slot);
        }
        assert_eq!(table.functions.len(), 2);
    }

    #[test]
    fn unversioned_provider_is_resolved_fresh_each_request() {
        struct Unversioned(Provider);
        impl FunctionProvider for Unversioned {
            fn get_function(&self, ns: &str, name: &str) -> Option<Arc<dyn Function>> {
                self.0.get_function(ns, name)
            }
        }
        let provider = Unversioned(Provider::default());
        let (store, id) = arena("CHANGING");
        let mut table = ResolvedFunctions::default();
        table.refresh(&store, &provider);
        assert!(table.get(id).is_none());
        *provider.0.function.write().unwrap() = Some(Arc::new(TestFunction));
        table.refresh(&store, &provider);
        assert!(table.get(id).is_some());
        let previous = table.functions[0].clone().unwrap();
        *provider.0.function.write().unwrap() = Some(Arc::new(TestFunction));
        table.refresh(&store, &provider);
        assert!(!Arc::ptr_eq(
            &previous,
            table.functions[0].as_ref().unwrap()
        ));
    }

    #[test]
    fn hits_and_misses_are_read_only_and_local_generations_refresh() {
        let provider = Provider::default();
        let (store, id) = arena("MISSING_THEN_REGISTERED");
        let mut table = ResolvedFunctions::default();
        table.refresh(&store, &provider);
        for _ in 0..10 {
            assert!(table.get(id).is_none());
        }
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        *provider.function.write().unwrap() = Some(Arc::new(TestFunction));
        provider.generation.fetch_add(1, Ordering::Release);
        // Registration during a pass cannot mutate the published snapshot.
        assert!(table.get(id).is_none());
        table.refresh(&store, &provider);
        assert!(table.get(id).is_some());
        let calls = provider.calls.load(Ordering::Relaxed);
        for _ in 0..10 {
            assert!(table.get(id).is_some());
        }
        assert_eq!(provider.calls.load(Ordering::Relaxed), calls);
        *provider.function.write().unwrap() = None;
        provider.generation.fetch_add(1, Ordering::Release);
        assert!(table.get(id).is_some());
        table.refresh(&store, &provider);
        assert!(table.get(id).is_none());
    }
    #[test]
    fn global_epoch_and_excel_prefix_aliases_refresh() {
        struct Global;
        impl FunctionProvider for Global {
            fn get_function(&self, ns: &str, name: &str) -> Option<Arc<dyn Function>> {
                crate::function_registry::get(ns, name)
            }
        }
        let (store, id) = arena("_xlfn.FN_TABLE_GLOBAL_REFRESH_TEST");
        let mut table = ResolvedFunctions::default();
        table.refresh(&store, &Global);
        assert!(table.get(id).is_none());
        crate::function_registry::register_function(Arc::new(TestFunction));
        table.refresh(&store, &Global);
        assert_eq!(
            table.get(id).unwrap().name(),
            "FN_TABLE_GLOBAL_REFRESH_TEST"
        );
        let previous = table
            .functions
            .get(*table.slots.get(&id).unwrap())
            .unwrap()
            .as_ref()
            .unwrap()
            .clone();
        crate::function_registry::register_function(Arc::new(TestFunction));
        table.refresh(&store, &Global);
        let replacement = table
            .functions
            .get(*table.slots.get(&id).unwrap())
            .unwrap()
            .as_ref()
            .unwrap();
        assert!(!Arc::ptr_eq(&previous, replacement));
    }
}
