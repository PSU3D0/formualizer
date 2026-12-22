//! Crate-private semantic reference classification and AST traversal.
//!
//! The collector deliberately streams references to a consumer. It preserves
//! source order and leaves graph/planner policy (range expansion, resolution,
//! placeholder creation, and error mapping) at the call site.

use crate::engine::arena::{AstNodeData, AstNodeId, DataStore};
use crate::engine::sheet_registry::SheetRegistry;
use formualizer_common::{ExcelError, ExcelErrorKind};
use formualizer_parse::parser::{
    ASTNode, ASTNodeType, ExternalReference, ReferenceType, TableReference,
};
use rustc_hash::FxHashSet;

/// Whether an unbound external range defers to evaluation instead of failing
/// preparation.
///
/// Until the parser kept external ranges whole, no formula text reached the
/// engine as an external range: `[1]S!A1:B2` arrived as an external cell, `:`
/// and a local cell (preparation fails with `#NAME?`), and whole-row/column
/// forms such as `[1]S!$B:$B` arrived as two unresolved names (the formula
/// loads and evaluates to `#REF!`). Both observable outcomes are kept per form
/// pending the external-reference oracle (semantics log OQ-1).
pub(crate) fn unbound_external_range_defers(
    kind: &formualizer_parse::parser::ExternalRefKind,
) -> bool {
    match kind {
        formualizer_parse::parser::ExternalRefKind::Cell { .. } => false,
        // The legacy tokenizer kept only the start endpoint with the workbook
        // prefix, so its shape alone decided the outcome: a complete cell
        // (`[1]S!A1:A`) became an external cell and failed with `#NAME?`,
        // while a row- or column-only start became an unresolved name.
        formualizer_parse::parser::ExternalRefKind::Range {
            start_row,
            start_col,
            ..
        } => start_row.is_none() || start_col.is_none(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeclaredSheet<'a> {
    Current,
    Name(&'a str),
}

impl<'a> DeclaredSheet<'a> {
    fn from_option(sheet: Option<&'a str>) -> Self {
        match sheet {
            Some(name) => Self::Name(name),
            None => Self::Current,
        }
    }

    pub(crate) fn name(self) -> Option<&'a str> {
        match self {
            Self::Current => None,
            Self::Name(name) => Some(name),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct CellReference<'a> {
    pub(crate) original: &'a ReferenceType,
    pub(crate) sheet: DeclaredSheet<'a>,
    pub(crate) row: u32,
    pub(crate) col: u32,
    pub(crate) row_abs: bool,
    pub(crate) col_abs: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RangeReference<'a> {
    pub(crate) original: &'a ReferenceType,
    pub(crate) sheet: DeclaredSheet<'a>,
    pub(crate) start_row: Option<u32>,
    pub(crate) start_col: Option<u32>,
    pub(crate) end_row: Option<u32>,
    pub(crate) end_col: Option<u32>,
    pub(crate) start_row_abs: bool,
    pub(crate) start_col_abs: bool,
    pub(crate) end_row_abs: bool,
    pub(crate) end_col_abs: bool,
}

impl RangeReference<'_> {
    pub(crate) fn finite_bounds(self) -> Option<(u32, u32, u32, u32)> {
        Some((
            self.start_row?,
            self.start_col?,
            self.end_row?,
            self.end_col?,
        ))
    }

    /// Whole-row range such as `1:12` or `$1:$5` (both row bounds present,
    /// both column bounds open).
    pub(crate) fn is_whole_rows(self) -> bool {
        self.start_row.is_some()
            && self.end_row.is_some()
            && self.start_col.is_none()
            && self.end_col.is_none()
    }

    /// Whole-column range such as `A:C` or `$A:$A` (both column bounds
    /// present, both row bounds open).
    pub(crate) fn is_whole_columns(self) -> bool {
        self.start_col.is_some()
            && self.end_col.is_some()
            && self.start_row.is_none()
            && self.end_row.is_none()
    }

    pub(crate) fn is_reversed(self) -> bool {
        self.finite_bounds()
            .is_some_and(|(sr, sc, er, ec)| sr > er || sc > ec)
    }

    /// Order each axis independently so `start <= end`, keeping each absolute
    /// flag attached to its coordinate.
    pub(crate) fn normalized(self) -> Self {
        let mut out = self;
        if let (Some(sr), Some(er)) = (out.start_row, out.end_row)
            && sr > er
        {
            out.start_row = Some(er);
            out.end_row = Some(sr);
            std::mem::swap(&mut out.start_row_abs, &mut out.end_row_abs);
        }
        if let (Some(sc), Some(ec)) = (out.start_col, out.end_col)
            && sc > ec
        {
            out.start_col = Some(ec);
            out.end_col = Some(sc);
            std::mem::swap(&mut out.start_col_abs, &mut out.end_col_abs);
        }
        out
    }

    pub(crate) fn saturating_area(self) -> Option<u64> {
        self.finite_bounds().map(|(sr, sc, er, ec)| {
            u64::from(er.saturating_sub(sr) + 1) * u64::from(ec.saturating_sub(sc) + 1)
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum SemanticReference<'a> {
    Cell(CellReference<'a>),
    FiniteRange(RangeReference<'a>),
    OpenRange(RangeReference<'a>),
    Name(&'a str),
    Table(&'a TableReference),
    ExternalSource(&'a ExternalReference),
    ThreeDimensional(&'a ReferenceType),
    #[allow(dead_code)]
    Unsupported(&'a ReferenceType),
}

pub(crate) fn three_dimensional_sheets(reference: &ReferenceType) -> Option<[&str; 2]> {
    match reference {
        ReferenceType::Cell3D {
            sheet_first,
            sheet_last,
            ..
        }
        | ReferenceType::Range3D {
            sheet_first,
            sheet_last,
            ..
        } => Some([sheet_first, sheet_last]),
        _ => None,
    }
}

pub(crate) fn classify(reference: &ReferenceType) -> SemanticReference<'_> {
    match reference {
        ReferenceType::Cell {
            sheet,
            row,
            col,
            row_abs,
            col_abs,
        } => SemanticReference::Cell(CellReference {
            original: reference,
            sheet: DeclaredSheet::from_option(sheet.as_deref()),
            row: *row,
            col: *col,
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
        } => {
            let range = RangeReference {
                original: reference,
                sheet: DeclaredSheet::from_option(sheet.as_deref()),
                start_row: *start_row,
                start_col: *start_col,
                end_row: *end_row,
                end_col: *end_col,
                start_row_abs: *start_row_abs,
                start_col_abs: *start_col_abs,
                end_row_abs: *end_row_abs,
                end_col_abs: *end_col_abs,
            };
            if range.finite_bounds().is_some() {
                SemanticReference::FiniteRange(range)
            } else {
                SemanticReference::OpenRange(range)
            }
        }
        ReferenceType::NamedRange(name) => SemanticReference::Name(name),
        ReferenceType::Table(table) => SemanticReference::Table(table),
        ReferenceType::External(external) => SemanticReference::ExternalSource(external),
        ReferenceType::Cell3D { .. } | ReferenceType::Range3D { .. } => {
            SemanticReference::ThreeDimensional(reference)
        }
    }
}

/// SUMIF and AVERAGEIF read a rectangle the size of the criteria range
/// starting at the top left of the target, including cells outside the
/// written target. The extra dependency must follow all three visitors.
pub(crate) fn projects_criteria(name: &str, arity: usize) -> bool {
    arity == 3 && (name.eq_ignore_ascii_case("SUMIF") || name.eq_ignore_ascii_case("AVERAGEIF"))
}

/// A name or computed reference can change the size or origin of the
/// projected range. Let the recorder observe it after argument resolution.
pub(crate) fn dynamic_projection(name: &str, args: &[ASTNode]) -> bool {
    projects_criteria(name, args.len())
        && [0, 2].into_iter().any(|i| {
            !matches!(
                &args[i].node_type,
                ASTNodeType::Reference {
                    reference: ReferenceType::Cell { .. } | ReferenceType::Range { .. },
                    ..
                }
            )
        })
}

fn extended_target(criteria: &ReferenceType, target: &ReferenceType) -> Option<ReferenceType> {
    use formualizer_common::PackedSheetCell;
    let crit = match classify(criteria) {
        SemanticReference::FiniteRange(r) | SemanticReference::OpenRange(r) => r,
        _ => return None,
    };
    let max_row = PackedSheetCell::MAX_ROW0 + 1;
    let max_col = PackedSheetCell::MAX_COL0 + 1;
    let (row, col, last_row, last_col, sheet, row_abs, col_abs) = match classify(target) {
        SemanticReference::Cell(c) => (c.row, c.col, c.row, c.col, c.sheet, c.row_abs, c.col_abs),
        SemanticReference::FiniteRange(r) | SemanticReference::OpenRange(r) if !r.is_reversed() => {
            (
                r.start_row.unwrap_or(1),
                r.start_col.unwrap_or(1),
                r.end_row.unwrap_or(max_row),
                r.end_col.unwrap_or(max_col),
                r.sheet,
                r.start_row.is_none() || r.start_row_abs,
                r.start_col.is_none() || r.start_col_abs,
            )
        }
        _ => return None,
    };
    // Used bounds on an open axis can grow after the plan is built.
    // Keep its dependency open from the target's own origin. Evaluation
    // still reads only the current extent of the criteria view.
    let project = |origin: u32, first: Option<u32>, last: Option<u32>, max| {
        let Some(last) = last else { return Some(None) };
        let end = origin.checked_add(last.checked_sub(first.unwrap_or(1))?)?;
        // Even when a projected rectangle reaches past the worksheet,
        // edits in its in-bounds prefix must still reach the reader.
        (origin <= max).then_some(Some(end.min(max)))
    };
    let er = project(row, crit.start_row, crit.end_row, max_row)?;
    let ec = project(col, crit.start_col, crit.end_col, max_col)?;
    if er.unwrap_or(max_row) <= last_row && ec.unwrap_or(max_col) <= last_col {
        return None;
    }
    Some(ReferenceType::Range {
        sheet: sheet.name().map(str::to_owned),
        start_row: Some(row),
        start_col: Some(col),
        end_row: er,
        end_col: ec,
        start_row_abs: row_abs,
        start_col_abs: col_abs,
        end_row_abs: row_abs,
        end_col_abs: col_abs,
    })
}

pub(crate) fn projected_target(name: &str, args: &[ASTNode]) -> Option<ReferenceType> {
    if !projects_criteria(name, args.len()) {
        return None;
    }
    let ASTNodeType::Reference {
        reference: criteria,
        ..
    } = &args[0].node_type
    else {
        return None;
    };
    let ASTNodeType::Reference {
        reference: target, ..
    } = &args[2].node_type
    else {
        return None;
    };
    extended_target(criteria, target)
}

fn arena_projection(
    store: &DataStore,
    sheets: &SheetRegistry,
    id: AstNodeId,
) -> Option<ReferenceType> {
    let AstNodeData::Function { name_id, .. } = store.get_node(id)? else {
        return None;
    };
    let args = store.get_args(id)?;
    if args.len() != 3 || !projects_criteria(store.resolve_ast_string(*name_id), args.len()) {
        return None;
    }
    let read = |arg| {
        let AstNodeData::Reference { ref_type, .. } = store.get_node(arg)? else {
            return None;
        };
        Some(store.reconstruct_reference_type_for_eval(store.compact_ref(*ref_type), sheets))
    };
    extended_target(&read(args[0])?, &read(args[2])?)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum LocalBindingStyle {
    #[default]
    None,
    LocalBindingPairs,
    LambdaParameters,
}

/// Builtin lexical-binding classification by function name (stripping OOXML
/// prefixes such as `_xlfn.`). Matches `LET` and `LAMBDA` evaluation semantics.
pub(crate) fn builtin_local_binding_style(name: &str) -> LocalBindingStyle {
    match name
        .rsplit('.')
        .next()
        .unwrap_or(name)
        .to_ascii_uppercase()
        .as_str()
    {
        "LET" => LocalBindingStyle::LocalBindingPairs,
        "LAMBDA" => LocalBindingStyle::LambdaParameters,
        _ => LocalBindingStyle::None,
    }
}

/// A cell or bounded range reference: finite bounds fixed by the formula text
/// (the endpoint requirement of `combine_references` for binary `:`).
fn is_finite_static_reference(reference: &ReferenceType) -> bool {
    matches!(
        classify(reference),
        SemanticReference::Cell(_) | SemanticReference::FiniteRange(_)
    )
}

/// A reference whose geometry the formula text fixes: a cell, a bounded
/// range, whole rows (`1:12`) or whole columns (`A:C`).
fn is_static_reference(reference: &ReferenceType) -> bool {
    match classify(reference) {
        SemanticReference::Cell(_) | SemanticReference::FiniteRange(_) => true,
        SemanticReference::OpenRange(range) => range.is_whole_rows() || range.is_whole_columns(),
        _ => false,
    }
}

/// A direct static reference, or one colon joining two direct finite
/// references (matching `combine_references`, which requires finite
/// endpoints). Keep the probe bounded, even for deep or shared expression
/// trees.
pub(crate) fn is_static_tree_reference(ast: &ASTNode) -> bool {
    let direct = |node: &ASTNode, predicate: fn(&ReferenceType) -> bool| {
        matches!(&node.node_type,
        ASTNodeType::Reference { reference, .. } if predicate(reference))
    };
    match &ast.node_type {
        ASTNodeType::BinaryOp {
            op: formualizer_parse::BinaryOperator::Range,
            left,
            right,
        } => direct(left, is_finite_static_reference) && direct(right, is_finite_static_reference),
        _ => direct(ast, is_static_reference),
    }
}

/// Arena form of [`is_static_tree_reference`].
pub(crate) fn is_static_arena_reference(
    ast_id: AstNodeId,
    store: &DataStore,
    sheet_registry: &SheetRegistry,
) -> bool {
    let direct = |id, predicate: fn(&ReferenceType) -> bool| {
        let Some(AstNodeData::Reference { ref_type, .. }) = store.get_node(id) else {
            return false;
        };
        predicate(
            &store
                .reconstruct_reference_type_for_eval(store.compact_ref(*ref_type), sheet_registry),
        )
    };
    match store.get_node(ast_id) {
        Some(AstNodeData::BinaryOp {
            operator: formualizer_parse::BinaryOperator::Range,
            left_id,
            right_id,
        }) => {
            direct(*left_id, is_finite_static_reference)
                && direct(*right_id, is_finite_static_reference)
        }
        _ => direct(ast_id, is_static_reference),
    }
}

/// Permit a self-reference at edit time only for scalar arithmetic over
/// literal constants and proven geometry builtins. Keep every edge. Runtime
/// cycle detection observes the actual reads even if a provider changes.
pub(crate) fn geometry_expression(
    ast: &ASTNode,
    provider: &dyn crate::traits::FunctionProvider,
) -> bool {
    use formualizer_parse::BinaryOperator;
    let mut pending = vec![ast];
    while let Some(node) = pending.pop() {
        match &node.node_type {
            ASTNodeType::Literal(
                formualizer_common::LiteralValue::Number(_)
                | formualizer_common::LiteralValue::Int(_),
            ) => {}
            ASTNodeType::BinaryOp {
                op:
                    BinaryOperator::Add
                    | BinaryOperator::Subtract
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide,
                left,
                right,
            } => {
                pending.push(right);
                pending.push(left);
            }
            ASTNodeType::Function { name, args } => {
                if !matches!(args.as_slice(), [arg] if is_static_tree_reference(arg))
                    || !["ROW", "COLUMN", "ROWS", "COLUMNS"]
                        .iter()
                        .any(|n| name.eq_ignore_ascii_case(n))
                {
                    return false;
                }
                let Some(runtime) = provider.get_function("", name) else {
                    return false;
                };
                let Some(resolved) = crate::function_registry::resolve("", name) else {
                    return false;
                };
                if !resolved.semantics.trusted_builtin
                    || !resolved.namespace.is_empty()
                    || !name.eq_ignore_ascii_case(&resolved.canonical_name)
                    || !std::sync::Arc::ptr_eq(&runtime, &resolved.function)
                {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}

pub(crate) fn visit_tree_references<C>(
    ast: &ASTNode,
    context: &mut C,
    local_binding_style: fn(&C, &str, usize) -> LocalBindingStyle,
    visitor: fn(&mut C, SemanticReference<'_>) -> Result<(), ExcelError>,
) -> Result<(), ExcelError> {
    visit_tree_dependencies(ast, context, local_binding_style, visitor, |_, _| false)
}

pub(crate) fn visit_tree_dependencies<C>(
    ast: &ASTNode,
    context: &mut C,
    local_binding_style: fn(&C, &str, usize) -> LocalBindingStyle,
    visitor: fn(&mut C, SemanticReference<'_>) -> Result<(), ExcelError>,
    is_named_call: fn(&C, &str) -> bool,
) -> Result<(), ExcelError> {
    enum Frame<'a> {
        Node(&'a ASTNode),
        AddBinding(&'a str),
        ExitScope,
    }

    let mut local_scopes: Vec<FxHashSet<String>> = Vec::new();
    let mut stack = vec![Frame::Node(ast)];
    while let Some(frame) = stack.pop() {
        let ast = match frame {
            Frame::AddBinding(name) => {
                if let Some(scope) = local_scopes.last_mut() {
                    scope.insert(name.to_ascii_uppercase());
                }
                continue;
            }
            Frame::ExitScope => {
                local_scopes.pop();
                continue;
            }
            Frame::Node(ast) => ast,
        };

        match &ast.node_type {
            ASTNodeType::Reference { reference, .. } => {
                if let ReferenceType::NamedRange(name) = reference
                    && !local_scopes.is_empty()
                {
                    let key = name.to_ascii_uppercase();
                    if local_scopes.iter().rev().any(|scope| scope.contains(&key)) {
                        continue;
                    }
                }
                visitor(context, classify(reference))?;
            }
            ASTNodeType::BinaryOp { left, right, .. } => {
                stack.push(Frame::Node(right));
                stack.push(Frame::Node(left));
            }
            ASTNodeType::UnaryOp { expr, .. } => stack.push(Frame::Node(expr)),
            ASTNodeType::Function { name, args } => {
                if let Some(extra) = projected_target(name, args) {
                    visitor(context, classify(&extra))?;
                }
                if is_named_call(context, name)
                    && !local_scopes
                        .iter()
                        .rev()
                        .any(|scope| scope.contains(&name.to_ascii_uppercase()))
                {
                    visitor(context, SemanticReference::Name(name))?;
                }
                match local_binding_style(context, name, args.len()) {
                    LocalBindingStyle::LocalBindingPairs
                        if args.len() >= 3 && args.len() % 2 == 1 =>
                    {
                        local_scopes.push(FxHashSet::default());
                        stack.push(Frame::ExitScope);
                        stack.push(Frame::Node(&args[args.len() - 1]));
                        for pair_idx in (0..args.len() - 1).step_by(2).rev() {
                            if let ASTNodeType::Reference {
                                reference: ReferenceType::NamedRange(local_name),
                                ..
                            } = &args[pair_idx].node_type
                            {
                                stack.push(Frame::AddBinding(local_name));
                            }
                            stack.push(Frame::Node(&args[pair_idx + 1]));
                        }
                    }
                    LocalBindingStyle::LambdaParameters => {
                        if let Some(body) = args.last() {
                            let mut scope = FxHashSet::default();
                            for parameter in &args[..args.len().saturating_sub(1)] {
                                if let ASTNodeType::Reference {
                                    reference: ReferenceType::NamedRange(name),
                                    ..
                                } = &parameter.node_type
                                {
                                    scope.insert(name.to_ascii_uppercase());
                                }
                            }
                            local_scopes.push(scope);
                            stack.push(Frame::ExitScope);
                            stack.push(Frame::Node(body));
                        }
                    }
                    _ => {
                        for arg in args.iter().rev() {
                            stack.push(Frame::Node(arg));
                        }
                    }
                }
            }
            ASTNodeType::Call { callee, args } => {
                for arg in args.iter().rev() {
                    stack.push(Frame::Node(arg));
                }
                stack.push(Frame::Node(callee));
            }
            ASTNodeType::Array(rows) => {
                for item in rows.iter().rev().flat_map(|row| row.iter().rev()) {
                    stack.push(Frame::Node(item));
                }
            }
            ASTNodeType::Literal(_) | ASTNodeType::Omitted => {}
        }
    }
    Ok(())
}

pub(crate) fn visit_arena_references<C>(
    ast_id: AstNodeId,
    context: &mut C,
    data_store: fn(&C) -> &DataStore,
    sheet_registry: fn(&C) -> &SheetRegistry,
    visitor: fn(&mut C, SemanticReference<'_>) -> Result<(), ExcelError>,
) -> Result<(), ExcelError> {
    let node = data_store(context)
        .get_node(ast_id)
        .cloned()
        .ok_or_else(missing_ast_error)?;

    match node {
        AstNodeData::Reference { ref_type, .. } => {
            let reference = data_store(context).reconstruct_reference_type_for_eval(
                data_store(context).compact_ref(ref_type),
                sheet_registry(context),
            );
            visitor(context, classify(&reference))
        }
        AstNodeData::UnaryOp { expr_id, .. } => {
            visit_arena_references(expr_id, context, data_store, sheet_registry, visitor)
        }
        AstNodeData::BinaryOp {
            left_id, right_id, ..
        } => {
            visit_arena_references(left_id, context, data_store, sheet_registry, visitor)?;
            visit_arena_references(right_id, context, data_store, sheet_registry, visitor)
        }
        AstNodeData::Function { .. } => {
            let arg_count = data_store(context).get_args(ast_id).map_or(0, <[_]>::len);
            if arg_count == 3
                && let Some(extra) =
                    arena_projection(data_store(context), sheet_registry(context), ast_id)
            {
                visitor(context, classify(&extra))?;
            }
            for index in 0..arg_count {
                let child = data_store(context)
                    .get_args(ast_id)
                    .expect("args disappeared")[index];
                visit_arena_references(child, context, data_store, sheet_registry, visitor)?;
            }
            Ok(())
        }
        AstNodeData::Array { .. } => {
            let element_count = data_store(context)
                .get_array_elems(ast_id)
                .map_or(0, |(_, _, elements)| elements.len());
            for index in 0..element_count {
                let child = data_store(context)
                    .get_array_elems(ast_id)
                    .expect("array elements disappeared")
                    .2[index];
                visit_arena_references(child, context, data_store, sheet_registry, visitor)?;
            }
            Ok(())
        }
        AstNodeData::Literal(_) | AstNodeData::Omitted => Ok(()),
    }
}

/// [`visit_arena_references`] without materializing sheet names: a cell or
/// range stored with a sheet id reaches `visitor` with no sheet on the
/// reference and the id alongside (`Some(id)`), so an extractor can resolve
/// it without allocating. Every other reference is reconstructed as usual
/// with `None`. Iterative, in source order.
pub(crate) fn visit_arena_references_keyed<C>(
    ast_id: AstNodeId,
    context: &mut C,
    data_store: fn(&C) -> &DataStore,
    sheet_registry: fn(&C) -> &SheetRegistry,
    local_binding_style: fn(&C, &str, usize) -> LocalBindingStyle,
    visitor: fn(&mut C, SemanticReference<'_>, Option<u16>) -> Result<(), ExcelError>,
    is_named_call: fn(&C, &str) -> bool,
) -> Result<(), ExcelError> {
    use crate::engine::arena::{CompactRefType, SheetKey, StringId};
    enum Frame {
        Node(AstNodeId),
        AddBinding(StringId),
        ExitScope,
    }

    let mut local_scopes: Vec<FxHashSet<String>> = Vec::new();
    let mut stack = vec![Frame::Node(ast_id)];
    while let Some(frame) = stack.pop() {
        let id = match frame {
            Frame::AddBinding(name_id) => {
                if let Some(scope) = local_scopes.last_mut() {
                    let store = data_store(context);
                    scope.insert(store.resolve_ast_string(name_id).to_ascii_uppercase());
                }
                continue;
            }
            Frame::ExitScope => {
                local_scopes.pop();
                continue;
            }
            Frame::Node(id) => id,
        };
        let store = data_store(context);
        let node = store.get_node(id).ok_or_else(missing_ast_error)?;
        match node {
            AstNodeData::Reference { ref_type, .. } => {
                let compact_ref = store.compact_ref(*ref_type);
                if !local_scopes.is_empty()
                    && let CompactRefType::NamedRange(name_id) = *compact_ref
                {
                    let key = store.resolve_ast_string(name_id).to_ascii_uppercase();
                    if local_scopes.iter().rev().any(|scope| scope.contains(&key)) {
                        continue;
                    }
                }
                let (compact, key) = match *compact_ref {
                    CompactRefType::Cell {
                        sheet: Some(SheetKey::Id(sid)),
                        row,
                        col,
                        row_abs,
                        col_abs,
                    } => (
                        CompactRefType::Cell {
                            sheet: None,
                            row,
                            col,
                            row_abs,
                            col_abs,
                        },
                        Some(sid),
                    ),
                    CompactRefType::Range {
                        sheet: Some(SheetKey::Id(sid)),
                        start_row,
                        start_col,
                        end_row,
                        end_col,
                        start_row_abs,
                        start_col_abs,
                        end_row_abs,
                        end_col_abs,
                    } => (
                        CompactRefType::Range {
                            sheet: None,
                            start_row,
                            start_col,
                            end_row,
                            end_col,
                            start_row_abs,
                            start_col_abs,
                            end_row_abs,
                            end_col_abs,
                        },
                        Some(sid),
                    ),
                    other => (other, None),
                };
                let reference =
                    store.reconstruct_reference_type_for_eval(&compact, sheet_registry(context));
                visitor(context, classify(&reference), key)?;
            }
            AstNodeData::UnaryOp { expr_id, .. } => stack.push(Frame::Node(*expr_id)),
            AstNodeData::BinaryOp {
                left_id, right_id, ..
            } => {
                stack.push(Frame::Node(*right_id));
                stack.push(Frame::Node(*left_id));
            }
            AstNodeData::Function { name_id, .. } => {
                let name_id = *name_id;
                let fn_name = store.resolve_ast_string(name_id);
                if projects_criteria(fn_name, store.get_args(id).map_or(0, <[_]>::len))
                    && let Some(extra) = arena_projection(store, sheet_registry(context), id)
                {
                    visitor(context, classify(&extra), None)?;
                }
                let fn_name = data_store(context).resolve_ast_string(name_id);
                if is_named_call(context, fn_name)
                    && !local_scopes
                        .iter()
                        .rev()
                        .any(|scope| scope.contains(&fn_name.to_ascii_uppercase()))
                {
                    let called_name = fn_name.to_owned();
                    visitor(context, SemanticReference::Name(&called_name), None)?;
                }
                let store = data_store(context);
                let fn_name = store.resolve_ast_string(name_id);
                let args = store.get_args(id).unwrap_or(&[]);
                match local_binding_style(context, fn_name, args.len()) {
                    LocalBindingStyle::LocalBindingPairs
                        if args.len() >= 3 && args.len() % 2 == 1 =>
                    {
                        local_scopes.push(FxHashSet::default());
                        stack.push(Frame::ExitScope);
                        stack.push(Frame::Node(args[args.len() - 1]));
                        for pair_idx in (0..args.len() - 1).step_by(2).rev() {
                            if let Some(AstNodeData::Reference { ref_type, .. }) =
                                store.get_node(args[pair_idx])
                                && let CompactRefType::NamedRange(local_name_id) =
                                    *store.compact_ref(*ref_type)
                            {
                                stack.push(Frame::AddBinding(local_name_id));
                            }
                            stack.push(Frame::Node(args[pair_idx + 1]));
                        }
                    }
                    LocalBindingStyle::LambdaParameters => {
                        if let Some(&body) = args.last() {
                            let mut scope = FxHashSet::default();
                            for &param_id in &args[..args.len().saturating_sub(1)] {
                                if let Some(AstNodeData::Reference { ref_type, .. }) =
                                    store.get_node(param_id)
                                    && let CompactRefType::NamedRange(param_name_id) =
                                        *store.compact_ref(*ref_type)
                                {
                                    scope.insert(
                                        store
                                            .resolve_ast_string(param_name_id)
                                            .to_ascii_uppercase(),
                                    );
                                }
                            }
                            local_scopes.push(scope);
                            stack.push(Frame::ExitScope);
                            stack.push(Frame::Node(body));
                        }
                    }
                    _ => {
                        stack.extend(args.iter().rev().copied().map(Frame::Node));
                    }
                }
            }
            AstNodeData::Array { .. } => {
                if let Some((_, _, elems)) = store.get_array_elems(id) {
                    stack.extend(elems.iter().rev().copied().map(Frame::Node));
                }
            }
            AstNodeData::Literal(_) | AstNodeData::Omitted => {}
        }
    }
    Ok(())
}

fn missing_ast_error() -> ExcelError {
    ExcelError::new(ExcelErrorKind::Value).with_message("Missing interned formula AST")
}

#[cfg(test)]
mod tests {
    use super::*;
    use formualizer_parse::parse;

    #[derive(Default)]
    struct Seen(Vec<String>);

    fn no_bindings(_: &Seen, _: &str, _: usize) -> LocalBindingStyle {
        LocalBindingStyle::None
    }

    fn record(seen: &mut Seen, reference: SemanticReference<'_>) -> Result<(), ExcelError> {
        let label = match reference {
            SemanticReference::Cell(cell) => format!(
                "cell:{:?}:{}:{}:{}:{}",
                cell.sheet, cell.row, cell.col, cell.row_abs, cell.col_abs
            ),
            SemanticReference::FiniteRange(range) => format!(
                "finite:{:?}:{:?}:{}:{}:{}:{}",
                range.sheet,
                range.finite_bounds(),
                range.start_row_abs,
                range.start_col_abs,
                range.end_row_abs,
                range.end_col_abs
            ),
            SemanticReference::OpenRange(range) => format!(
                "open:{:?}:{:?}:{:?}:{:?}:{:?}",
                range.sheet, range.start_row, range.start_col, range.end_row, range.end_col
            ),
            SemanticReference::Name(name) => format!("name:{name}"),
            SemanticReference::Table(table) => format!("table:{}", table.name),
            SemanticReference::ExternalSource(external) => format!("external:{}", external.raw),
            SemanticReference::ThreeDimensional(_) => "3d".to_string(),
            SemanticReference::Unsupported(_) => "unsupported".to_string(),
        };
        seen.0.push(label);
        Ok(())
    }

    #[test]
    fn classifies_in_source_order_without_expanding_ranges() {
        let ast = parse(
            "=SUM($A1,Sheet2!B$2,$C3:D$4,A1:A,A:A,1:1,NamedThing,Table1[#Data],[book]Sheet!A1,Sheet1:Sheet3!E5)",
        )
        .unwrap();
        let mut seen = Seen::default();
        visit_tree_references(&ast, &mut seen, no_bindings, record).unwrap();

        assert_eq!(seen.0.len(), 10);
        assert!(seen.0[0].starts_with("cell:Current:1:1:false:true"));
        assert!(seen.0[1].starts_with("cell:Name(\"Sheet2\"):2:2:true:false"));
        assert_eq!(
            seen.0[2],
            "finite:Current:Some((3, 3, 4, 4)):false:true:true:false"
        );
        assert!(seen.0[3].starts_with("open:Current:Some(1):Some(1):None:Some(1)"));
        assert!(seen.0[6].starts_with("name:NamedThing"));
        assert!(seen.0[7].starts_with("table:Table1"));
        assert!(seen.0[8].starts_with("external:"));
        assert_eq!(seen.0[9], "3d");
    }

    #[test]
    fn finite_range_helpers_expose_reversal_and_saturating_area() {
        let ast = ASTNode::new(
            ASTNodeType::Reference {
                original: "D4:B2".into(),
                reference: ReferenceType::range(None, Some(4), Some(4), Some(2), Some(2)),
            },
            None,
        );
        let mut observed = None;
        fn capture(
            observed: &mut Option<(bool, Option<u64>)>,
            reference: SemanticReference<'_>,
        ) -> Result<(), ExcelError> {
            let SemanticReference::FiniteRange(range) = reference else {
                panic!("expected finite range")
            };
            *observed = Some((range.is_reversed(), range.saturating_area()));
            Ok(())
        }
        fn none(_: &Option<(bool, Option<u64>)>, _: &str, _: usize) -> LocalBindingStyle {
            LocalBindingStyle::None
        }
        visit_tree_references(&ast, &mut observed, none, capture).unwrap();
        assert_eq!(observed, Some((true, Some(1))));
    }

    #[test]
    fn finite_range_area_uses_u64_at_and_above_u32_boundary() {
        fn capture(
            observed: &mut Option<u64>,
            reference: SemanticReference<'_>,
        ) -> Result<(), ExcelError> {
            let SemanticReference::FiniteRange(range) = reference else {
                panic!("expected finite range")
            };
            *observed = range.saturating_area();
            Ok(())
        }
        fn none(_: &Option<u64>, _: &str, _: usize) -> LocalBindingStyle {
            LocalBindingStyle::None
        }

        for (formula, expected) in [
            ("=A1:FLA983055", 4_294_967_295),
            ("=A1:XFD262144", 4_294_967_296),
            ("=A1:XFD1048576", 17_179_869_184),
        ] {
            let ast = parse(formula).unwrap();
            let mut observed = None;
            visit_tree_references(&ast, &mut observed, none, capture).unwrap();
            assert_eq!(observed, Some(expected), "{formula}");
        }
    }

    #[test]
    fn static_reference_accepts_whole_rows_and_columns_only() {
        let whole_row = ReferenceType::range(None, Some(1), None, Some(12), None);
        let reversed_whole_row = ReferenceType::range(None, Some(5), None, Some(1), None);
        let whole_col = ReferenceType::range(None, None, Some(1), None, Some(3));
        let reversed_whole_col = ReferenceType::range(None, None, Some(3), None, Some(1));
        let half_open_col_tail = ReferenceType::range(None, Some(5), Some(1), None, Some(1));
        let half_open_col_head = ReferenceType::range(None, None, Some(1), Some(10), Some(1));
        let half_open_row_tail = ReferenceType::range(None, Some(2), Some(2), Some(2), None);
        let half_open_row_head = ReferenceType::range(None, Some(2), None, Some(2), Some(4));
        let fully_open = ReferenceType::range(None, None, None, None, None);

        for (reference, expect_whole_rows, expect_whole_cols, expect_static) in [
            (ReferenceType::cell(None, 3, 2), false, false, true),
            (
                ReferenceType::range(None, Some(1), Some(1), Some(5), Some(3)),
                false,
                false,
                true,
            ),
            (whole_row, true, false, true),
            (reversed_whole_row, true, false, true),
            (whole_col, false, true, true),
            (reversed_whole_col, false, true, true),
            (half_open_col_tail, false, false, false),
            (half_open_col_head, false, false, false),
            (half_open_row_tail, false, false, false),
            (half_open_row_head, false, false, false),
            (fully_open, false, false, false),
            (
                ReferenceType::NamedRange("MyName".into()),
                false,
                false,
                false,
            ),
            (
                ReferenceType::Range3D {
                    sheet_first: "S1".into(),
                    sheet_last: "S3".into(),
                    start_row: Some(1),
                    start_col: Some(1),
                    end_row: Some(5),
                    end_col: Some(3),
                    start_row_abs: false,
                    start_col_abs: false,
                    end_row_abs: false,
                    end_col_abs: false,
                },
                false,
                false,
                false,
            ),
        ] {
            assert_eq!(
                is_static_reference(&reference),
                expect_static,
                "{reference:?}"
            );
            if let SemanticReference::OpenRange(range) = classify(&reference) {
                assert_eq!(range.is_whole_rows(), expect_whole_rows, "{reference:?}");
                assert_eq!(range.is_whole_columns(), expect_whole_cols, "{reference:?}");
            }
        }

        // Parsed tree and arena forms match the predicate too, including
        // binary `:` endpoints (which `combine_references` requires to be
        // finite cells/ranges, never whole-row/whole-column open ranges).
        let mut sheet_registry = SheetRegistry::new();
        sheet_registry.id_for("Sheet1");
        let mut store = DataStore::default();
        for (formula, expected) in [
            // Direct static references (cells, finite ranges, whole rows/columns).
            ("=A1", true),
            ("=A1:B2", true),
            ("=1:12", true),
            ("=$1:$5", true),
            ("=(1:5)", true),
            ("=A:C", true),
            ("=$A:$A", true),
            ("=(A:C)", true),
            ("=Sheet1!1:5", true),
            // Binary `:` with finite endpoints (positive controls).
            ("=G1:G9:H2", true),
            ("=A5:(A1:B2)", true),
            ("=(A1:B2):A5", true),
            ("=(A1:B2):(C3:D4)", true),
            // Binary `:` with whole-row or whole-column endpoints must stay rejected.
            ("=A5:(1:5)", false),
            ("=(1:5):A5", false),
            ("=(1:5):(2:6)", false),
            ("=B2:(A:C)", false),
            ("=(A:C):B2", false),
            ("=(A:C):(D:F)", false),
            ("=(1:5):(A:C)", false),
            // Non-whole open ranges and names stay conservative.
            ("=A5:A", false),
            ("=A:A10", false),
            ("=B2:2", false),
            ("=MyName", false),
            ("=A1:MyName", false),
        ] {
            let ast = parse(formula).unwrap();
            assert_eq!(is_static_tree_reference(&ast), expected, "tree: {formula}");
            let ast_id = store.store_ast(&ast, &sheet_registry);
            assert_eq!(
                is_static_arena_reference(ast_id, &store, &sheet_registry),
                expected,
                "arena: {formula}"
            );
        }
    }
}
