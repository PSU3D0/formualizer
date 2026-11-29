//! Errors that can be determined from the immutable workbook snapshot.
use super::super::{
    FormulaTextTransform, IoError, SheetPlan, XlsxRecalculateOptions, checkpoint, sheet,
};
use formualizer_parse::parser::{ASTNode, ASTNodeType, BinaryOperator, ReferenceType, parse};

pub(in crate::xlsx::recalculate) fn lowered_texts(
    plan: &SheetPlan,
    name_is_bound: impl Fn(&str) -> bool,
    options: &XlsxRecalculateOptions,
) -> Result<Vec<FormulaTextTransform>, IoError> {
    let mut out = Vec::new();
    for cell in &plan.cells {
        checkpoint(&options.cancel)?;
        if cell.formula_kind != "normal" {
            continue;
        }
        let formula = cell.formula_text.trim();
        let expression = formula.strip_prefix('=').unwrap_or(formula);
        let bare_identifier = expression.starts_with(|c: char| c.is_alphabetic() || c == '_')
            && expression
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.'));
        let possible_intersection = expression.contains(':') && expression.contains(' ');
        if !bare_identifier && !possible_intersection {
            continue;
        }
        if crate::xlsx::xml::plain_coord(expression).is_some() {
            continue;
        }
        let Ok(ast) = parse(format!("={expression}")) else {
            continue;
        };
        let token = match &ast.node_type {
            ASTNodeType::Reference {
                reference: ReferenceType::NamedRange(name),
                ..
            } if bare_identifier && !name_is_bound(name) => {
                // An absent name in this snapshot has no dependencies. A
                // pending name would make it opaque to cache invalidation.
                "#NAME?"
            }
            ASTNodeType::BinaryOp {
                op: BinaryOperator::Intersection,
                left,
                right,
            } if local_rect(left)
                .zip(local_rect(right))
                .is_some_and(|(a, b)| !a.intersects(b)) =>
            {
                // Disjoint local ranges return #NULL! without reading cells.
                "#NULL!"
            }
            _ => continue,
        };
        let raw = &plan.data[cell.formula_open.end..cell.formula_end];
        let Some(close) = raw.iter().rposition(|b| *b == b'<') else {
            continue;
        };
        out.push(FormulaTextTransform {
            span: cell.formula_open.end..cell.formula_open.end + close,
            text: token.into(),
        });
    }
    Ok(out)
}

fn local_rect(ast: &ASTNode) -> Option<sheet::SourceRect> {
    let ASTNodeType::Reference { reference, .. } = &ast.node_type else {
        return None;
    };
    match reference {
        ReferenceType::Cell {
            sheet: None,
            row,
            col,
            ..
        } => Some(sheet::SourceRect {
            first_row: *row,
            first_col: *col,
            last_row: *row,
            last_col: *col,
        }),
        ReferenceType::Range {
            sheet: None,
            start_row: Some(r1),
            start_col: Some(c1),
            end_row: Some(r2),
            end_col: Some(c2),
            ..
        } => Some(sheet::SourceRect {
            first_row: *r1.min(r2),
            first_col: *c1.min(c2),
            last_row: *r1.max(r2),
            last_col: *c1.max(c2),
        }),
        _ => None,
    }
}
