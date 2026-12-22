//! Compatibility parsing of defined-name literals and absolute ranges.
//! Formula text is assembled before trimming, preserving XML entity whitespace.
use crate::backends::defined_names::{Bounds, range_address};
use crate::traits::{DefinedName, DefinedNameDefinition, DefinedNameScope};
use crate::xml_compat::AttributeExt as _;
use formualizer_common::LiteralValue;
use quick_xml::{
    Reader as XmlReader,
    events::{BytesRef, BytesStart},
    name::QName,
};
use std::{collections::HashSet, io::BufRead};

pub(crate) struct NameParsing;
impl NameParsing {
    pub(crate) fn convert_defined_name(
        name: &str,
        raw_formula: &str,
        local_sheet_id: Option<usize>,
        sheet_names: &[String],
    ) -> Option<DefinedName> {
        let mut trimmed = raw_formula.trim();
        if let Some(rest) = trimmed.strip_prefix('=') {
            trimmed = rest.trim();
        }
        if trimmed.is_empty() {
            return None;
        }
        let scope_sheet = local_sheet_id.and_then(|idx| sheet_names.get(idx).cloned());
        if local_sheet_id.is_some() && scope_sheet.is_none() {
            return None;
        }
        let literal = trimmed
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite())
            .map(LiteralValue::Number)
            .or_else(|| {
                let ast = formualizer_parse::parser::parse(format!("={trimmed}")).ok()?;
                match ast.node_type {
                    formualizer_parse::parser::ASTNodeType::Literal(value) => Some(value),
                    _ => None,
                }
            });
        let definition = match literal {
            Some(value) => DefinedNameDefinition::Literal { value },
            None => DefinedNameDefinition::Range {
                address: range_address(trimmed, scope_sheet.as_deref(), Bounds::Preserve)?,
            },
        };
        Some(DefinedName {
            name: name.to_owned(),
            scope: if scope_sheet.is_some() {
                DefinedNameScope::Sheet
            } else {
                DefinedNameScope::Workbook
            },
            scope_sheet,
            definition,
        })
    }

    pub(crate) fn decode_attr<R: BufRead>(
        reader: &XmlReader<R>,
        start: &BytesStart<'_>,
        key: &[u8],
    ) -> Option<String> {
        start
            .attributes()
            .filter_map(Result::ok)
            .find(|attr| attr.key == QName(key))
            .and_then(|attr| {
                attr.decoded_without_normalization(reader.decoder())
                    .ok()
                    .map(|v| v.into_owned())
            })
    }

    pub(crate) fn append_xml_entity(
        entity: &BytesRef<'_>,
        buffer: &mut String,
    ) -> Result<(), quick_xml::Error> {
        let decoded = entity.decode()?;
        match decoded.as_ref() {
            "lt" => buffer.push('<'),
            "gt" => buffer.push('>'),
            "amp" => buffer.push('&'),
            "apos" => buffer.push('\''),
            "quot" => buffer.push('"'),
            _ => {
                if let Some(ch) = entity.resolve_char_ref()? {
                    buffer.push(ch);
                } else {
                    return Err(quick_xml::Error::Escape(
                        quick_xml::escape::EscapeError::UnrecognizedEntity(
                            0..0,
                            format!("&{decoded};"),
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn fallback_defined_names(
        names: &[(String, String)],
        sheet_names: &[String],
    ) -> Vec<DefinedName> {
        let mut out = Vec::new();
        let mut seen: HashSet<(DefinedNameScope, Option<String>, String)> = HashSet::new();
        for (name, formula) in names {
            if let Some(converted) = Self::convert_defined_name(name, formula, None, sheet_names) {
                let key = (
                    converted.scope.clone(),
                    converted.scope_sheet.clone(),
                    converted.name.clone(),
                );
                if seen.insert(key) {
                    out.push(converted);
                }
            }
        }
        out
    }
}
