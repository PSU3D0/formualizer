#![cfg(feature = "xlsx-recalc")]
//! Runs in its own process so displacing a global builtin in the function
//! registry cannot race the other external-link tests.

mod support {
    pub mod source_xlsx;
}

use formualizer_common::{ExcelError, LiteralValue};
use formualizer_eval::function::Function;
use formualizer_eval::function_registry;
use formualizer_eval::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_workbook::{IoError, XlsxRecalculateOptions, recalculate_xlsx_bytes};
use std::sync::Arc;
use support::source_xlsx::*;

const LINK_REL: &str =
    "http://schemas.openxmlformats.org/officeDocument/2006/relationships/externalLink";
const LINK_TYPE: &str =
    "application/vnd.openxmlformats-officedocument.spreadsheetml.externalLink+xml";
const LINK_PATH_REL: &str =
    "http://schemas.openxmlformats.org/officeDocument/2006/relationships/externalLinkPath";

type Cached<'a> = (&'a str, &'a str, &'a str);

fn book_link(sheets: &[&str], data: Option<&[(u32, bool, &[Cached<'_>])]>) -> String {
    let names: String = sheets
        .iter()
        .map(|s| format!("<sheetName val=\"{}\"/>", quick_xml::escape::escape(*s)))
        .collect();
    let data = data.map_or(String::new(), |sheets| {
        let body: String = sheets
            .iter()
            .map(|(id, refresh_error, cells)| {
                let mut rows: std::collections::BTreeMap<u32, String> = Default::default();
                for (r, t, v) in cells.iter() {
                    let row: u32 = r
                        .trim_start_matches(|c: char| c.is_ascii_alphabetic())
                        .parse()
                        .unwrap();
                    let t = if t.is_empty() {
                        String::new()
                    } else {
                        format!(" t=\"{t}\"")
                    };
                    rows.entry(row).or_default().push_str(&format!(
                        "<cell r=\"{r}\"{t}><v>{}</v></cell>",
                        quick_xml::escape::escape(*v)
                    ));
                }
                let rows: String = rows
                    .iter()
                    .map(|(r, cells)| format!("<row r=\"{r}\">{cells}</row>"))
                    .collect();
                let error = if *refresh_error {
                    " refreshError=\"1\""
                } else {
                    ""
                };
                format!("<sheetData sheetId=\"{id}\"{error}>{rows}</sheetData>")
            })
            .collect();
        format!("<sheetDataSet>{body}</sheetDataSet>")
    });
    format!(
        "<externalLink xmlns=\"{MAIN}\"><externalBook xmlns:r=\"{OFFICE}\" r:id=\"rId1\"><sheetNames>{names}</sheetNames>{data}</externalBook></externalLink>"
    )
}

fn with_links(bytes: &[u8], links: &[String]) -> Vec<u8> {
    let mut parts = unpack(bytes);
    let mut refs = String::new();
    let mut rels = String::new();
    let mut types = String::new();
    for (i, xml) in links.iter().enumerate() {
        let n = i + 1;
        parts.insert(format!("xl/externalLinks/externalLink{n}.xml"), xml.clone());
        parts.insert(
            format!("xl/externalLinks/_rels/externalLink{n}.xml.rels"),
            format!("<Relationships xmlns=\"{RELS}\"><Relationship Id=\"rId1\" Type=\"{LINK_PATH_REL}\" Target=\"file:///C:/Data/Source{n}.xlsx\" TargetMode=\"External\"/></Relationships>"),
        );
        refs.push_str(&format!("<externalReference r:id=\"rIdLink{n}\"/>"));
        rels.push_str(&format!(
            "<Relationship Id=\"rIdLink{n}\" Type=\"{LINK_REL}\" Target=\"externalLinks/externalLink{n}.xml\"/>"
        ));
        types.push_str(&format!(
            "<Override PartName=\"/xl/externalLinks/externalLink{n}.xml\" ContentType=\"{LINK_TYPE}\"/>"
        ));
    }
    let parts = edit(
        parts,
        "xl/workbook.xml",
        "</sheets>",
        &format!("</sheets><externalReferences>{refs}</externalReferences>"),
    );
    let parts = edit(
        parts,
        WB_RELS,
        "</Relationships>",
        &format!("{rels}</Relationships>"),
    );
    let parts = edit(parts, TYPES, "</Types>", &format!("{types}</Types>"));
    pack(&parts)
}

struct HostSum;
impl Function for HostSum {
    fn name(&self) -> &'static str {
        "SUM"
    }
    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        Ok(CalcValue::Scalar(LiteralValue::Number(0.0)))
    }
}

#[test]
fn rejected_recalculation_does_not_overwrite_host_builtin_override() {
    formualizer_eval::builtins::load_builtins();
    function_registry::register_function(Arc::new(HostSum));
    let (_, before) = function_registry::resolve_with_epoch("", "SUM").unwrap();
    assert!(!before.semantics.trusted_builtin);

    let names = concat!(
        "<definedName name=\"CurrentCase\">Assumptions!$E$1</definedName>",
        "<definedName name=\"CurrentCase\" localSheetId=\"1\">[1]Source!$A$1</definedName>",
    );
    let link = book_link(&["Source"], Some(&[(0, false, &[("A1", "", "9")])]));
    let bytes = with_links(
        &book(
            &[
                Ws::new(
                    "Assumptions",
                    vec![num("A1", 7.0), num("C1", 42.0), num("E1", 3.0)],
                ),
                Ws::new(
                    "Other",
                    vec![formula("A3", "SUM(OFFSET(A1,,,,CurrentCase))")],
                ),
            ],
            names,
        ),
        &[link],
    );

    match recalculate_xlsx_bytes(&bytes, XlsxRecalculateOptions::default()) {
        Err(IoError::Unsupported { feature, .. }) => {
            assert_eq!(feature, "OFFSET over an external reference");
        }
        other => panic!("expected OFFSET refusal, got {other:?}"),
    }

    let (_, after) = function_registry::resolve_with_epoch("", "SUM").unwrap();
    assert!(
        !after.semantics.trusted_builtin,
        "external-link admission must not overwrite a host function override"
    );
}
