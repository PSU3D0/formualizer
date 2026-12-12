//! External workbook link XML builders shared across external-link
//! integration tests.
#![allow(dead_code)]

use super::source_xlsx::{MAIN, OFFICE, RELS, TYPES, WB_RELS, edit, pack, unpack};

pub const LINK_REL: &str =
    "http://schemas.openxmlformats.org/officeDocument/2006/relationships/externalLink";
pub const LINK_TYPE: &str =
    "application/vnd.openxmlformats-officedocument.spreadsheetml.externalLink+xml";
pub const LINK_PATH_REL: &str =
    "http://schemas.openxmlformats.org/officeDocument/2006/relationships/externalLinkPath";

/// One cached cell: `(A1, t, v)`; `t` is `""` for a number.
pub type Cached<'a> = (&'a str, &'a str, &'a str);

/// An `externalBook` link listing `sheets`, with one `sheetData` per
/// `(sheetId, refreshError, cells)` entry; `None` omits the `sheetDataSet`.
pub fn book_link(sheets: &[&str], data: Option<&[(u32, bool, &[Cached<'_>])]>) -> String {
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

/// Attach link parts (`[1]`, `[2]`, ... in order) to a workbook.
pub fn with_links(bytes: &[u8], links: &[String]) -> Vec<u8> {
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
