use super::*;
use crate::xlsx::{
    options::is_safety,
    package::{ConsumptionBudget, read_selected},
};
use std::io::{Read, Seek};
use zip::ZipArchive;

#[cfg(all(test, feature = "xlsx-recalc"))]
use crate::test_source_xlsx as source_xlsx;

#[cfg(all(test, feature = "xlsx-recalc"))]
#[test]
fn direct_compressed_request_falls_back_for_cached_sources() {
    use crate::{CalamineAdapter, SpreadsheetReader};
    use formualizer_eval::engine::ingest::EngineLoadStream;
    use formualizer_eval::engine::{Engine, EvalConfig, FormulaPlaneMode};
    use source_xlsx::*;
    let bytes = book(&[Ws::new("Sheet1", vec![formula("A1", "[1]Data!A1")])], "");
    let mut parts = unpack(&bytes);
    parts.insert("xl/externalLinks/externalLink1.xml".into(), format!("<externalLink xmlns=\"{MAIN}\"><externalBook xmlns:r=\"{OFFICE}\" r:id=\"rId1\"><sheetNames><sheetName val=\"Data\"/></sheetNames><sheetDataSet><sheetData sheetId=\"0\"><row r=\"1\"><cell r=\"A1\"><v>7</v></cell></row></sheetData></sheetDataSet></externalBook></externalLink>"));
    let parts = edit(
        parts,
        "xl/workbook.xml",
        "</sheets>",
        "</sheets><externalReferences><externalReference r:id=\"rIdLink\"/></externalReferences>",
    );
    let parts = edit(
        parts,
        WB_RELS,
        "</Relationships>",
        &format!(
            "<Relationship Id=\"rIdLink\" Type=\"{OFFICE}/externalLink\" Target=\"externalLinks/externalLink1.xml\"/></Relationships>"
        ),
    );
    let parts = edit(
        parts,
        TYPES,
        "</Types>",
        &format!(
            "<Override PartName=\"/xl/externalLinks/externalLink1.xml\" ContentType=\"{LINK_CONTENT_TYPE}\"/></Types>"
        ),
    );
    let mut adapter = CalamineAdapter::open_bytes(pack(&parts)).unwrap();
    let snapshot = adapter.cached_external_link_values().unwrap();
    let mut engine = Engine::new(
        crate::workbook::WBResolver::default().with_external_values(snapshot.values.clone()),
        EvalConfig {
            arrow_storage_enabled: true,
            delta_overlay_enabled: true,
            write_formula_overlay_enabled: true,
            ..Default::default()
        },
    );
    for name in snapshot.values.scalar_names() {
        engine.define_source_scalar(name, Some(0)).unwrap();
    }
    // Construction normalizes this legacy knob; set it afterwards to exercise
    // the adapter's cached-source fallback for an explicit direct request.
    engine.config.formula_plane_mode = FormulaPlaneMode::AuthoritativeExperimental;
    adapter.stream_into_engine(&mut engine).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(7.0))
    );
}

#[cfg(all(test, feature = "xlsx-recalc"))]
#[test]
fn cache_parser_classifies_resource_and_cancel_errors_at_origin() {
    let body = format!(
        "<externalLink xmlns=\"{}\"><externalBook><sheetNames><sheetName val=\"Data\"/></sheetNames><sheetDataSet><sheetData sheetId=\"0\"><row r=\"1\"><cell r=\"A1\"><v>7</v></cell></row></sheetData></sheetDataSet></externalBook></externalLink>",
        xml::MAIN
    );
    let mut options = CacheOptions::default();
    options.limits.max_cells = 0;
    let error = parse_part(body.as_bytes(), "cache", &options, &mut 0)
        .err()
        .unwrap();
    assert!(is_safety(&error), "{error}");
    let cancel = crate::CancelToken::new();
    cancel.cancel();
    options.cancel = Some(cancel);
    let error = parse_part(body.as_bytes(), "cache", &options, &mut 0)
        .err()
        .unwrap();
    assert!(is_safety(&error), "{error}");
    let error = parse_part(b"<invalid/>", "cache", &CacheOptions::default(), &mut 0)
        .err()
        .unwrap();
    assert!(
        !is_safety(&error),
        "semantic invalidity remains best effort"
    );
}

#[cfg(all(test, feature = "xlsx-recalc"))]
#[test]
fn absolute_local_leaf_classifies_definitions() {
    for text in [
        "Assumptions!$E$1",
        "Assumptions!$E$1+0",
        "0.05",
        "{1,2}",
        "Assumptions!$A:$A",
    ] {
        let ast = parse_formula(text);
        assert!(
            absolute_local_leaf(text, ast.as_ref()),
            "expected leaf: {text}"
        );
    }
    for text in [
        "Assumptions!E1",
        "Sheet1:Sheet3!$A$1",
        "SUM(A1)",
        "Rate*2",
        "[1]Source!$A$1",
        "Table1[Col]",
        "1+",
    ] {
        let ast = parse_formula(text);
        assert!(
            !absolute_local_leaf(text, ast.as_ref()),
            "expected non-leaf: {text}"
        );
    }
}

#[cfg(all(test, feature = "xlsx-recalc"))]
#[test]
fn proven_local_enforces_scope_calls_and_leaves() {
    use formualizer_eval::function::Function;
    use formualizer_eval::function_registry;

    struct HostWidth697;
    impl Function for HostWidth697 {
        fn name(&self) -> &'static str {
            "HostWidth697"
        }
        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [formualizer_eval::traits::ArgumentHandle<'a, 'b>],
            _ctx: &dyn formualizer_eval::traits::FunctionContext<'b>,
        ) -> Result<formualizer_eval::traits::CalcValue<'b>, ExcelError> {
            Ok(formualizer_eval::traits::CalcValue::Scalar(
                LiteralValue::Number(1.0),
            ))
        }
    }

    formualizer_eval::builtins::load_builtins();
    function_registry::register_function(Arc::new(HostWidth697));
    function_registry::register_alias("", "MyLen697", "", "LEN");
    function_registry::register_alias("", "HostInd697", "", "INDIRECT");

    let build = |defs: &[(&str, &str, Option<usize>)]| -> LocalNames {
        let names: Vec<(String, String, Option<usize>)> = defs
            .iter()
            .map(|(n, t, s)| ((*n).to_owned(), (*t).to_owned(), *s))
            .collect();
        let parsed: Vec<Option<ASTNode>> = names.iter().map(|(_, t, _)| parse_formula(t)).collect();
        LocalNames::new(&names, &parsed)
    };
    let check = |local_names: &LocalNames, formula: &str, sheet: usize| -> bool {
        let ast = parse_formula(formula).expect("formula parses");
        local_names.proven_local(formula, &ast, sheet)
    };

    let base = build(&[
        ("CurrentCase", "Assumptions!$E$1", None),
        ("CurrentCase", "[1]Source!$A$1", Some(1)),
    ]);
    for formula in [
        "SUM(OFFSET(A1,,,,CurrentCase))",
        "SUM(OFFSET(A1,,,,currentcase))",
        "SUM(OFFSET(A1,,,,CURRENTCASE))",
    ] {
        assert!(check(&base, formula, 0), "Assumptions: {formula}");
        assert!(!check(&base, formula, 1), "Other: {formula}");
    }
    assert!(!check(&base, "SUM(OFFSET(A1,,,,Other!CurrentCase))", 0));

    let unicode_link = build(&[
        ("CurrentCase", "Assumptions!$E$1", None),
        ("CurrentCase", "[1]Source!$A$1", Some(1)),
        ("Cäse", "[1]Source!$A$1", None),
    ]);
    assert!(!check(
        &unicode_link,
        "SUM(OFFSET(A1,,,,CurrentCase+CÄse))",
        0
    ));
    // Positive Unicode folding: ASCII folding would find no candidate for `CÄse`.
    let unicode_leaf = build(&[("Cäse", "Assumptions!$E$1", None)]);
    assert!(check(&unicode_leaf, "ROW(CÄse)", 0));
    // Negative Unicode folding: a local leaf `CÄse` beside a linked workbook `Cäse`
    // must still fail; ASCII folding would miss the workbook definition.
    let unicode_shadow = build(&[("CÄse", "5", Some(0)), ("Cäse", "[1]Source!$A$1", None)]);
    assert!(!check(&unicode_shadow, "ROW(CÄse)", 0));
    assert!(!check(
        &base,
        "SUM(OFFSET(A1,,,,CurrentCase))+[1]Source!A1",
        0
    ));
    assert!(check(
        &base,
        "LET(CurrentCase,Assumptions!$C$1,SUM(OFFSET(A1,,,,CurrentCase)))",
        0
    ));
    assert!(!check(
        &base,
        "_xlfn.LET(CurrentCase,Assumptions!$C$1,SUM(OFFSET(A1,,,,CurrentCase)))",
        0
    ));
    assert!(!check(
        &base,
        "LET(_xlpm.w,1,SUM(OFFSET(A1,,,,CurrentCase)))",
        0
    ));

    let with_lambda = build(&[
        ("CurrentCase", "Assumptions!$E$1", None),
        ("CurrentCase", "[1]Source!$A$1", Some(1)),
        ("WidthFn", "LAMBDA(x,1)", None),
        ("_xlfn.WidthFn", "_xlfn.LAMBDA(_xlpm.x,1)", None),
    ]);
    assert!(!check(&with_lambda, "OFFSET(A1,,,,WidthFn(0))", 0));
    assert!(!check(&with_lambda, "OFFSET(A1,,,,_xlfn.WidthFn(0))", 0));

    assert!(!check(&base, "OFFSET(A1,,,,HostWidth697())", 0));
    assert!(!check(&base, "OFFSET(A1,,,,MyLen697(\"abc\"))", 0));
    assert!(!check(&base, "ROW(HostInd697(\"A1\"))", 0));
    assert!(!check(&base, "ROW(INDIRECT(\"A1\"))", 0));

    let with_link_value = build(&[
        ("CurrentCase", "Assumptions!$E$1", None),
        ("CurrentCase", "[1]Source!$A$1", Some(1)),
        ("LinkValue", "[1]Source!$A$1", None),
    ]);
    assert!(!check(
        &with_link_value,
        "OFFSET(A1,,,,_xlfn.INDIRECT(\"LinkValue\"))",
        0
    ));

    let wb_linked_local_leaf = build(&[("Rate", "[1]Source!$A$1", None), ("Rate", "5", Some(1))]);
    assert!(!check(&wb_linked_local_leaf, "ROW(Rate)", 1));

    let rel = build(&[("Rel", "Assumptions!E1", None)]);
    assert!(!check(&rel, "ROW(Rel)", 0));
    assert!(!check(&base, "ROW(Missing)", 0));

    let dup_leaves = build(&[("Dup", "5", None), ("Dup", "6", None)]);
    assert!(check(&dup_leaves, "ROW(Dup)", 0));

    let dup_mixed_a = build(&[("Dup", "5", None), ("Dup", "[1]Source!$A$1", None)]);
    let dup_mixed_b = build(&[("Dup", "[1]Source!$A$1", None), ("Dup", "5", None)]);
    assert!(!check(&dup_mixed_a, "ROW(Dup)", 0));
    assert!(!check(&dup_mixed_b, "ROW(Dup)", 0));
}

/// Read-only values cached in an XLSX package for linked workbooks.
/// Constructed only by workbook readers; linked files are never opened.
pub struct CachedExternalLinkValues {
    pub(crate) values: Arc<ExternalValues>,
    pub(crate) indices: Vec<usize>,
    pub(crate) refused_formulas: HashMap<(String, u32, u32), String>,
    pub(crate) refused_names: HashSet<String>,
    pub(crate) skipped_names: Vec<String>,
}

fn read_part<R: Read + Seek>(
    archive: &mut ZipArchive<R>,
    part: &str,
    options: &CacheOptions,
    budget: &mut ConsumptionBudget,
) -> Result<Vec<u8>, IoError> {
    // An absent semantic cache description remains unavailable. Once a
    // selected payload is read, all safety/I/O failures are terminal.
    // Preserve decoded-name membership: ZIP 9's index_for_name first prefers
    // raw bytes, which is not the same lookup when Unicode path extras exist.
    let present = (|| -> Result<bool, zip::result::ZipError> {
        for name in archive.file_names() {
            if name? == part {
                return Ok(true);
            }
        }
        Ok(false)
    })()
    .map_err(|error| {
        budget.fail();
        IoError::from_backend("zip", error)
    })?;
    if !present {
        return Err(malformed(part));
    }
    read_selected(archive, part, options, budget)
}

fn read_links(
    reader: impl Read + Seek,
    options: &CacheOptions,
    budget: &mut ConsumptionBudget,
) -> Result<Links, IoError> {
    budget.check()?;
    let mut archive = ZipArchive::new(reader).map_err(|error| {
        budget.fail();
        IoError::from_backend("zip", error)
    })?;
    let name_count = archive
        .file_names()
        .collect::<Result<HashSet<_>, _>>()
        .map_err(|error| {
            budget.fail();
            IoError::from_backend("zip", error)
        })?
        .len();
    if archive.len() > options.limits.max_entries || name_count != archive.len() {
        return Err(crate::xlsx::options::resource(
            options,
            "external link package entry limit or duplicate entry",
            "XLSX package",
        ));
    }
    let rels = read_part(&mut archive, "xl/_rels/workbook.xml.rels", options, budget)?;
    let mut targets = HashMap::new();
    xml::walk(&rels, options, |path, node| {
        if xml::path_is(path, xml::RELS, &["Relationships", "Relationship"])
            && matches!(node.kind, xml::Kind::Open { .. })
            && node.value("Type") == Some(LINK_RELATIONSHIP)
            && node.value("TargetMode") != Some("External")
        {
            let id = node
                .value("Id")
                .ok_or_else(|| malformed("workbook relationships"))?;
            let target = node
                .value("Target")
                .ok_or_else(|| malformed("workbook relationships"))?;
            let part = if let Some(target) = target.strip_prefix('/') {
                target.to_string()
            } else {
                format!("xl/{target}")
            };
            // Do not follow traversal, URI or ambiguous noncanonical targets.
            if !part.starts_with("xl/externalLinks/")
                || part
                    .split('/')
                    .any(|s| s == ".." || s == "." || s.is_empty())
                || part.contains('\\')
                || part.contains(':')
            {
                return Err(malformed("workbook relationships"));
            }
            if targets.insert(id.to_string(), part).is_some() {
                return Err(malformed("workbook relationships"));
            }
        }
        Ok(())
    })?;
    let workbook = read_part(&mut archive, "xl/workbook.xml", options, budget)?;
    let mut parts = Vec::new();
    xml::walk(&workbook, options, |path, node| {
        if xml::path_is(
            path,
            xml::MAIN,
            &["workbook", "externalReferences", "externalReference"],
        ) && matches!(node.kind, xml::Kind::Open { .. })
        {
            let id = node
                .attribute(xml::OFFICE, "id")
                .map(|a| &*a.value)
                .ok_or_else(|| malformed("workbook external references"))?;
            parts.push(targets.get(id).cloned());
        }
        Ok(())
    })?;
    let content_types = read_part(&mut archive, "[Content_Types].xml", options, budget)?;
    let mut overrides = HashMap::new();
    let mut defaults = HashMap::new();
    const TYPES: &str = "http://schemas.openxmlformats.org/package/2006/content-types";
    xml::walk(&content_types, options, |path, node| {
        if matches!(node.kind, xml::Kind::Open { .. }) {
            if xml::path_is(path, TYPES, &["Types", "Override"]) {
                let part = node
                    .required("PartName")?
                    .trim_start_matches('/')
                    .to_string();
                let content = node.required("ContentType")?.to_string();
                if overrides.insert(part, content).is_some() {
                    return Err(malformed("content types"));
                }
            } else if xml::path_is(path, TYPES, &["Types", "Default"]) {
                let extension = node.required("Extension")?.to_ascii_lowercase();
                let content = node.required("ContentType")?.to_string();
                if defaults.insert(extension, content).is_some() {
                    return Err(malformed("content types"));
                }
            }
        }
        Ok(())
    })?;
    let mut counts = HashMap::new();
    for part in parts.iter().flatten() {
        *counts.entry(part.clone()).or_insert(0usize) += 1;
    }
    let mut counted = 0;
    let links = parts
        .into_iter()
        .map(|part| {
            part.filter(|p| counts.get(p) == Some(&1))
                .filter(|p| {
                    overrides
                        .get(p)
                        .or_else(|| {
                            p.rsplit_once('.').and_then(|(_, extension)| {
                                defaults.get(&extension.to_ascii_lowercase())
                            })
                        })
                        .is_some_and(|t| t == LINK_CONTENT_TYPE)
                })
                .map(|p| {
                    read_part(&mut archive, &p, options, budget)
                        .and_then(|data| parse_part(&data, &p, options, &mut counted))
                })
                .unwrap_or(Ok(Link::Other("invalid")))
                .or_else(|error| {
                    if is_safety(&error) || budget.check().is_err() {
                        Err(error)
                    } else {
                        Ok(Link::Other("invalid"))
                    }
                })
        })
        .collect::<Result<Vec<_>, IoError>>()?;
    Ok(Links { links })
}

pub(crate) fn load(
    reader: impl Read + Seek,
    formulas: &[(String, u32, u32, String)],
    names: &[(String, String, Option<usize>)],
    sheets: &[String],
    options: &CacheOptions,
    budget: &mut ConsumptionBudget,
) -> Result<CachedExternalLinkValues, IoError> {
    budget.check()?;
    let links = match read_links(reader, options, budget) {
        Ok(links) => links,
        Err(error) if is_safety(&error) || budget.check().is_err() => {
            budget.fail();
            return Err(error);
        }
        Err(_) => Links { links: Vec::new() },
    };
    let parsed_names: Vec<_> = names
        .iter()
        .map(|(_, text, _)| parse_formula(text))
        .collect();
    let local_names = LocalNames::new(names, &parsed_names);
    let mut sheet_indices: HashMap<&str, Option<usize>> = HashMap::new();
    for (index, name) in sheets.iter().enumerate() {
        sheet_indices
            .entry(name.as_str())
            .and_modify(|slot| *slot = None)
            .or_insert(Some(index));
    }
    let sheet_index = |name: &str| sheet_indices.get(name).copied().flatten();
    let mut external_names = HashSet::new();
    let mut name_refs = Vec::new();
    for ((name, text, _), ast) in names.iter().zip(&parsed_names) {
        let mut reads = Reads::default();
        if let Some(ast) = ast {
            collect(ast, &mut reads);
        }
        if !reads.externals.is_empty()
            || reads.names.iter().any(|n| is_external_name(n))
            || (ast.is_none() && text.contains('['))
        {
            external_names.insert(name.to_ascii_lowercase());
        }
        name_refs.push(reads.local_names().collect::<Vec<_>>());
    }
    loop {
        let before = external_names.len();
        for ((name, _, _), refs) in names.iter().zip(&name_refs) {
            if refs.iter().any(|n| external_names.contains(n)) {
                external_names.insert(name.to_ascii_lowercase());
            }
        }
        if before == external_names.len() {
            break;
        }
    }
    let mut used: HashSet<_> = name_refs.iter().flatten().cloned().collect();
    let mut values = ExternalValues::default();
    let mut indices = BTreeSet::new();
    let mut area = 0;
    let mut safety_error = None;
    let mut serve = |ast: &ASTNode| -> Result<(), IoError> {
        let result = (|| {
            budget.check()?;
            checkpoint(&options.cancel)?;
            let mut reads = Reads::default();
            collect(ast, &mut reads);
            for read in reads.external_reads() {
                let raw = read.raw();
                if values.contains(raw) {
                    continue;
                }
                let (index, served) = match read {
                    ExternalRead::Reference(ext) => links.serve(ext, raw, &mut area, options),
                    ExternalRead::Name(name) => links.serve_name(name, raw, &mut area, options),
                }?;
                indices.insert(index);
                match served {
                    Served::Scalar(v) => {
                        values.scalars.insert(raw.to_owned(), v);
                    }
                    Served::Range(v) => {
                        values.ranges.insert(raw.to_owned(), v);
                    }
                }
            }
            Ok(())
        })();
        match result {
            Err(error) if is_safety(&error) => {
                budget.fail();
                safety_error = Some(error);
                Err(unsupported(
                    "terminal external cache failure",
                    "ordinary load",
                ))
            }
            result => result,
        }
    };
    let mut refused_formulas = HashMap::new();
    for (sheet, row, col, text) in formulas {
        if let Some(ast) = parse_formula(text) {
            let mut reads = Reads::default();
            collect(&ast, &mut reads);
            used.extend(reads.local_names());
            if check_shape(&ast, &external_names, text)
                .and_then(|()| serve(&ast))
                .is_err()
                && !sheet_index(sheet)
                    .is_some_and(|index| local_names.proven_local(text, &ast, index))
            {
                refused_formulas.insert((sheet.clone(), *row, *col), text.clone());
            }
        }
    }
    let mut refused_names = HashSet::new();
    let mut skipped_names = Vec::new();
    for ((name, _, _), ast) in names.iter().zip(&parsed_names) {
        let key = name.to_ascii_lowercase();
        if !external_names.contains(&key) {
            continue;
        }
        if !used.contains(&key) {
            skipped_names.push(key);
            continue;
        }
        let valid = ast.as_ref().is_some_and(|ast| {
            (is_external_range(ast) || !array_valued(ast))
                && check_shape(ast, &external_names, name)
                    .and_then(|()| serve(ast))
                    .is_ok()
        });
        if !valid {
            refused_names.insert(key);
        }
    }
    // See `linked_range_in_name`: such a name is refused like any other
    // externally computed name the cache cannot serve.
    for ((name, _, _), ast) in names.iter().zip(&parsed_names) {
        let mut reads = Reads::default();
        if let Some(ast) = ast {
            collect(ast, &mut reads);
        }
        if reads.external_reads().any(
            |read| matches!(read, ExternalRead::Name(linked) if values.ranges.contains_key(linked)),
        ) {
            refused_names.insert(name.to_ascii_lowercase());
        }
    }
    // Propagate unsupported externally computed names through the name graph.
    loop {
        let before = refused_names.len();
        for ((name, _, _), refs) in names.iter().zip(&name_refs) {
            if refs.iter().any(|n| refused_names.contains(n)) {
                refused_names.insert(name.to_ascii_lowercase());
            }
        }
        if before == refused_names.len() {
            break;
        }
    }
    if !refused_names.is_empty() {
        for (sheet, row, col, text) in formulas {
            if let Some(ast) = parse_formula(text) {
                let mut reads = Reads::default();
                collect(&ast, &mut reads);
                if reads.local_names().any(|n| refused_names.contains(&n))
                    && !sheet_index(sheet)
                        .is_some_and(|index| local_names.proven_local(text, &ast, index))
                {
                    refused_formulas.insert((sheet.clone(), *row, *col), text.clone());
                }
            }
        }
    }
    if let Some(error) = safety_error {
        return Err(error);
    }
    budget.check()?;
    if let Err(error) = checkpoint(&options.cancel) {
        budget.fail();
        return Err(error);
    }
    Ok(CachedExternalLinkValues {
        values: Arc::new(values),
        indices: indices.into_iter().collect(),
        refused_formulas,
        refused_names,
        skipped_names,
    })
}
