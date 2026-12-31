# Changelog

All notable changes to Formualizer will be documented in this file.

## [Unreleased]

### Added

- Added the coupon functions `COUPPCD`, `COUPNCD`, `COUPNUM`, `COUPDAYS`, `COUPDAYBS` and `COUPDAYSNC`.
- Added the matrix functions `MMULT`, `MINVERSE`, `MDETERM` and `MUNIT`.
- Added `EvalConfig::skip_unchanged_literal_writes`, off by default. When it is on, rewriting a cell with the plain literal it already holds recalculates nothing, logs nothing and keeps undo and redo history. This covers single writes, actions and the workbook's bulk writes. Replacing a registered function still refreshes its callers, including those that reach it through a defined name. (#828)

### Performance

- Sped up What-If data tables whose trials read ranges holding formulas or the substituted input. A trial now reads the live sheet plus its own values instead of copying the sheet for each range; `RangeView::sheet()` still returns the patched sheet, built on first use.
- Sped up `MAP` and `LAMBDA` bodies: the evaluator no longer plans expressions whose arguments it cannot evaluate ahead. (#895)
- Sped up opening workbooks with many array formulas through the source-preserving path. Declaring each array formula no longer walks the formulas that depend on it. (#861)

### Correctness

- Fixed loading an XLSX file with external links, when no host function or alias is registered, while another thread loads the builtin functions (for example, by building an engine). The loader could find `IFERROR` missing from the registry and refuse a formula with `#REF!`, even when it read no linked workbook, as in `=IFERROR(Twin,99)` over a workbook name. Builtin load passes now run one at a time, and the loader waits for a running pass, then loads the builtins only when no function or alias is registered.
- `DATEVALUE`, `VALUE` and arithmetic on date text return `#VALUE!` for a date before 1900-01-01 (1904-01-01 in the 1904 system) instead of a zero or negative serial. Date functions reading such text return `#VALUE!` instead of `#NUM!`. (#760)
- `CONVERT` knows all units, aliases and prefixes of Excel. Before, it only had 22 names for lengths, weights and temperatures. `"oz"` is the fluid ounce as in Excel, so `=CONVERT(1,"oz","g")` is now `#N/A` and the ounce of weight is `"ozm"`. A logical `number` is `#VALUE!`. (#853)
- Fixed the US 30/360 day count of `PRICE` and `YIELD` when the last coupon was on the last day of February and the settlement is on the 31st. `=PRICE(DATE(2007,10,31),DATE(2008,2,29),0.07,0.03,130,1,0)` is 130.9686 as in Excel, not 130.9769.
- Fixed exact `XLOOKUP` and `XMATCH` with search mode `2` or `-2` scanning linearly. They now run Excel's binary search, as match modes `-1` and `1` do: over 3, 8, 1, 9, 5, 2, 7, `=XLOOKUP(5,A1:A7,B1:B7,,0,2)` is `#N/A`, as in Excel. Wildcard mode with search mode `2` or `-2` returns `#VALUE!`, as in Excel. **Behaviour change:** an exact search with `2` or `-2` over unsorted data, or data with blanks or errors, can now return `#N/A` or another position; on data sorted in the search direction (descending), `-2` finds the last of a run of equal values; wildcard mode with `2` or `-2` returns `#VALUE!`, also for a blank lookup value.
- Fixed `XMATCH` reading `match_mode` and `search_mode` numbers leniently: it truncated them toward zero and a search mode such as `0` or `3` searched first to last. `XLOOKUP` and `XMATCH` now read both modes as Excel does: a mode reads as its floor (`-0.1` is `-1`), text reads as in arithmetic (`"1/1/1900"` is `1`), and a mode outside the allowed values returns `#VALUE!`. Both modes are read before either is checked, and before the lookup array's shape: `=XMATCH(2,{1,2;3,4},0,NA())` is `#N/A`, as in Excel. **Behaviour change:** `XMATCH` with such a mode returns `#VALUE!` instead of a position, and fractional modes that returned `#VALUE!` now find a match. Regex mode `3` and array or range modes remain unsupported.
- Fixed `TRIM` to remove only the ASCII space, as Excel does. **Behaviour change:** tabs, line breaks, no-break spaces and other Unicode spaces are now kept. (#897)
- Fixed the `by_col` and `exactly_once` flags of `UNIQUE` to accept numbers and the text `"TRUE"` and `"FALSE"`. Other text and ranges of several cells return `#VALUE!`. (#898)
- Fixed `CEILING`, `FLOOR` and their `.MATH`, `.PRECISE` and `ISO` forms moving a decimal multiple by a whole step, as in `=FLOOR(0.7,0.1)`. A result that overflows is `#NUM!`. (#899)
- Fixed `IRR` returning `#NUM!` where Excel finds a rate. It now takes up to 100 steps from the guess instead of 20, then tries once more from a low rate. Formulas that hid the error, such as `IFERROR(IRR(…),0)`, can change. (#900)
- Fixed `evaluate_all` failing for the whole workbook with "did not converge after 5 replans" when a formula blocks a spill that it also reads. The blocked cell is `#SPILL!` and everything else calculates. (#904)
- Fixed references to whole columns and rows, such as `=COUNTA(B:B)`, missing cells spilled by a formula that itself reads a spill. (#905)
- Fixed a formula that replaces a spilling one reading the values the old spill left behind. `=SEQUENCE(3)` in `A1`, replaced with `=A3`, is now `0`. (#906)
- `evaluate_all_with_delta` and the other delta calls now report the cells of a spill that was removed by clearing, overwriting or replacing its anchor. (#907)
- Fixed builtin functions returning infinity or not-a-number, as in `=SINH(1000)` or a `PRODUCT` that overflows. They now return `#NUM!`, as in Excel. A function registered by the host keeps the number it returns, but a builtin that passes it on does not: over a host function that returns infinity, `=IFERROR(HOST_INFINITY(),77)` is `#NUM!`. (#890)
- Fixed `AVERAGEA`, `MAXA`, `MINA`, `STDEVA`, `STDEVPA`, `VARA` and `VARPA` skipping text typed as an argument that is not a number. They now return `#VALUE!`; text in a range or an array still counts as `0`. (#909)
- Fixed `CHOOSE` with an array index, which now returns one result per element. A left lookup such as `=VLOOKUP(x,CHOOSE({1,2},C1:C9,A1:A9),2,FALSE)` works. (#908)

## [0.18.0] - 2026-12-17

Formualizer 0.18.0 speeds up recalculation of running totals, repeated formulas and what-if tables. It adds `REGEXEXTRACT`, editor diagnostics and formula repair, and fixes cases where edits left stale results or produced false circular references.

The Rust product crates, Python package, JavaScript library and CLI move to 0.18.0. The parser and common SDK move to 4.5.0. `sheetport-spec` stays at 0.3.4.

### Upgrading

- Check text columns used for approximate lookups. Excel’s ordering puts `a_1` before `a1`. A column sorted by code point can now return `#N/A` in approximate `MATCH`, `VLOOKUP` and `HLOOKUP`. A text key such as `"10"` now matches only text cells in those searches. (#837)
- Check formulas that count supplementary Unicode characters. `LEN` and `SEARCH` count each character once. The cell text limit still uses UTF-16 units. (#783, #789)

### Added

- Added `REGEXEXTRACT` for the first match, all matches or capture groups. Each search is charged before matching. A caller cancellation token limits each individual search to 32,768 work units, including when a deadline or work budget also applies. (#704)
- Added a builtin signature catalog for editor completions through Rust’s `formualizer_eval::builtins::catalog()` and JavaScript’s `listBuiltinFunctions()`. (#774)
- Added the optional `mimalloc` feature for CLI builds. It can increase peak memory on large workbooks and remains off by default. (#788, #814)

### Performance

- Reduced repeated work in growing `SUM` ranges, arithmetic columns, dependency chains and what-if tables. Reused parsed templates for recurring formulas and skipped unnecessary name checks when loading XLSX files. (#810)
- Shared dependency tracking for wide ranges, improved cancellation during planning and avoided redundant spill recalculation. (#784, #787, #815)
- Accelerated reverse `XLOOKUP` and `XMATCH` over numeric columns, reduced copying for sparse edits and batched shared formula loading. (#786, #798, #805, #808)

### Correctness

- Fixed `GAMMA` for negative non-integers, including arguments near poles. (#857)
- Fixed `TEXT` to render underscore spacing in numeric formats and preserve accounting sections. (#858)
- Fixed direct engine writes and clears being overwritten by a staged formula at the same address. (#859)
- Fixed stale `SUMIF` and `AVERAGEIF` results after edits beyond the written sum or average range, including names and computed endpoints. (#859)
- Fixed false circular references when a loaded `SUMIF` or `AVERAGEIF` extends beyond its written target and the criterion excludes the formula’s own cell. (#864)
- Fixed false cycles in bounded `VLOOKUP` and `HLOOKUP` tables and shape-only `ROWS` and `COLUMNS` references. (#852)
- Fixed `ERROR.TYPE` to return 9 for `#SPILL!`, 14 for `#CALC!` and `#N/A` for engine-specific `#CIRC!` and `#N/IMPL!` errors. (#849)
- Fixed approximate `XMATCH` and `XLOOKUP` across numbers, text, booleans, errors and blanks. Linear scans support unsorted data. Binary modes use the declared range and require sorted input for reliable results. Omitted lookup values match blanks, including the unused ends of whole rows and columns. (#839, #848)
- Fixed `UNICHAR` to return `#N/A` for surrogate code points. Zero and values above `0x10FFFF` still return `#VALUE!`. (#847)
- Fixed precision near zero and in the tails of the Student’s t distribution, including inverse and two-tailed functions. (#846)
- Fixed point edits to unrelated cells discarding deferred shared formulas. Evaluating a subset of formulas could otherwise lose later results or panic. (#854)
- Fixed false external-link refusals when a workbook name shares its spelling with a linked name local to another sheet. Formulas that actually read the linked name remain blocked. (#697, #773)
- Fixed `LEN` to count Unicode code points. In a non-DBCS locale, `LENB`, `MIDB`, `REPLACEB`, `FINDB` and `SEARCHB` count UTF-16 units. Splitting a surrogate pair yields U+FFFD. The cell text limit remains 32,767 UTF-16 units. (#724, #783)
- Fixed `IRR` and `MIRR` to skip blanks, text and logical entries while retaining zero cash flows and propagating errors. (#793)
- Aligned operators, sorting, ordered criteria and approximate text lookups with an invariant approximation of Excel’s Windows en-GB sort order. This covers punctuation, accents, expansions such as `ß` and `ss`, and ignored characters such as soft hyphens. Approximate text indexes fall back to streaming when the lookup cache budget would be exceeded. (#592, #837)
- Fixed bulk workbook loading of self-referencing array anchors and one-cell array handling in cyclic formulas. Blocked spills now stay local to the cell. (#816, #819)
- Fixed shape checks for computed criteria ranges and preserved left-hand scalar errors in binary operators. (#817, #818)
- Fixed named-range address lookup to respect the workbook’s case policy and structured row references to use the formula’s row across sheets. (#822, #831)
- Fixed logical text handling in `TEXTJOIN` and `IFS`, and corrected `EOMONTH` at the start of the 1900 date system. (#825, #829, #830)
- Fixed `ROWS` and `COLUMNS` to propagate scalar errors while measuring arrays containing errors. (#832)
- Fixed `UNIQUE` to compare text case-insensitively and numbers by value, return `#CALC!` for an empty result, and account for normalized text keys. (#833)
- Fixed range parsing around parentheses and mixed-quote sheet spans. Recalculation now tracks edits inside a range formed from two reference expressions, including when a formula changes the endpoints. (#823, #824)
- Enabled XLOOKUP to return references from bounded worksheet ranges and INDEX and OFFSET to select cells from structured references. (#834, #835)
- Fixed actions and consecutive redos that overwrite staged formulas, leaving unrelated formula text unprepared. (#821)
- Fixed repeated formulas to preserve spreadsheet errors and text comparisons in IF guards, including edits to OFFSET targets. (#785)
- Fixed shared XLSX formulas that shifted sheet names or scientific notation when filled down. Adjacent legacy arrays retain their own extents. (#786)
- Applied compatibility folding to criteria equality and single-character folding to exact lookups and `SEARCH`. For example, `"Ａ"="A"` is false while `COUNTIF({"Ａ"},"A")` is 1. `UPPER` and `LOWER` preserve fullwidth and mathematical digits. (#789)
- Fixed `LET` and helper functions to evaluate bindings once and supported callable `LAMBDA` arguments. (#797)
- Preserved sheet-name casing and updated sheet-qualified defined names when renaming or copying sheets. Accepted mixed and absolute AutoFilter references. (#772, #796, #809)
- Corrected Excel serial 60 in date parsing, day counts and financial functions. Improved overflow handling in `PRICE`, `HARMEAN`, `BETA.DIST`, `BETA.INV` and related functions. (#799, #800, #803, #804, #806)
- Rejected stray closing brackets and empty qualifiers while allowing exclamation marks in structured references. (#779, #790)

### API

- Added opt-in Rust diagnostics with typed error kinds while preserving existing parser and tokenizer error layouts. Added append-only formula repair in Rust and WebAssembly, plus best-effort tokenization and diagnostics in JavaScript. (#780, #781, #782, #855)
- Added per-read temporal conversion options and a storage-level engine accessor that reads dates and times as serial numbers without changing the workbook’s configured read policy. (#827)
- Added `ManifestBindings::with_scalar_passthrough` to preserve native scalar values on selected SheetPort ports. The manifest format and default type checks are unchanged. (#826)
- Added `IngestBuilder::with_row_hint` and `CalamineAdapter::with_dynamic_array_anchors` for workbook import. (#786)

### Dependencies

- Updated optional XLSX readers to use ZIP 9 and refreshed the benchmark archive dependencies. (#811, #850)

### Contributors

Thanks to @Figedi, @HawkForge, @MohamedSadat, @gezerui888, @juchom, @laotoutou, @tommy230 and @yousefmansy1 for their contributions.

## [0.17.1] - 2026-12-09

Formualizer 0.17.1 is a hardening, performance, and Excel-parity patch release with no Rust public API changes. It delivers 219×–448× faster XLSX array-formula loading (#758, #765), 11× lower peak WASM memory and O(precedents) targeted evaluation for `[#This Row]` structured table columns (#719, #763), and another wave of resource-budget, deadline, and Excel compatibility fixes.

Product packages are 0.17.1. The parser and common SDK are 4.4.1, and `sheetport-spec` remains 0.3.4.

### Hardening

- **`materialized_array_text_bytes` also bounds whole-column copies, lifted lookups, stacked copies and `FILTER` dense copies.** A whole-column result keeps one value for its uniform tail, charged once; copying it into a dense array (`LET` bindings, `SORT`, `SORTBY`, `UNIQUE`, `TOCOL`, `TAKE`, `DROP`, `FILTER`, ...) wrote that value into every cell unchecked, so with a 64 MiB budget `=ROWS(B:B&REPT("x",32767))` reached 4.5 GB and the deadline and `SORT` of it aborted at an 8 GB cap. The copy is now `#NUM!` when the tail, counted for every cell it stands for, is over the budget; reading the compact view without copying it (`SUM`, `LEN`, `COUNTA`, ...) is not charged per cell. `FILTER` also charges dense row copies and wide `bottom_tail` expansions against `materialized_array_text_bytes` and polls `WorkPoll` per row. `XLOOKUP`, `XMATCH`, `VLOOKUP`, `HLOOKUP` and `LOOKUP` over an array of lookup values, and `VSTACK`, `HSTACK`, `CHOOSEROWS` and `CHOOSECOLS`, are charged per element: `=SUM(LEN(XLOOKUP(SEQUENCE(10000)*0+1,1,REPT("x",32767))))` returned 327,670,000 at 638 MB. **Behaviour change:** under the default 256 MiB, a dense copy of a whole-column text result with more than about 256 bytes per cell is `#NUM!` (`=ROWS(B:B&REPT("x",300))` was 1,048,576 and is 1), and so is a lifted lookup over 256 MiB of text. (#679, #750, #767)
- **What-If data-table evaluation is restricted to loaded tables only, and exported table coordinates track structural edits.** Loaded tables now use an unparseable internal function name so typed `_FZ_XLSX_DATA_TABLE(...)` text is always `#NAME?` (even in workbooks with loaded tables) and exports as plain `<f>` text instead of a live `<f t="dataTable"/>`; loaded tables whose cells moved or split export accurate `ref`/`r1`/`r2` coordinates or plain values. (#733, #736, #737, #751)
- **Criteria cell walks observe deadlines and fold each criterion once.** `COUNTIF`, `SUMIF` and the other criteria aggregates now poll `WorkPoll` during the cell-by-cell fallback walk and prepare wildcard/equality/ordering keys once per call rather than re-folding non-ASCII criteria on every cell. (#727, #743)
- **Date-time text parsing runs in time linear in the input length.** `parse_excel_datetime_text` bounds split positions to whitespace runs and the first `T`, eliminating quadratic scans over long space-filled text. (#728, #740)
- **The 32,767-character cell text limit now counts UTF-16 code units, matching `LEN` and Excel.** Characters outside the Basic Multilingual Plane (such as emoji) count as two units across `&`, `REPT`, `CONCAT`, `CONCATENATE`, `TEXTJOIN`, `SUBSTITUTE`, `REPLACE`, `ARRAYTOTEXT`, and `VALUETOTEXT`. (#735, #757)

### Correctness

- **Imported XLSX defined names support `COUNTIF`, `TRANSPOSE`, and doubly sheet-qualified ranges.** Grounded names now allow `COUNTIF` and `TRANSPOSE` and normalize `Sheet!A1:Sheet!B2` into a plain range (preserving each endpoint's `$` anchors and bare-range implicit intersection). (#692, #694)
- **`EDATE` and `EOMONTH` return `#NUM!` when the target date falls outside Excel's date range** (before serial `0` or after `9999-12-31`), matching `DATE` and `WORKDAY`. (#731, #741)
- **Numbers with magnitude `1E-19` and below format in scientific notation when coerced to text**, matching Excel (`1E-18` stays decimal, `1E-19` writes `1E-19`), and `COMPLEX` preserves already-formatted scientific components. (#732, #744)
- **XLSX export writes unparseable staged/coerced formula text as its cell value instead of invalid `<f>` XML.** (#734, #742)
- **`TEXTJOIN` defaults an omitted `ignore_empty` argument to `TRUE`**, matching Excel (`TEXTJOIN(",", , "a", "", "b")` returns `"a,b"`, while an explicit blank cell still coerces to `FALSE`). (#764, @wyrainman)

### Performance

- **XLSX array-formula declarations skip redundant dependency walks on fresh workbooks.** Loaded dynamic and CSE array formulas now declare within a fresh-engine RAII declaration window instead of running dirty propagation through shared dependents per declaration, cutting load time on workbooks with hundreds of array formulas and 20,000 shared readers from 27–59 s down to ~130 ms (219×–448× faster). (#758, #765, @juchom)
- **Structured table references project dependencies onto their selected cells instead of the entire table, and demand discovery deduplicates on push.** Named `[#This Row]` calculated columns (`Data[[#This Row],[Key]]*k+1`) no longer create whole-table false dependencies or expand unrelated cells during deferred XLSX preparation, cutting peak WASM memory on a 5,000 × 50 table from 1,202 MiB to 105 MiB in `evaluateAll` and eliminating the quadratic `capacity overflow` panic in `evaluateCell` (now 63 ms / 45 MiB, evaluating only the requested cell and its precedents). (#719, #763)
- **Tailed criteria views narrow to the mask's column**, eliminating quadratic tail-array work on wide mostly-blank criteria ranges (`COUNTIF(8&A2:DMJ3,"x*")`). (#729, #739)
- **Operators padding mismatched operand shapes preserve uniform tails** instead of materializing a dense array. (#756, #748)
- **`NPV`, `MAXIFS` and `MINIFS` walk only the used region of a plain reference**, skipping trailing blank cells outside `active_dims()`. (#755, #749)

### Tooling

- **`scripts/public-api.sh` accepts explicit crate arguments on Bash older than 4.4.** (#726, #745)

## [0.17.0] - 2026-12-04

Formualizer 0.17.0 is a correctness release. Formulas agree with Excel in many more places, an XLSX can be edited and recalculated in place, and evaluation is hardened against small inputs that could abort or stall the process.

The Excel work covers how numbers and text compare, how scalar functions and operators treat arrays, criteria and lookups, and a long list of math, financial, date and text edge cases, checked against results from Excel itself. XLSX loading now reads tables with structured references, What-If data tables, formula-defined names, hidden rows and the 1904 date system. This release also fixes copied formulas that could return another row's result in 0.16.0 (#716).

Product packages are 0.17.0. The parser and common SDK are 4.4.0, and `sheetport-spec` remains 0.3.4.

### Highlights

- **Edit and recalculate an XLSX in place.** `Workbook::open_preserving` (Rust), `Workbook.open_preserving` (Python) and `Workbook.openPreserving` (WASM) open a package, take edits to literal cells, recalculate over as many passes as needed and write it back with every part they do not touch byte for byte. A SheetPort session can save back into its source workbook. (#686, #687, #688)
- **Hardened against small inputs that abort or stall the process.** Text results stop at 32,767 characters, arrays are bounded by the text they hold, defined names and LAMBDA calls no longer multiply nesting depth, loaders bound cell text, CSV size and `iterateCount`, and more loops observe the deadline, the work budget and cancellation, including the graph build and authority planning. Eight of the follow-up fixes were contributed by @yousefmansy1. (#676-#684, #689, #691, #693, #695, #698, #700-#703, #710, #711)
- **Excel parity for comparisons, arrays, criteria and text.** Numbers compare at 15 significant digits and lookups compare exactly; scalar functions evaluate once per element of an array argument; operators over arrays of different sizes pad with `#N/A`; comparisons, lookups, sorts and criteria share one Excel text order. In the cached Excel comparison for the text and coercion work, five test workbooks went to exact agreement on every compared cell (141/141, 291/291, 86/86, 46/46 and 48/48). (#652, #655, #661, #668, #674)
- **More of an XLSX is read natively.** Tables and structured references, What-If data tables, formula-defined names including named LAMBDAs, manually hidden rows and the 1904 date system load, evaluate and round-trip. (#650, #651, #653, #672)
- **Modern array and LAMBDA functions.** `BYROW`, `BYCOL`, `MAP`, `REDUCE`, `SCAN`, `MAKEARRAY`, `WRAPROWS`, `WRAPCOLS` and `EXPAND`, with immediate and curried LAMBDA calls and `ISOMITTED`. (#238, #656)
- **Copied formulas no longer return another row's result.** A run of copied formulas with a lookup or a criteria aggregate could reuse the result of a row that differed in a literal or in the cells a reference named. 0.16.0 has this bug; it returned wrong values without an error. (#716)

### Breaking changes and upgrading

Most of this release changes results toward Excel's. These are the changes a caller is most likely to notice; each is described in full below.

- **Text results longer than 32,767 characters are `#VALUE!`**, and an array is also bounded by the text it holds (`evaluation_budgets.scratch.materialized_array_text_bytes`, 256 MiB by default). `ScratchResourceBudget` has a new public field: construct it with `..Default::default()`. See Hardening.
- **Loads are bounded.** An XLSX whose cells hold more text than the workbook load limit, and a CSV past `CsvReadLimits`, stop with `IoError::LoadBudgetExceeded`; `<calcPr iterateCount>` is clamped to 32,767; `read_range` of a rectangle larger than `materialized_array_cells` reads as `#NUM!`. See Hardening.
- **Scalar functions return arrays for array arguments.** `=ABS(A1:A3)` is three values, not the first cell's or `#VALUE!`. (#661)
- **Operators over arrays of different sizes pad with `#N/A`, and `SUMPRODUCT` requires equal sizes.** `=A1:A3*B1:B2` used to be one `#VALUE!`; `=SUMPRODUCT(A1:A2,B1:C1)` used to broadcast. (#668)
- **Numbers compare at 15 significant digits, and lookups compare exactly.** The `1e-12` tolerance of `MATCH`, `VLOOKUP`, `HLOOKUP`, `XLOOKUP`, `XMATCH` and the `RANK` functions is gone, and `-0` is stored as `0`. (#652)
- **`LEN` counts UTF-16 units, and text compares in Excel's order.** `IF`, `CHOOSE`, `AND`, `OR` and `NOT` apply Excel's coercion to a scalar selector, and `ISEVEN`/`ISODD` reject Boolean arguments. (#674)
- **An exact lookup of `TRUE` or `FALSE` finds only logical values**, not the numbers `1` and `0`.
- **`DROP` and `TAKE` with an empty selection are `#CALC!`**, and `*IFS` functions with criteria ranges of different shapes are `#VALUE!`. (#655, #675)
- **C ABI (Rust side only).** `fz_encoding_format` and `fz_formula_dialect` are transparent structs with associated constants, and the two parse-option flags are `u8`. The C header is unchanged. (#690)

### Added

- Added `Workbook::open_preserving` / `open_preserving_file` (Rust): a workbook that edits literal cells and recalculates an XLSX package over as many passes as needed, then writes it back with `save_preserving` / `to_preserved_xlsx_bytes`, keeping every part it does not touch byte for byte. Edits the source cannot take are refused without changing anything; structural calls release the source with a reason reported by `preservation_status`. See [Editing between passes](docs/cache-only-xlsx.md#editing-between-passes). Based on the edit vocabulary and tests of #669 by @bahhajf.
- Added `Workbook.open_preserving` (Python) and `Workbook.openPreserving` (WASM), with `save_preserving` (Python), `to_preserved_xlsx_bytes` / `toPreservedXlsxBytes`, `preservation_status`, `apply_preserving_edits`, `revert_preserving_cell` and `close_preserving`. A Python `with` block and a JavaScript `using` declaration release the source package on exit and never save. Based on the tests of #669 by @bahhajf.
- SheetPort keeps a workbook opened with `Workbook::open_preserving` saveable: `evaluate_once`, `evaluate_with_plan` and batch runs with `EvalOptions` overrides (seed, deterministic mode, frozen volatiles, budgets) no longer release the source package, so a session can write typed inputs, evaluate and save back into the original `.xlsx` with `session.workbook().save_preserving(..)` after a full `evaluate_all()`. No SheetPort API changed. See [Saving back into the source workbook](crates/formualizer-sheetport/README.md#saving-back-into-the-source-workbook).
- **Native XLSX tables and structured references.** `xl/tables/*.xml` is imported and exported, and structured references evaluate: `[#All]`, `[#Data]`, `[#Headers]`, `[#Totals]`, `[#This Row]` and `@Col`, single columns and column spans in either order, escaped headers and bare table names. Rows hidden with `<row hidden="1">` load as manually hidden rows and are written back. (#571, #651)
- **What-If data tables.** One-input row, one-input column and two-input XLSX data tables evaluate on load and in source-preserving recalculation, each trial with isolated inputs, and are preserved on export. (#598, #672)
- **Formula-defined names from XLSX.** Names defined by a formula load and evaluate, including `OFFSET` and `INDEX` ranges, array constants, caller-relative references and named LAMBDAs; exports keep name definitions and sheet scopes. Workbook-profile recalculation applies the workbook's iteration settings and seeds circular formulas from their cached values. (#653)
- **`BYROW`, `BYCOL`, `MAP`, `REDUCE`, `SCAN`, `MAKEARRAY`, `WRAPROWS`, `WRAPCOLS` and `EXPAND`**, with shape validation, padding and materialization limits. Immediate and curried LAMBDA calls go through the same closures as `LET`-bound ones, and `ISOMITTED` sees omitted LAMBDA slots. (#238, #656)
- **`XlsxRecalculateOptions::legacy_formulas`** (`LegacyFormulaEvidence::CalcChain`, the default, or `Always`) reads every ordinary formula of a workbook as a pre-dynamic-array formula, for files from writers that keep neither a calc chain nor dynamic-array metadata. (#665, @bahhajf)
- **The 1904 date system loads from `<workbookPr date1904>`** in the native XLSX reader and is written back by `to_xlsx_bytes()`. (#650)
- `EvaluationContext::named_reference` returns a defined name's reference without evaluating it. (#659, @bahhajf)
- Added `Workbook.evaluate_all_with_delta()` (Python) and `evaluateAllWithDelta()` (WASM) on every workbook: a full evaluation that returns the changed rectangles.
- Added `Workbook::set_workbook_seed`, `set_volatile_level`, `set_evaluation_resource_budgets` and `set_temporal_egress`, so these settings no longer need `engine_mut()`.
- Added `Engine::evaluate_all_for_snapshot_with_target_delta` / `evaluate_all_for_snapshot_with_delta_policy` and `EngineAction::engine`.

### Hardening

- **Hardened evaluation against small inputs that could abort or stall the process.** None of these needs a large workbook: each was reachable from one short formula or a 2 KB file.
  - **Text results are limited to 32,767 characters everywhere, as in Excel.** The `&` operator, `SUBSTITUTE`, `REPLACE`/`REPLACEB`, `CONCATENATE`, `ARRAYTOTEXT` and `VALUETOTEXT` now return `#VALUE!` for a longer result, as `REPT`, `CONCAT` and `TEXTJOIN` already did, and decide it before allocating. Previously `=A1&A1` copied down 34 rows, `=REDUCE("x",SEQUENCE(34),LAMBDA(a,b,a&a))` or `=SUBSTITUTE(REPT("a",32767),"a",REPT("b",32767))` grew a string until allocation failed. **Behaviour change:** a formula that built text longer than 32,767 characters used to return it; `LEN(REPT("x",32767)&"x")` was `32768` and is now `#VALUE!`. Text of any length that is only read or passed through (a cell value, `IF`, a lookup result) is not affected.
  - **Arrays are bounded by the text they hold, not only by their cell count.** New `evaluation_budgets.scratch.materialized_array_text_bytes` (default 256 MiB per array) is charged as the array operators, array-lifted scalar functions (`REPT`, `LEFT`, `TEXT`, ...), `IF`/`IFERROR`/`IFNA` over arrays and the generated-array functions (`MAKEARRAY`, `MAP`, `SCAN`, `BYROW`, `BYCOL`, `EXPAND`, `WRAPROWS`, `WRAPCOLS`) produce each element; an array over it is `#NUM!`. `=REPT("x",32767)&SEQUENCE(1000,1000)` (a million cells, 32 GiB) used to abort the process and is now refused from the operand sizes, before anything is built. `EvaluationContext::materialized_array_text_bytes` and `FunctionContext::materialized_array_text_bytes` expose the budget to custom functions. **Upgrading:** `ScratchResourceBudget` has a new public field; construct it with `..Default::default()`.
  - **Defined names and LAMBDA calls can no longer multiply a formula's depth.** A caller-relative defined name and a LAMBDA body are evaluated on the caller's stack. Each used to start a fresh formula's worth of nesting, so 31 names of 250 terms each (a 2 KB workbook), or 60 chained LAMBDAs in one cell, overflowed the stack on load-and-evaluate and on `recalculate_xlsx_bytes`. One count now runs across names, LAMBDA calls and LET scopes: inside them a cell may nest at most 256 operator and call levels, of which 72 calls, the same bounds the parser puts on a single formula. Past that the cell is `#NUM!`. **Behaviour change:** name or LAMBDA chains deeper than that used to evaluate when the thread's stack happened to be large enough; a recursive LAMBDA whose body nests more than two calls per step now stops before the existing 32-step limit.
  - **`SEARCH` and `SEARCHB` with wildcards run in time proportional to the text, and observe deadlines.** The whole pattern used to be matched again at every start position: `=SEARCH("*"&REPT("a",n)&"b",REPT("a",2*n))` took 15 s at `n = 2,000`, about two hours at the 32,767-character limit, and ignored `max_eval_time` and cancellation. Each `*`-separated piece is now searched for once (linearly when it has no `?`), and the `?` scan polls the request's cancellation token. Results are unchanged; `FIND` and `SEARCH` without wildcards are linear too.
  - **A caller-relative defined name that lands outside the sheet is `#REF!` instead of a panic.** `Sheet1!XFD1048576` used from `B5` is rebased to one column and four rows past the last cell; that panicked out of `evaluate_all` and `recalculate_xlsx_bytes` (`Row 1048579 exceeds 20 bits`). A relative reference rebased by a defined name is now checked against the grid (1,048,576 rows, 16,384 columns). Shared-formula members are unchanged.
  - **An operand with no rows next to an open-ended range no longer panics out of `evaluate_all`.** `=-B3:B-B2:D2` (an open column minus its header row, where nothing is below the header) reached `unreachable!` in the interpreter, outside any function's panic catch, so the whole call unwound: with `panic = "abort"` the process died. An operand with no rows or columns now pads to `#N/A` on either side of an operator, as it already did between two arrays. A one-cell range is a single value and still broadcasts over such an operand, reading it as a blank as the cell reference does: with nothing below `B5`, `=SUM(B6:B*D1:D1)` is `0`, as `=SUM(B6:B*D1)` is. (#676, #703)
  - **`COUNTIFS`, `SUMIFS` and `AVERAGEIFS` with a criteria range that has no criterion are `#VALUE!` instead of a caught panic.** (#683)
  - **`TEXTSPLIT` with `match_mode` 1 no longer panics, or splits in the wrong place, on text whose lowercase form has a different length** (`=TEXTSPLIT("İİİ,a",",",,,1)`, `"ẞ"`). Delimiters are now matched at character boundaries of the original text. Each delimiter is searched for about once whatever its place in the list, and a long delimiter is found in time linear in the text: a delimiter that does not occur, listed before the one that does, used to be searched for to the end of the text again for every part. (#701)
  - **More loops observe the deadline, the work budget and cancellation.** `NPV`, `MAXIFS`, `MINIFS`, the twelve database functions (`DSUM`, `DGET`, ...), `NETWORKDAYS` and `NETWORKDAYS.INTL` walked their ranges cell by cell without a check: `=NPV(1,A1:XFD1048576)` on an empty sheet ran 119 s on a 2 s deadline. Every LAMBDA call is now a check (`MAP`, `BYROW`, `BYCOL`, `REDUCE`, `SCAN`, `MAKEARRAY` checked every 4,096 cells, so 100 expensive calls were never interrupted), and so is every element of a scalar function lifted over an array (`=SUM(ATAN2(B1:Q1000000,1))` ran 17 s on a 300 ms deadline; an element that was stopped no longer becomes an error value the loop carries on from). Each LAMBDA call and lifted element charges one work unit. A database function's computed criterion is evaluated once per record, and each evaluation is a check as well; criteria labels are matched to the database headers in one pass instead of pair by pair. Without a work budget the per-call check no longer writes the request's shared counters on every call. (#677, #681, #698, #700)
  - **`WORKDAY` and `WORKDAY.INTL` return `#NUM!` for a result outside the date system's range without stepping to it.** `=WORKDAY(1,1E9)` stepped a day at a time to the end of the calendar; a result after 31 December 9999 or before the first date used to come back as a serial no other function accepts. (#677)
  - **`GROUPBY`, `PIVOTBY` and `TEXTSPLIT` are held to `materialized_array_cells` and `materialized_array_text_bytes`.** `GROUPBY` and `PIVOTBY` refuse inputs larger than the budget with `#NUM!` before grouping, `PIVOTBY` and `TEXTSPLIT` refuse a result grid larger than it (20,000 rows with distinct keys on both axes asked for a 400-million-cell grid and aborted at 5 GB; a 32,700-character text split into 10,901 x 10,901 cells), and all three check the deadline while they run. `PIVOTBY` holds each of its inputs to the cell budget on its own and charges key text once per distinct pair of keys, so a pivot of more rows than half the budget computes, as `GROUPBY` does. (#680, #702)
  - **A graph build stops on the deadline or the cancel token while it parses, and the next request resumes it.** `evaluate_all` on 300,000 staged formulas with a 2 s deadline returned its deadline error after 50 s; it now stops within the deadline while parsing and leaves every formula staged. The stop keeps what it parsed, so a caller that retries with the same deadline finishes the build instead of repeating its first part; a change to the staged formulas, the sheets, the names or the parse settings discards the kept part. Authority planning stops at the deadline and on cancellation too. Ingestion and the dependency build still run to completion once started. (#682, #695, #710, #711)
  - **The function behind What-If data-table cells is internal.** `_FZ_XLSX_DATA_TABLE` evaluated in any formula that named it. It is now `#NAME?` unless the workbook's loader installed a data table (`Engine::enable_what_if_tables`), and a table whose header is being evaluated by an enclosing trial is `#CIRC!` at once: two calls in one self-referencing formula used to start 2^32 trials. (#684)
  - **Spills that overlap their own precedents resolve locally as `#CIRC!` instead of failing `evaluate_all`.** A formula like `=TAKE(B1:D3,1)` or `=TOROW(B1:D3)` in `A1` on an empty sheet, or a multi-hop spill cycle (`B1 = =SEQUENCE(2)+C1`, `C1 = =B2+1`), used to loop until `evaluate_all` failed the entire request with `"dynamic dependency evaluation did not converge after 5 replans"`. Direct self-overlapping spills are now rejected as `#CIRC!` on the first pass (after `#SPILL!` blocking checks, so occupied target cells still report `#SPILL!` first), and spill-extent changes invalidate the static schedule cache while extent hints include self-edges and observed dynamic readers so indirect and size-oscillating spill cycles enter the normal SCC `§7.9` `#CIRC!` + spill-teardown path cleanly.
- Fixed an XLSX of a few kilobytes exhausting memory on load. Shared strings are stored once per referring cell, so a 51 KB workbook with one 1 MB string and 20,000 references to it asked for 20 GB and aborted the process, and 2 GiB of text in one column panicked inside Arrow. A load now stops with `IoError::LoadBudgetExceeded` (`recalculate_xlsx_*` and `Workbook::open_preserving` refuse with `IoError::Unsupported`, feature `workbook cell text limit`) once a workbook's cells hold more text than the new `WorkbookLoadLimits::max_text_bytes` / `XlsxRecalculateLimits::max_text_bytes`, 256 MiB by default. `IngestBuilder` returns an error instead of panicking when one column chunk would pass Arrow's 2 GiB string limit.
- Fixed the CSV reader having no limits: a 2 MB file with one row of a million fields aborted at an 8 GB cap. Added `CsvReadOptions::limits` (`CsvReadLimits`), which bounds input bytes (256 MiB), rows (1,048,576), columns (16,384), stored cells (8,000,000), bytes per field (131,068) and total cell text (256 MiB); a read past one stops with `IoError::LoadBudgetExceeded`. **Upgrading:** a CSV larger than the grid, or with a field longer than an Excel cell can hold, is refused unless you raise the limit, and a `CsvReadOptions` struct literal needs `..Default::default()` or a `limits` field.
- Fixed a workbook choosing how long its own recalculation runs: `<calcPr iterateCount>` is clamped to 32,767 (`CyclePolicy::EXCEL_MAX_ITERATIONS`), the most Excel accepts. A file with `iterateCount="4294967295"`, `iterateDelta="0"` and `A1: =A1+1` ran for half an hour. Source-aware recalculation reports the clamp as an `iterateCount` warning. A `max_iterations` the host sets is not limited.
- Fixed `Workbook::read_range` allocating whatever rectangle it was given: reading `A1:XFD1048576` aborted the process. A rectangle with more cells than `evaluation_budgets.scratch.materialized_array_cells` (2^24 by default) now reads as a single `#NUM!` cell. Added `Workbook::try_read_range`, `WorksheetHandle::try_read_range` and `Engine::try_get_range_values`, which return the refusal as an error; Python `Sheet.get_values` raises `ValueError`.

### Excel compatibility

- **Numbers compare the way Excel compares them.** `=`, `<>`, `<`, `<=`, `>`, `>=` and the criteria functions (`COUNTIF(S)`, `SUMIF(S)`, `AVERAGEIF(S)`, `MAXIFS`, `MINIFS`) compare at 15 significant digits. `MATCH`, `VLOOKUP`, `HLOOKUP`, `XLOOKUP`, `XMATCH`, `RANK.EQ`, `RANK.AVG`, `UNIQUE`, `SORT` and `SORTBY` compare doubles exactly, without the former `1e-12` tolerance. `-0` is stored and written as `0`. A top-level, unparenthesized `+`, `-` or `SUM` whose terms cancel to less than 8 ULP gives `0`. (#564, #573, #652)
- **Scalar functions lift over arrays.** A function whose parameter takes one value (`ABS`, `LEN`, `ROUND`, `LEFT`, `YEAR`; 192 built-ins in all) evaluates once per element of a range or array and returns an array, with Excel's broadcasting. `=SUMPRODUCT(ABS(A1:A2),B1:B2)` and `=SUMPRODUCT(--(LEN(A1:A3)<>0))` give Excel's totals where they gave `#VALUE!` or the first cell's result. (#661, @bahhajf)
- **Operators over arrays of different sizes pad with `#N/A`, and `SUMPRODUCT` requires equal sizes.** `=A1:A3*B1:B2` has Excel's shape, the larger extent on each axis with `#N/A` where an operand does not reach, instead of a single `#VALUE!`. `=SUMPRODUCT(A1:A2,B1:C1)` is `#VALUE!` instead of broadcasting to 45. (#668, @bahhajf)
- **Text is compared, coerced and formatted as Excel does.** Comparisons, lookups, sorts and criteria share one invariant text order. `IF`, `CHOOSE`, `AND`, `OR` and `NOT` apply Excel's scalar coercion. Arithmetic and `VALUE` read grouped and dollar-prefixed numbers. `TEXT` supports scientific, fraction, conditional and fourth-section formats. `LEN` counts UTF-16 units, an empty `FIND` or `SEARCH` needle honours the start position, and `TEXTBEFORE` and `TEXTAFTER` take their optional arguments. `DCOUNT` and `DCOUNTA` count matching records when the field is omitted, and database criteria formulas are evaluated per record. (#375, #674)
- **Criteria and reference operators.** Numeric-looking criteria coerce the same way in every `*IF` and `*IFS` function, and `*IFS` ranges of different shapes are `#VALUE!`. 3-D sheet spans resolve in workbook order and track their dependencies through sheet edits. Intersection and union are reference operations: disjoint ranges give `#NULL!`, and `AREAS` and `INDEX` area selection work. `AGGREGATE` codes 12 to 19 take their rank and percentile arguments together with the visibility, error and nested-total options. (#655)
- **Math, financial and date edge cases.** Sign, significance and mode handling in the `CEILING` and `FLOOR` families; variadic and range inputs in `GCD` and `LCM`; coupon-period day counts in `PRICE` and actual/actual `ACCRINT`; `IRR`, `XIRR` and `RATE` roots (they also observe deadlines and work budgets now); the `BESSEL` functions; `DATEDIF` and `YEARFRAC` in both date systems. `BINOM.DIST`, `BINOM.INV`, `POISSON.DIST`, `GAMMA.DIST`, `NEGBINOM.DIST`, `HYPGEOM.DIST`, `WEIBULL.DIST` and `BETA.DIST` no longer return `NaN` or infinity at boundary arguments. (#599, #647, #650, #654)
- **Whole-axis references and worksheet functions.** Whole-row and whole-column `INDEX` selections resolve at the worksheet bounds, and array operators and `FILTER` keep the logical shape with compressed blank tails. `FORECAST.LINEAR` and `RANK` keep argument errors, the complex-number functions write 15 significant digits and `IMDIV` by zero is `#NUM!`, `PMT`, `IPMT` and `PPMT` keep annuity precision, and case conversion uses Unicode mappings. (#590, #673)
- **Reference lookups and empty arrays.** `DROP` and `TAKE` with an empty selection are `#CALC!`. `INDIRECT` reads absolute and caller-relative R1C1 text, and negative `OFFSET` heights and widths extend up or left. `VLOOKUP`, `MATCH` and `INDIRECT` propagate an error in their first argument; `VLOOKUP` returns `#N/A` on a miss and checks the return column only on a hit. (#675)
- **Reversed ranges are normalised on each axis.** `B5:A7` is `A5:B7` and `A7:$A$5` is `A$5:$A7`, each `$` staying with its own coordinate, in the parser, evaluation, relocation and `ROWS`/`COLUMNS`. (#599, #650)
- **Day, month name and year text is a date.** `"28 February 2023"`, `"28 Feb 23"`, `"28-February-2023"` and `"28/Feb/2023"` are read as dates by arithmetic, `VALUE`, `YEAR` and `TEXT`, in every locale, as Excel reads them. (#657, @bahhajf)
- `VALUE` of an empty cell is `0`; `VALUE("")` is still `#VALUE!`. (#660, @bahhajf)
- A sheet-qualified name (`Sheet1!Rate`) resolves a name scoped to that sheet, then the workbook scope, instead of `#NAME?`. (#658, @bahhajf)
- Defined names work as endpoints of the range operator: `=SUM(First:Last)` spans the rectangle instead of returning `#N/IMPL!`. (#659, @bahhajf)
- `ROWS` and `COLUMNS` keep an array argument in legacy (pre-dynamic-array) formulas: `=ROWS(ABS(A1:A3))` is 3, not 1. (#662, @bahhajf)
- XLSX recalculation accepts empty formula markers inside array extents, publishes `#VALUE!` for a `#This Row` reference outside a table's data rows, and publishes `#NULL!` and `#NAME?` where they are provable. (#584, #671)
- Strict XLSX recalculation places a `<row>` or `<c>` without an `r` attribute by its order instead of refusing the file. (#664, @bahhajf)
- Fixed an exact lookup of `TRUE` or `FALSE` matching the numbers `1` and `0` (and the texts `"1"` and `"0"`) while a column was scanned, and only logical values once its lookup index was built. A logical value now finds only a logical value on both paths, as in Excel: `=MATCH(TRUE,{1,TRUE},0)` is `2`. **Behaviour change:** an exact lookup of a logical value over a small or seldom-read range that used to find a number or numeric text now finds the logical value, or returns `#N/A`.

### Fixed

- Fixed copied formulas returning another row's result (#716). A run of copied formulas that calls a lookup or a criteria aggregate evaluates each distinct set of inputs once and reuses the result for the rows that repeat it. Two things were missing from what it compared. Rows that differ only in a literal shared one result: with `=ROUNDUP(VLOOKUP(A1,$D$1:$E$1,2,0),1)` and `=ROUNDUP(VLOOKUP(A2,$D$1:$E$1,2,0),0)` alternating down a column and the same key in every row, the rows rounding to 0 digits got the value of the rows rounding to 1. So did rows whose relative cell is read as a range rather than as a value: `=INT(SUMIF($A$1:$A$2,1,D1))` sums from `D1` down, so equal values in `D1` and `D2` are not equal sums. Both returned wrong values without an error in release builds (15 of 33 and 63 of 256 cells in the reports' workbooks), in 0.16.0 as well. A row's own literals are now part of what is compared, and a relative cell in a range position (`SUMIF`'s `sum_range`, a lookup's table, an operand of `:`) or handed to one through `IF`, `IFERROR`, `IFNA` or `CHOOSE` is never compared by its value. Results of other formulas are unchanged.
- Fixed an exact text lookup changing its answer once a column's lookup index was built (#715). With `ΑΣ` in `A2`, `=MATCH("ας",$A$1:$A$70,0)` returned `2` for the first lookups of the column and `#N/A` from the fourth on; `VLOOKUP`, `HLOOKUP`, `XMATCH` and `XLOOKUP` share the index. The index found the cell and then checked it again with the comparison used for ordering, which lowercases one character at a time, where exact matching lowercases the whole text: the two differ for a Greek capital sigma at the end of a word. An exact text match is now decided the same way on a scan, through the index, and through an index whose table did not fit `lookup_index_cache_max_bytes`. Approximate and wildcard lookups are unchanged. No release had this: it came in after 0.16.0 with the Excel text order.
- Fixed `SIN`, `COS`, `TAN` and `ATAN2` over cell ranges repeating the first cell in O(N^2) time, and preserved uniform tails in elementwise lifting. `ArgumentHandle::with_fixed_value` left resolution/range accessors reading the original range expression, so functions calling `range_view()` inside `lift_scalar_arguments` re-evaluated the whole range on every cell and kept only element `(0, 0)` (`=SUM(ATAN2(A1:A10000,1))` took 14 s and returned `10000 * ATAN2(A1,1)`). `with_fixed_value` now routes `resolve_once`, `range_view`, `range`, and `lazy_values_owned` through the fixed value without heap allocation on the scalar `value()` hot path (while non-lifted arguments keep reference resolution via `with_cached_value`), `SIN`/`COS`/`TAN`/`ATAN2` evaluate scalars directly through central lifting, and pure non-volatile lifted calls preserve whole-axis uniform tails via `build_tailed_range_view` (charging array text budget once per uniform tail cell, matching array operators).
- Fixed `set_temporal_egress` / `setTemporalEgress` in Python and WASM releasing the source of a source-preserving workbook; `"native"` is refused there and `"serial"` keeps the source attached.
- Fixed a source-preserving workbook keeping a fixed deterministic timestamp as its clock after the mode was set back: `NOW()`/`TODAY()` observe the instant sampled at open again.
- Fixed single-cell edits of a source-preserving workbook scanning the whole worksheet again for each new block of 1,024 rows: a block is now scanned alone, so edits spread over a large sheet cost one pass of it in total. `set_values` and `write_range` inside an action index their rows together.
- Fixed a stale `xl/calcChain.xml` entry for a formula a source-preserving edit turned into a literal: a chain that cannot be located as one member, has an entry naming no known cell, or has no entry for the overwritten formula is removed with its relationships and content type.
- Fixed the WASM binding trapping when a JavaScript custom function called back into a workbook during evaluation: every method now throws an error with `code: "REENTRANT_CALL"`, and a function can be registered or unregistered on another workbook from inside a callback.
- Fixed `formualizer recalc` printing sheet names, function names and engine messages unescaped in its human-readable report: control characters and bidirectional formatting characters are written as `\u{..}`. The JSON report is unchanged.
- Fixed the C ABI reading enum and `bool` arguments as Rust values before checking them: `fz_encoding_format`, `fz_formula_dialect`, `fz_parse_options.include_spans` and `span_evaluation` are integers at the boundary and an undeclared value fails with `FZ_STATUS_ERROR`. The C header is unchanged. In Rust, `fz_encoding_format` and `fz_formula_dialect` are now transparent structs with associated constants, and the two flags are `u8`.

## [0.16.0] - 2026-11-28

Formualizer 0.16.0 transforms how data enters a workbook and how workbooks run in production. A unified three-method bulk ingest surface (`set_values`, `set_columns`, and `set_cells`) spans Rust, Python, and JS/WASM—writing 5 million cells in 28.3 ms in Rust, streaming Arrow PyCapsule tables from PyArrow, Polars, DuckDB, and pandas without holding the workbook lock during conversion, and crossing the JS/WASM boundary in a single packed TypedArray buffer alongside a zero-WASM `formualizer/arrow` adapter.

Alongside bulk ingest, 0.16.0 makes default workbooks lean and multi-tenant safe: changelog recording is now opt-in (`enable_changelog = false`), row-at-a-time writes scale linearly, deadlines/work budgets/cancellation are enforced inside long-running functions without `IFERROR` swallowing stops, native OOXML `.xlsx` export removes `umya-spreadsheet` from every production build, and another wave of Excel compatibility fixes lands across `LOOKUP`, `SUMPRODUCT`, number-to-text formatting, and sub-second temporal precision.

Product packages are 0.16.0. The parser and common SDK are 4.3.0, and `sheetport-spec` is 0.3.4.

### Highlights

- **Unified 3-method bulk ingest (`set_values`, `set_columns`, `set_cells`) across Rust, Python, and JS/WASM.** Rust ingests 1,000,000 × 5 cells (5M cells) in `28.3 ms` (`6 ns/cell`) via `set_columns` (`93.9 ms` / `19 ns/cell` via `set_values`, `287 MB` peak RSS) and exposes an opt-in `arrow` facade feature (`ColumnData::try_from_arrow`, `Workbook::set_record_batches`). Python validates and converts inputs outside the workbook lock with Arrow PyCapsule support (`__arrow_c_stream__` / `__arrow_c_array__` for PyArrow, Polars, DuckDB, and pandas+pyarrow), NumPy, and the 1-D buffer protocol, while deleting the legacy duplicate `self.sheets` cache. JS/WASM crosses the boundary with a single packed TypedArray buffer, adds safe transferable worker writes, ships a zero-WASM `formualizer/arrow` adapter for `apache-arrow`, DuckDB-WASM, and Flechette, and supports opt-in `arrow-ipc`. (#631, #633, #634, #635, #636, #637)
- **Opt-in changelog by default (`enable_changelog = false`) with explicit history contracts.** Default workbooks across Rust, Python, WASM, and CFFI avoid per-cell changelog overhead unless undo/redo is enabled; calling `undo()`/`redo()` when history is disabled now fails explicitly with `HistoryDisabled`, obsolete history clears cleanly across unjournaled edits, and `changelog_enabled` / `can_undo` / `can_redo` let callers gate UI state. (#630, #632)
- **Multi-tenant safety and budget enforcement.** Request deadlines, work-unit budgets, and cancellation are enforced inside long-running functions and range walks so stops reach callers even under `IFERROR`; wide intermediate arrays (`TRANSPOSE`, `TOROW`) and `LET` range copies are bounded by `materialized_array_cells`; unarmed requests skip request-limit mirror overhead entirely; and Python `Workbook.cancel()` / `reset_cancel()` cleanly cancel running or next blocking evaluations. (#254, #417, #619, #620, #621, #638, #643)
- **Linear row-at-a-time writes via geometric chunk growth.** Unpreallocated row-major `set_value` loops on fresh sheets drop from `23.1 s → 0.87 s` at `32,768 × 10` cells and from `26.6 s → 0.99 s` at `100,000 × 4` cells. (#639)
- **Native OOXML `.xlsx` export, zero `umya-spreadsheet` in production builds, and toolchain refresh.** Built-in native OOXML serialization powers `Workbook::to_xlsx_bytes()`, Python `recalculate_file` routes onto native `xlsx-recalc`, and CFFI loads `.xlsx` via the native reader—removing `umya-spreadsheet` from all production builds (`Cargo.lock` 615 → 522 packages, Python release `.so` −2.49 MB / −9.4%, CI wheel builds −46%). Toolchains and dependencies advance to Rust `1.100.0`, `maturin 1.16.0`, Arrow `60.2`, PyO3 `0.30.1`, Wasmtime `51.0`, and `std::sync::OnceLock` in place of `once_cell`. (#642, #644)
- **Excel compatibility wave.** `LOOKUP` matches Excel's search behavior on errors, mixed types, duplicates, and whole columns (`#586`, `#591`); `SUMPRODUCT` treats text and booleans as `0` (`#641`, `@jayhemnani9910`); number-to-text coercion formats to 15 significant digits (`#587`, `@jayhemnani9910`); `Time`, `DateTime`, and `Duration` preserve sub-second precision (`#632`); `MATCH` accepts Boolean match types (`#582`); and JSON loading preserves exact `f64` precision and sheet order (`#624`, `#626`).

### Breaking changes and upgrading

- **Changelog recording is now disabled by default (`enable_changelog: false`) across Rust, Python, WASM, and CFFI.** (#632) `WorkbookConfig::interactive()`, `Workbook::new()`, `IoConfig::default()`, Python `Workbook(...)`, WASM `new Workbook(...)` / `fromJson` / `fromXlsxBytes`, and CFFI workbook constructors now default to `enable_changelog = false` so bulk writes and ordinary edits avoid per-cell changelog overhead unless undo/redo is requested.
  - **Migration one-liner:**
    - Rust: `Workbook::new_with_config(WorkbookConfig::interactive().with_changelog(true))` or `wb.set_changelog_enabled(true)`
    - Python: `fz.Workbook(enable_changelog=True)` or `wb.set_changelog_enabled(True)`
    - JS/WASM: `new Workbook({ enableChangelog: true })` or `wb.setChangelogEnabled(true)`
- **Calling `undo()` or `redo()` while changelog recording is disabled now returns an explicit error instead of a silent no-op.** (#630, #632) When `enable_changelog` is `false` and no explicit `Workbook::action(...)` journal is present, `undo()` / `redo()` return `Err(IoError::HistoryDisabled)` in Rust, raise `RuntimeError` in Python, and throw / reject with a structured error (`code: "HISTORY_DISABLED"`, `kind: "HistoryDisabled"`) in WASM and `formualizer/worker` (without bumping worker revision). Note that `Workbook::action(...)` (including SheetPort `write_inputs`) still records an explicit undoable journal on a default workbook until a subsequent unjournaled edit clears it. When changelog is enabled with nothing to undo/redo, `undo()` / `redo()` remain `Ok` no-ops; `begin_action` / `end_action` remain no-ops when disabled; and UI callers should gate on `changelog_enabled` / `can_undo` / `can_redo`.
- **New `IoError::HistoryDisabled` variant.** (#632) `IoError` is not `#[non_exhaustive]`, so downstream exhaustive `match` statements on `IoError` must add a branch for `IoError::HistoryDisabled`.
- **`SUMPRODUCT` now treats text (including numeric text) and booleans as `0`, matching Excel.** (#641, @jayhemnani9910) Previously `SUMPRODUCT` coerced numeric strings and `TRUE`/`FALSE` cells into numbers. Formulas that relied on uncoerced booleans—such as `=SUMPRODUCT(A1:A5="x", B1:B5)`—now return `0` as in Excel; use Excel's double-unary or multiplication coercion idiom (`=SUMPRODUCT(--(A1:A5="x"), B1:B5)` or `=SUMPRODUCT((A1:A5="x")*B1:B5)`) instead.
- **Sub-second temporal behavior changes.** (#632) Preserving sub-second fractions on `Time`, `DateTime`, and `Duration` serials (matching Excel) can change formula results for inputs that previously truncated to whole seconds: `=A1=TIME(12,0,0)` on `Time(12:00:00.4)` is now `FALSE`, `HOUR`/`MINUTE`/`SECOND` and `TEXT` on `Time(23:59:59.6)` round to `0:0:0` / the next day, `DateTime(2024-01-01T23:59:59.999999999)` rolls cleanly over to `2024-01-02T00:00:00` (while `9999-12-31T23:59:59.999999` clamps inside Excel's maximum calendar day), and `NOW()` now returns sub-second serials.
- **Python reads cell values directly from the engine.** A previous `None` write no longer hides a spill result. Removing the duplicate cell cache also changes the following behaviors (#633):
  - **Numeric cells read back as `float`.** `Workbook.get_value` and `Sheet.get_cell().value` now return Python `float` for all numeric cells, including cells written with a Python `int` (`5` reads back as `5.0`), matching Excel's IEEE-754 numeric model.
  - **Integers outside `±2^53` raise `ValueError` on write.** Writing Python `int` or 64-bit integer columns (`int64`/`uint64` via NumPy, `array.array`, Arrow, or Polars) outside `[-9007199254740992, 9007199254740992]` now fails atomically during preflight with `ValueError` instead of silently losing precision; cast explicitly to `str` (for IDs) or `float`.
  - **Formula text is canonicalized after graph build.** `Sheet.get_cell().formula` and `Workbook.get_formula` agree everywhere: they return the staged formula text before evaluation and the engine's canonicalized formula text (e.g., `"=SUM(A1:A1)"`) once the dependency graph is built.
  - **`get_value` and `Sheet.get_cell` now acquire the workbook lock and reject callback reentrancy.** Reading a literal cell now waits on the workbook lock like other engine operations and raises on reentrant access from inside a custom Python function callback.
  - **Cell-stored errors preserve `ErrorContext` kind only.** Writing an error value into a cell preserves its `ExcelErrorKind` (e.g. `#N/A`, `#NUM!`); custom `ErrorContext` messages and origin coordinates do not round-trip through cell storage.
  - **Scalar cell writes reject arrays.** Passing a Python `list`, `tuple`, `LiteralValue.array`, or array dict to `set_value` (or as a cell element in `set_values` / `set_cells`) now raises `ValueError` directing callers to `set_values`.
  - **`set_values_batch` is deprecated.** `Workbook.set_values_batch` and `Sheet.set_values_batch` emit a `DeprecationWarning` pointing to `set_values`, now return a `WriteRangeReport` instead of `None`, and propagate structured engine errors (such as `ExcelEvaluationError` for out-of-grid coordinates) instead of wrapping all failures in `RuntimeError`.
- **Evaluation work budgets now include array-lifted lookups and criteria.** Each lookup value is charged for its table and each criteria element for its scanned range. Revisit `max_work_units` if you tuned it to vertex counts. Ordinary range aggregates keep their previous accounting. (#619, #638)
- **Python `Workbook.cancel()` now stops the running or next blocking evaluation.** Calling it before `evaluate_all()`, `evaluate_cell()`, or `evaluate_cells()` makes that call raise `ExcelEvaluationError` with `kind == "Cancelled"`. The call consumes the request. Use `reset_cancel()` to withdraw a pending request before evaluation starts. (#417, #638)
- **Removed unused placeholder `formualizer-workbook` Cargo features (`io_builtins`, `import_range`, `webservice`, `compression`) and `formualizer_workbook::builtins::load_io_builtins`.** None of these features had live runtime implementations; removing them drops unused `reqwest` and `zstd` optional dependencies from the workspace. (#642)
- **Upgraded `rand` from `0.8` to `0.9` in `formualizer-eval`.** Seeded `RAND()`, `RANDBETWEEN()`, and `RANDARRAY()` outputs remain deterministic for a given seed and epoch, but specific numeric sequences differ from `rand 0.8` (`SmallRng` algorithm/sampling update). Upgrading also removes `rand_core 0.6` and the `getrandom 0.2` wasm32 shim from `formualizer-eval`. (#642)
- **Upgraded Apache Arrow crates (`arrow-*`) from `59.2` to `60.2`, `rustc-hash` from `1.1` to `2.1`, `wasmtime` from `43.0` to `51.0` (with `wasmparser`/`wasm-encoder` aligned to `0.263`), `pyo3` from `0.29` to `0.30.1`, and `wasm-bindgen` to `0.2.130`.** Rust CI/release toolchains are aligned to `1.100.0` and `maturin` to `1.16.0`, and `once_cell` is replaced by `std::sync::OnceLock` in `formualizer-parse`. (#642)
- **Removed `umya-spreadsheet` from all production/release builds (`formualizer-python` native & Pyodide, `formualizer-wasm`, `formualizer-cffi`, `formualizer-cli`, and default `formualizer` features).** `umya-spreadsheet` remains available strictly for `formualizer-testkit`, dev-dependencies, and opt-in Rust `umya`/`umya3` features. (#644)
  - **Native OOXML `.xlsx` serializer:** `Workbook::to_xlsx_bytes()` is now powered by Formualizer's built-in native OOXML serializer (available whenever `xlsx-recalc` or `umya` is enabled, including default features and Pyodide) with zero `umya` dependency. It emits valid worksheets, a minimal default stylesheet (`xl/styles.xml`), `<calcPr>`, `date1904` workbook properties, date-system-aware numeric serials for `Date`/`DateTime`/`Time`/`Duration` (including sub-second precision, matching legacy export per #355 without custom `numFmts`), inline strings with full OOXML `_xHHHH_` escaping, booleans, formulas with cached values, and Excel-standard `t="e"` error encoding (classic OOXML errors on literals, classic + `#SPILL!`/`#CALC!` on formula caches, and string fallbacks for engine-only/non-classic literal error tokens so output round-trips cleanly through Excel and `recalculate_xlsx_bytes`).
  - **Python `backend="umya"` removed and `recalculate_file` routed onto native `xlsx-recalc`:** `Workbook.to_xlsx_bytes(backend=None)` now defaults to `"native"`, explicit `backend="umya"` on Python load/export APIs now raises `ValueError`, and `recalculate_file(path, output=None, *, limits=None)` now delegates to the native source-preserving `xlsx-recalc` engine (`XlsxRecalculateOptions::workbook()`) so styles, formulas, and unrelated package parts are preserved while writing typed cached values. Compared to legacy Umya recalculation:
    - `recalculate_file` now honours the workbook's source `<calcPr>` and date system instead of `EvalConfig::default()`.
    - Default safety bounds apply (100,000 formula cells, 64 MiB input/output, 8,000,000 cells, 16,384 columns); pass `limits={...}` to `recalculate_file` (or migrate to `recalculate_xlsx_file(..., limits=...)`) to raise them for larger models.
    - Atomic file replacement refuses symlink destinations for safety; pass the resolved target path or an explicit non-symlink `output` path.
    - The returned dictionary now includes `coverage` (`"complete"` or `"partial"`). When calculation is partial (e.g., circular references or unknown functions), affected caches are invalidated, incomplete cells are folded into `errors` / `total_errors` / `error_summary`, and `status` is `"errors_found"` rather than `"success"`.
  - **CFFI `fz_workbook_open_xlsx` uses the native reader:** `formualizer-cffi` now loads `.xlsx` files via `CalamineAdapter` (`NativeXlsxAdapter`) instead of `UmyaAdapter`. Formula cells read empty via `fz_workbook_get_cell_value` until evaluated (matching native Python's default; previously `UmyaAdapter` returned cached formula values immediately on open).

### Added

- **Rust bulk writes.** `Workbook::set_values` takes rows, `set_columns` takes equal-length `ColumnData` buffers, and `set_cells` takes a sparse `CellBatch` with the last write winning at duplicate coordinates. Each returns a `WriteRangeReport`. A shared region-write primitive reconciles overwritten formulas, spills, temporal formats and dependent cells. A batch that fits enabled history is one undo step. An oversized batch clears history. (#631)
- **Opt-in Rust `arrow` feature** on the `formualizer` facade exposes `ColumnData::try_from_arrow` and `Workbook::set_record_batches`. Packed `Date` and `Time` tags preserve those types independently of `DateTime`, including at midnight and through undo/redo. (#631, #635)
- **JS/WASM bulk writes** on Sheet and Workbook accept rows (`setValues`), typed columns (`setColumns`), or sparse coordinates (`setCells`). Workers copy by default and can transfer whole buffers on request. The JS-only `formualizer/arrow` adapter imports table columns. Source builds with `arrow-ipc` also accept uncompressed IPC streams and files. (#627, #634)
- **History inspection** in Rust, Python, JS/WASM and workers reports whether recording is enabled and whether undo or redo is available. (#630)
- **Python bulk ingest APIs (`set_values`, `set_columns`, `set_cells`) and `WriteRangeReport`.** (#633) Added `Workbook` / `Sheet` methods for high-throughput writes that validate input before taking the workbook write lock and return `WriteRangeReport(start_row, start_col, end_row, end_col, history_cleared)`:
  - `set_values(row, col, rows)` for dense (including ragged) row-major Python sequences.
  - `set_columns(row, col, data, *, headers=False)` for columnar ingest from Arrow PyCapsule producers (`__arrow_c_stream__` / `__arrow_c_array__`: PyArrow, Polars, DuckDB, pandas with PyArrow), 1-D buffer-protocol arrays (`numpy.ndarray`, `array.array`, `memoryview`), dicts/mappings, and sequences of columns.
  - `set_cells(cells)` for sparse `(row, col, value)` triples or `{(row, col): value}` mappings with last-write-wins semantics and exact preservation of Python `date`, `datetime`, `time`, and `timedelta` types.
- **Python bulk input support.** Accepted NumPy integer and floating scalars (including float16), big-endian numeric columns, and sparse coordinates implementing `__index__`. PyArrow chunked columns retain nulls across chunks. Conversion errors identify the column, masked NumPy columns with missing entries are rejected, and dict writes use the key/value pairs present at the start of conversion. (#636)

### Performance

- **Linear row-at-a-time writes.** Geometric chunk growth eliminates quadratic reallocation when appending rows on a fresh sheet without preallocation: `32,768 × 10` cells drops from `23.1 s` to `0.87 s` and `100,000 × 4` cells drops from `26.6 s` to `0.99 s`. (#639)
- **Zero-overhead unarmed request-limit path.** Requests with neither a deadline nor a `max_work_units` budget skip allocating and synchronising the per-request limit mirror, polling the caller's cancellation token directly instead. (#643)
- **Faster `DDB` and `FREQUENCY`.** Accelerated long `DDB` schedules with a closed-form calculation (`3.2 s → <1 ms`) and `FREQUENCY` with binary search over bins (`>60 s → 0.39 s`). (#638)

### Excel compatibility

- **`LOOKUP` searches the way Excel does.** Errors and values of another type in the lookup vector no longer turn the search left: `=LOOKUP(2,1/(A1:E1<>""),A1:E1)` returns the last non-blank value of the row, as in Excel, instead of the first. Values change on unsorted data and runs of duplicates, which now give the position Excel's search reaches (`LOOKUP(1,{1,1,1,1,1,0,1})` is the 5th value, not the 7th). A number no longer matches numeric text, booleans or blank cells (`LOOKUP(2,{1,"2",3})` is 1), texts are compared as texts, and numbers exactly. Whole-column references, including through `INDIRECT`, are searched over all their rows, and the array form over whole columns searches the first column when the reference is taller than wide. A result array that is too short, and a 2-D result, give `#N/A`. A 2-D lookup vector in the vector form is searched like the array form. (#586, #591)
- **`SUMPRODUCT` treats text and booleans as `0`.** Numeric strings and `TRUE`/`FALSE` cells in `SUMPRODUCT` arguments now contribute `0` instead of coercing to numbers, matching Excel (`SUMPRODUCT(A1:A5, B1:B5)` ignores text and booleans while `--A1:A5` still coerces explicitly; errors still propagate and dates keep their serial numbers). (#641, @jayhemnani9910)
- **Numbers written into text round to 15 significant digits.** `&` and text functions (`CONCATENATE`, `TEXTJOIN`, `LEN`, `ASC`, `REPT`, etc.) now format numbers using Excel's 15-significant-digit rule instead of Rust's shortest round-trip `f64` string, so `="Total: "&(0.1+0.2)` yields `"Total: 0.3"` rather than `"Total: 0.30000000000000004"`. (#587, @jayhemnani9910)
- **Sub-second temporal precision across `Time`, `DateTime`, and `Duration`.** `formualizer_common::time_to_fraction` and new shared fractional-day helpers (`fraction_to_time`, `duration_to_days_fraction`, `days_fraction_to_duration`, `try_serial_to_datetime_subsec_for`) preserve sub-second precision instead of truncating to whole seconds across all scalar, batch, and bulk write paths (`set_value`, `set_values`, `set_columns`, `set_cells`, both logged and fast paths). Precision limits follow IEEE-754 `f64` serial resolution: `DateTime` round-trips exact microseconds before ~2079-06-06 and exact whole seconds / milliseconds through year 9999; `Time` round-trips exact nanoseconds; `Duration` round-trips exact whole seconds, milliseconds, and microseconds up to 10+ years (positive and negative). (#632)
- Accepted Boolean `MATCH` types (`FALSE` for exact, `TRUE` for approximate), including computed Booleans. (#582, #629)
- Returned `#VALUE!` from `LINEST`, `LOGEST`, `TREND` and `GROWTH` for empty or incomplete input matrices. (#623, #629)

### Fixed

- Included canonical `LICENSE-MIT` and `LICENSE-APACHE` files in `sheetport-spec` `0.3.4` crate archives and enforced license-file coverage across all published crates in release preflight tests. (#443)
- Preserved all significant digits of binary64 numbers when loading JSON. (#624, #629)
- Preserved JSON sheet order so `SHEET()` returns the expected index. (#626, #630)
- Fixed evaluated formulas reading back as blank or as a previous literal after overwriting values in a batch. (#625, #629)
- Rejected invalid 1-based Excel coordinates before mutating a batch. Range writes now enforce configured sheet dimensions and logical-cell limits before allocation. (#622, #629, #630)
- Accepted serialized and inspected error objects in JS cell writes, preserved negative zero, and converted dates using the UTC instant. Invalid dates produce `#NUM!`. Unknown error codes, unsupported objects and nested scalar arrays raise `TypeError`. (#626, #630)
- Cleared obsolete undo/redo history after unjournaled edits. Toggling recording closes open groups, and disabling it clears logged history. (#630)
- Protected cached external sheets against batch and formula edits and cleared stale external-formula refusals on overwrite. (#630)
- Avoided allocating intervening columns on a far-right write and fixed column insertion into an empty-width sheet with existing row chunks. (#630)
- Validated JS bulk inputs, including coordinates, error tokens, packed text and boolean columns, before committing any chunks. If the engine rejects a later chunk, workers now notify subscribers about earlier committed writes. Cancelled or disposed requests preserve caller buffers, and a structured-clone error no longer leaves a mutation in flight. (#637)
- Fixed Arrow time values, per-chunk dictionaries, Decimal128 rounding and fixed-offset timestamps in JS. CI now reads back actual Apache Arrow JS and Flechette tables, including slices and nulls, and exercises the optional IPC build. (#637)
- Checked request deadlines, work limits and cancellation inside long-running functions and range walks. A stop reaches the caller even under `IFERROR`, and unfinished results retain their previous values. (#254, #619, #638)
- Bounded wide intermediate arrays and `LET` range copies by `materialized_array_cells`. When `TRANSPOSE` or `TOROW` exceeds the array budget, the function returns `#NUM!` and `SUM` propagates that error. An over-budget `LET` range copy binds `#NUM!`, so an unused binding leaves the body’s result intact. One-row spills allocate storage for their actual height. (#620, #621, #638)
- Fixed shifted rows and missing calculated values when new writes extend a sheet after a large row insertion. (#639)

## [0.15.0] - 2026-11-21

Formualizer 0.15.0 is a **major performance release** alongside a broad wave of **Excel compatibility fixes**. Seven targeted engine and workbook optimizations wipe out quadratic bottlenecks that show up in real-world spreadsheets: full-column array formulas, rolling horizontal `COUNTIFS`/`SUMIFS` across financial-model periods, inserting or deleting rows in large models (and hitting undo/redo), thousands of `VLOOKUP`/`MATCH` lookups into large reference tables, whole-column `SUM(A:A)` summaries, iterative circular-reference models, and long interactive editing sessions.

On the compatibility side, runtime cycle detection is now the default so guarded circular formulas evaluate instead of failing with `#CIRC!`, `CELL("filename")` and `SINGLE` join the function set, legacy CSE array formulas and date-text coercion match Excel closely, and `BESSELI`/`BESSELK` reach full IEEE 754 double precision.

Product packages are 0.15.0. The parser and common SDK remain 4.2.0, and `sheetport-spec` remains 0.3.3.

### Highlights

- **Full-column array formulas stay fast (505×–568× faster).** Writing `=SUM(A1:A1048576 * B1:B1048576)` or filtering an entire column with `=FILTER(A:A, B:B="Active")` no longer materializes a million trailing blank cells. `RangeView` preserves uniform trailing regions (`RangeTail`) through arithmetic, criteria matching, and `FILTER`, keeping Excel's exact blank semantics at a fraction of the time and memory. (#589)
- **Horizontal rolling `COUNTIFS`/`SUMIFS` up to 25× faster.** Financial and operational models often lay time periods across columns and scan rolling windows along a row (for example, counting zero-revenue months across 36 columns with `=COUNTIFS(B5:AK5, "0")`). Criteria masks now slice only their own column instead of every column in the view—turning a 5.4-second 36-column rolling workload into 214 ms, and cutting evaluation of a real 84,000-formula model from 688 ms to 318 ms. (#616, @rdanhau)
- **Instant row/column edits, undo, and redo at scale (69×–180× faster).** Inserting a row into the middle of a multi-thousand-formula forecast, then undoing and redoing it, now batches dirty propagation into a single linear pass instead of rescanning the dependency graph per shifted formula. On 8,000 affected formulas, `insert_rows` drops from 4.4 seconds to 25 ms, `undo` from 8.7 seconds to 127 ms, and `redo` from 8.7 seconds to 87 ms. (#577)
- **Repeated `MATCH`/`VLOOKUP`/`XLOOKUP` lookups up to 1,809× faster.** Pricing sheets, tax brackets, and dimension-table joins that look up thousands of rows against the same large table now reuse cached sorted approximate projections and stream uncached scans directly without materializing full columns. (#414)
- **Whole-row and whole-column aggregates without fallback (11.8×–48.5× faster).** Summary formulas like `=SUM(A:A)`, `=AVERAGE(2:2)`, or open-ended ranges like `=COUNT(A2:A)` now stay on the vectorized `AggregateKernel` instead of falling back to cell-by-cell evaluation. (#387)
- **Iterative circular models scale linearly (1.9×–6.7× faster).** Models with debt/interest sweeps or large converging/diverging strongly connected components no longer perform quadratic live-edge and overlay scans on every iteration pass, cutting range-reading 1,000-cell SCC evaluation nearly in half (and up to 6.7× on larger SCCs) while speeding up 10,000 iterative pairs by 22–28%. (#133)
- **Bounded memory for long interactive editing sessions.** Interactive workbooks now cap undo/change history at 10,000 events with O(1) ring-buffer eviction by default, preventing unbounded memory growth during hours of live grid edits or high-frequency batch mutations. (#366)
- **Runtime cycle detection by default.** Formulas that only look circular statically—like `=IF(use_override, override_cell, circular_fallback)`—now evaluate cleanly as in Excel instead of stamping `#CIRC!` across downstream cells. (#570, @juchom)

### What gets faster in real workbooks

- **FP&A and multi-year financial models:** Rolling period windows (`COUNTIFS`/`SUMIFS` across monthly or quarterly columns) run up to 25× faster, `SUM(A:A)` rollups run up to 48× faster, and iterative interest/cash-sweep loops run 1.9×–6.7× faster.
- **Large pricing, rate-card, and ERP lookup sheets:** Thousands of approximate or exact `VLOOKUP`, `HLOOKUP`, `MATCH`, `XLOOKUP`, and `XMATCH` calls over 50k-row tables reuse cached projections (up to 1,809× faster on repeated lookups), and loading XLSX files packed with filled-down `INDEX/MATCH` formulas avoids redundant triple-parsing during legacy-intersection lowering.
- **Interactive spreadsheet editors and SheetPort services:** Inserting/deleting rows and undoing/redoing edits in large sheets drops from multi-second stalls to tens of milliseconds, while bounded ring-buffered history keeps long-lived workbook sessions at steady memory.
- **Full-column formulas from Excel users:** Sheets that reference `A1:A1048576` or `$A$2:$A$1048576` inside array arithmetic, `COUNTIF`/`SUMIF`, or `FILTER` no longer blow up latency or RAM.

### Added

- `SINGLE`, which Excel writes for `@` as `_xlfn.SINGLE`, now evaluates as implicit intersection instead of `#NAME?`. (#565, @juchom)
- `ArgSchema::date_serial_scalar()`: a scalar argument that reads date and time text as a serial (`CoercionPolicy::DateTimeSerial`), as Excel's date functions do. (#576, @yousefmansy1)
- `WorkbookConfig::DEFAULT_INTERACTIVE_HISTORY_LIMIT` (`10_000`), `ChangeLog::with_max_changelog_events`, `ChangeLog::max_changelog_events`, `ChangeLog::set_max_changelog_events`, `ChangeLog::next_seq`, and `ChangeLog::drain_open_compound_spill_cleared`. (#366)

### Breaking changes and upgrading

- **Interactive undo history is now bounded to 10,000 events by default.** `WorkbookConfig::interactive()` sets `max_changelog_events = Some(10_000)` and caps `UndoEngine` history accordingly; oldest entries are evicted in O(1) once full. Call `set_max_changelog_events(None)` (or construct an unbounded `ChangeLog`) if you require unlimited audit history. (#366)
- `args::parse_criteria` turns a date value (`LiteralValue::Date`) into its serial, `Eq(Number)`, instead of `Eq(Date)`, so the predicate also matches numeric text such as `"36459"`, as a number criterion does. Its serials are in the Excel 1900 system; the engine parses criteria in the workbook's own system. (#576, @yousefmansy1)
- **Text criteria match the same cells on every path.** `COUNTIF`'s criteria mask folds case by Unicode simple case folding (`ος` = `οσ`, `s` = `ſ`) and its `?` is one character; the scalar criteria matcher compared plain lowercase and matched `?` against one byte. The matcher now folds and counts characters as the mask does, so values change for non-ASCII text in `COUNTIFS`/`SUMIFS`/`AVERAGEIFS` with a 1×1 criteria range, `MAXIFS`/`MINIFS`, the database functions, and wildcard criteria over a column that also holds numbers, booleans or blanks: `COUNTIFS(A1,"ΟΣ")` over `οσ` is now 1, and `COUNTIF(A1:A2,"caf?")` over `café` and `7` is now 1. (#566, @mcdonaldsam)
- **Loops that never run no longer give `#CIRC!`.** Runtime cycle detection is now the default (`CycleDetection::Runtime`): the cells of a circular reference are calculated, and only a loop whose reads actually happen is stamped `#CIRC!`. A loop closed only through an `IF` branch that is not taken (`A1 =IF(FALSE,B1,10)`, `B1 =A1*1.1`) now gives `10` and `11`, as in Excel and LibreOffice, instead of `#CIRC!` in both cells and in every cell that reads them, and `recalculate_xlsx_*` no longer refuses such a workbook. `CELL` reads the value of its reference only for `contents` and `type`, as `ISFORMULA` and `SHEET` already did, so `=CELL("filename",A1)` in `A1` of a loaded workbook is not a circular reference either; typing a formula that refers to its own cell, this one included, is still refused. Array formulas inside a static loop are still `#CIRC!`, and so is a loop that does run, with the cells that read it. `last_cycle_telemetry()` now reports these loops by default. To keep the previous behavior, set `CycleConfig { detection: CycleDetection::Static, .. }` (Python `cycle_detection = "static"`, JavaScript `cycleDetection: 'static'`). (#570, @juchom)

### Performance

- **Uniform tails in array expressions.** `RangeView` represents uniform trailing rows and columns via a 2D `RangeTail`, avoiding full-column materialization in binary array ops, criteria evaluation, `FILTER`, and shape expansion while preserving Excel's blank-cell semantics (505×–568× faster on full-column array workloads). (#589)
- **Single-column criteria masks along rows.** `compute_criteria_mask` narrows nonempty, untailed multi-column views to the target column before slicing Arrow buffers, eliminating O(width²) work for horizontal `COUNTIF(S)`, `SUMIF(S)`, and `AVERAGEIF(S)` ranges (up to 25× faster on 36-column sliding windows). (#616, @rdanhau)
- **Linear structural dirty propagation.** Structural row/column edits, undo, and redo batch dirty propagation through a deferred dirty guard instead of rescanning the graph on each shifted formula (69×–180× faster at 8,000 affected formulas). (#577)
- **Cached sorted approximate lookup projections and streaming lookups.** `MATCH`, `VLOOKUP`, `HLOOKUP`, `XLOOKUP`, and `XMATCH` reuse cached sorted approximate projections across calls and stream uncached scans directly from `RangeView` (up to 1,809× faster on repeated lookups). (#414)
- **Full-axis and open-ended `AggregateKernel`.** Whole-row (`1:1`), whole-column (`A:A`), and open-ended (`A2:A`) references execute directly on the vectorized aggregate path with zero fallback (11.8×–48.5× faster). (#387)
- **Linear iterative SCC evaluation.** Iterative circular-reference evaluation avoids O(|SCC|²) live-edge and overlay scans and adds an O(1) fast path when a single overlay fragment covers the evaluated slice (1.90×–6.69× faster on range-reading divergent SCCs; 1.28× faster on 10,000 iterative pairs). (#133)
- **Bounded ring-buffer undo and change logs.** `ChangeLog` and `UndoEngine` use O(1) front-evicting storage under the default 10,000-event interactive cap. (#366)
- **Cached legacy-intersection rewrite shapes on XLSX load.** `legacy_formula::Lowerer` caches rewritten wrap spans, skipped shapes, and A1 range shapes across filled-down formulas instead of re-tokenizing and re-parsing every `INDEX/MATCH` or range formula during workbook load (saving up to 34%–51% load time on real operational and lookup-heavy workbooks). (#615)
- **Consolidated ZIP/XML dependencies and Arrow concatenation.** Trimmed redundant ZIP/XML crates and tightened Arrow chunk concatenation on load. (#563)

### Excel compatibility

- `CELL("filename")` returns the directory, `[file name]` and sheet of its reference, such as `C:\dir\[Book1.xlsx]Sheet1`, from the path a host passes to `Workbook::set_workbook_path` or `Engine::set_workbook_path`, and updates when the sheet is renamed or the path changes. Loading a file does not supply its path. With no path the workbook's identity is unknown, which gives `#VALUE!` and is reported as an unavailable operation; an empty path is a workbook never saved, which gives empty text. (#555, @mcdonaldsam)
- Loaded XLSX workbooks preserve Excel's legacy implicit-intersection semantics for ordinary formulas even when no calculation chain is present. (#574)
- `BESSELI` and `BESSELK` now compute modified Bessel functions to full IEEE 754 double precision (`~1e-15` relative error across integer orders and moderate to large arguments) instead of losing accuracy past small arguments. (#596)
- Legacy CSE (`Ctrl+Shift+Enter`) array formulas loaded from XLSX preserve their fixed output extents, clear stale delta overlays on spill commit (including `>=50`-row spills), handle `cm="0"` and empty `<f t="array"/>` follower tags, and accept single-cell CSE formulas without a `ref` attribute. (#597)

### Fixed

- `IPMT` and `PPMT` with `type = 1` (payments at the start of each period) now deduct the period-start payment before accruing interest, matching Excel across all periods. (#594)
- `WORKDAY`, `WORKDAY.INTL`, `NETWORKDAYS`, and `NETWORKDAYS.INTL` now count date-typed cells (such as `DATE(...)` results) inside holiday ranges instead of skipping them. (#593)
- `IMSUB`, `IMSUM`, `IMPRODUCT`, and `IMDIV` now preserve the `j` imaginary unit suffix even when one or both operands are purely real (`=IMSUB("4","2j")` returns `"4-2j"`). (#595)
- Volatile array follower cells saved by Excel as empty `<f ca="1"/>` tags are treated as array outputs rather than blocking recalculation. (#583, @juchom)
- A chain of self-based `OFFSET` periods (`C1 = OFFSET(C1,0,-1)*2`, …) with a dynamic reader of every period (`=SUM(OFFSET(C1,0,0,1,1))`) no longer fails with "dynamic dependency evaluation did not converge after 5 replans" from seven periods on. Cycle-unit members are now committed together when the unit finishes. (#575, @Shirlineyn)
- `_` and `%` in a text criterion are literal in family execution, as they already were elsewhere. A filled-down `=COUNTIF($A$1:$A$40,C1)` with `a_c` or `50%` in column C counted `abc` or `50x` too, because the family kernel passed the criterion to Arrow `ilike` unescaped. (#567, @mcdonaldsam)
- Arithmetic reads ISO date text with a lowercase `t`: `="1999-10-26t00:00"+0` is 36459, as it already was with an uppercase `T` and as in Google Sheets. (#576, @yousefmansy1)
- Date functions read date text. `=YEAR(A1)` with A1 holding the text `10/26/1999` returned `#VALUE!`; it now returns 1999, as Excel does, and `A1` stays text. This covers the date arguments of `DAY`, `MONTH`, `YEAR`, `HOUR`, `MINUTE`, `SECOND`, `WEEKDAY`, `WEEKNUM`, `ISOWEEKNUM`, `EDATE`, `EOMONTH`, `DATEDIF`, `DAYS`, `DAYS360`, `YEARFRAC`, `NETWORKDAYS(.INTL)` and `WORKDAY(.INTL)`. (#576, @yousefmansy1)
- `NETWORKDAYS(.INTL)` and `WORKDAY(.INTL)` count date text in their holiday lists: `=NETWORKDAYS(A1,A2,A2)` with A1:A2 holding the text `10/26/1999` and `10/27/1999` is 1, as in Excel. Other text is still skipped. (#576, @yousefmansy1)
- An equality criterion that is a date or a number counts text cells holding that date (`COUNTIF`, `SUMIF(S)`, `COUNTIFS`, `AVERAGEIF(S)`, `MAXIFS`/`MINIFS`, and D-functions), and criteria read dates in the workbook's own 1900/1904 date system. (#576, @yousefmansy1)
- `@` on a `LET` local or `LAMBDA` parameter (`=LET(x,7,@x)`, `=LET(rng,A1:A10,@rng)`) uses the local, as `SINGLE` does, instead of giving `#NAME?` or the value of a workbook name with the same spelling. (#580, @juchom)

## [0.14.0] - 2026-11-08

Recalculation no longer has to finish before your program can do anything else. A 0.14 recalculation is a job you can run in slices of a few milliseconds, pause, resume, cancel, or point at the cells someone is looking at. Values already computed are kept. The same model works in Rust, in Python (including asyncio) and in JavaScript, and a new `formualizer/worker` entry runs a whole workbook off the main thread.

Two more things change how Formualizer fits into real systems. Recalculating an XLSX file no longer has to be all or nothing: the workbook profile computes everything it can and reports exactly what it could not. And SheetPort can now feed native Excel tables, so a spreadsheet model becomes a typed function that takes a table of any length.

Product packages are 0.14.0. The parser and common SDK are 4.2.0.

### Highlights

- **Interruptible, resumable recalculation.** Step a recalculation under a time or work budget, pause and resume it, or cancel it. Edits made between steps join the running job. Visible cells can be computed first, and you can see which cells are still pending. Completed results survive pause and cancel.
- **A workbook in a Web Worker.** `formualizer/worker` gives you a typed async client for a workbook running in a browser worker or a Node `worker_threads` thread. It recalculates in the background and streams the cells in view, including as transferable columnar frames, while your page stays responsive. The client side loads no WASM.
- **Python asyncio.** `await wb.evaluate_async(budget_ms=5)` recalculates without blocking the event loop. Native steps release the GIL, and cancelling the task cancels the recalculation.
- **Partial results instead of refusals.** With `profile="workbook"`, source recalculation applies the file's saved calculation settings, recalculates everything it can and reports exactly which functions and cells it could not handle, instead of rejecting the whole workbook. `require_complete` keeps the strict guarantee when you need it.
- **SheetPort writes native Excel tables.** Bind a table port to `Orders` and send 3 rows or 3,000: the table grows or shrinks, structured references follow, and one undo puts it back. Large table writes are about 3 times faster at 150 rows and 4 times faster at 2,000.
- **One bad function can't take the engine down.** A panic in a native or custom function now becomes a `#VALUE!` in that cell and is reported as a coverage gap.

### What you can build with it

- **Spreadsheet interfaces that stay responsive.** Run a large model in a worker, render the viewport as values arrive, and let people keep typing while a recalculation is in flight. Scrolling re-prioritises the running job, so the cells on screen are computed first.
- **Spreadsheet-backed services.** Serve many workbook requests from one Python event loop or Node process, give each a deadline, and cancel cleanly when a client goes away.
- **Workbooks as APIs.** Describe the inputs and outputs of a pricing or planning model with SheetPort, write a request's rows into its tables, evaluate, read the outputs, and `undo()` to reset the warm workbook for the next request.
- **Batch and agent pipelines over real files.** Recalculate thousands of XLSX files and get a precise account of each: complete, partial with the unsupported functions and affected cells listed, or refused for a stated reason.

```js
import { createWorkbookWorker } from 'formualizer/worker';

const wb = await createWorkbookWorker(
  new Worker(new URL('formualizer/worker-entry', import.meta.url), { type: 'module' }),
  { autoRecalc: true, autoRecalcBudgetMs: 5 },
);
await wb.subscribeViewport({
  rect: { sheet: 'Model', startRow: 1, startColumn: 1, endRow: 40, endColumn: 12 },
  mode: 'values',
  onFrame: (frame) => render(frame),
});
```

```python
result = await wb.evaluate_async(budget_ms=5, priority=[("Model", 1, 1, 40, 12)])
```

See [Interruptible Recalculation](https://www.formualizer.dev/docs/guides/interruptible-recalculation) for the full API in each language.

### Upgrading

- **Most applications need no changes.** Existing evaluation calls keep their signatures and behaviour, and the strict profile stays the default for source recalculation.
- **Rust: new fields on the XLSX recalculation structs.** `XlsxRecalculateLimits`, `XlsxRecalculateOptions` and `XlsxRecalculateResult` gain fields for limits, profile, calculation settings, coverage and diagnostics. Struct literals that list every field need updating; build the option structs with `..Default::default()`.
- **Rust: new enum variants.** `IoError` adds `CalculationDeferred` and `InvalidOptions`, `OverlayValue` adds `FunctionPanicked`, and `ChangeEvent` adds `TableResized`. Exhaustive matches need a new arm or a wildcard. The common SDK's new `ExcelErrorExtra` and `ResourceExhaustionReason` variants are on non-exhaustive enums.
- **`ParserError.position` is a byte offset everywhere** (SDK 4.2.0). It is the zero-based UTF-8 byte offset of the offending token, or the formula's byte length at the end of input; some errors used to report a token index. Positions in Python and WASM error messages (`... at position N`) change accordingly. Code that indexes the formula by character or UTF-16 code unit needs to convert. (#561, @mcdonaldsam)
- **A union of constants no longer parses.** `=1,000` is refused, as Excel does, rather than read as the union of 1 and 0. `=A1,B1` and `=SUM(1,000)` are unchanged. (#560, @mcdonaldsam)
- **Other evaluation calls wait for an active job.** While an explicit recalculation job is running, calls such as `evaluate_all` return an error carrying `ExcelErrorExtra::RecalcJobActive` instead of interleaving with it.
- **An internal engine panic retires that engine.** It refuses further evaluation and edits; check `is_poisoned()` and create a new workbook. Panics in functions only affect their cells.
- **Per-cell error messages are reported only when they are the real cause.** 0.13 filled messages by reading the formula text, which could name the wrong cause, for example `Unknown function: SPDVOL` for `IFERROR(SPDVOL(1),NoSuchName)`. 0.14 reports a reason only when it is certain, such as a cell whose formula is an unknown function call (`=SPDVOL(A1)` gives `Unknown function: SPDVOL`, in the file's spelling); other error cells in `formualizer recalc --check` and the recalculation summaries show the error code without a message.

### Interruptible recalculation

- **Rust.** `begin_recalc`, `step_recalc` and `recalc_with` on `Engine` and `Workbook` run a recalculation as a job. Each step stops at the first safe boundary after its budget. A step reports phase, progress within the pass and the regions that changed. `prioritize_recalc` moves visible cells to the front, and `has_pending_in_rect` tells you whether a viewport is up to date. `Engine::evaluate_all_until` offers the same continuation without an explicit job. Work and deadline limits apply to the whole job, not to each step.
- **Python.** `wb.begin_recalc()` returns a job you can step or iterate. `wb.recalc(budget_ms, on_step=...)` drives it synchronously and pauses when the callback returns `False`. `evaluate_async` runs steps on a worker thread with the GIL released and calls progress callbacks on the event loop. In Pyodide, it yields between steps. Active-job conflicts raise `RecalcAlreadyPendingError` and `RecalcJobActiveError`.
- **JavaScript.** `wb.beginRecalc({ priority })` returns a `RecalcJob` you can step. `wb.recalc()` and `wb.evaluateWithYield()` drive it, with `AbortSignal` cancellation and a real task turn between steps. Errors carry a typed `code` such as `ALREADY_PENDING` or `RECALC_JOB_ACTIVE`.
- **Workers.** `createWorkbookWorker`, `attachWorkbookWorker` and `createInProcessWorkbookWorker` cover the browser and Node. Every reply carries the workbook revision, the evaluated revision and the last acknowledged client edit, so optimistic UIs can reconcile. Viewport subscriptions deliver `values`, `snapshots`, `deltas` or transferable `columnar` frames with built-in flow control. Workers can also host SheetPort sessions and custom functions, registered in the worker, loaded from a module, or (opt-in) from source.
- **Panic containment.** Panics in native functions, custom functions, metadata and resolver callbacks and clock providers become typed `#VALUE!` errors on the cells that executed them. `IFERROR` can catch the value, but the gap is still reported, so `require_complete` refuses the result.

### Source recalculation

- **Workbook profile.** `profile="workbook"` (Python), `{ profile: 'workbook' }` (JavaScript) or `XlsxRecalculateProfile::Workbook` (Rust) applies the file's saved iteration, cycle and calculation settings, with overrides for seed, clock and time zone.
- **Complete, partial or deferred.** Results report coverage, operation diagnostics (unavailable or unverified functions and modes, with sample cells), and which cached values were invalidated. Partial results keep every independent result and clear only the affected caches. Corrupt packages, cancellation, resource exhaustion and output failures are still errors.
- **Sparse sheets admitted.** A worksheet's declared size no longer counts as work; actual byte, cell and formula limits still apply.
- **Portable limits.** The same finite limits and option validation apply across Rust, Python and WASM/TypeScript.

### SheetPort

- **Native table ports.** `location: { table: { name: Orders, area: body } }` binds a table port to an Excel table. Columns are matched by header name in any order; writes resize the table, clear rows past the new end and keep structured references current. See [Native Excel Tables](https://www.formualizer.dev/docs/sheetport/manifest-format#native-excel-tables).
- **Reversible.** A table write and its resize are one undoable action. Undo, redo and a failed action restore both the values and the table's size. Writing zero rows leaves Excel's required blank row in place but reads back as an empty table.
- **Faster writes.** Batch writes reserve sheet storage once and propagate changes once per batch, including during undo and redo. In a native release benchmark, table writes are 2.96 times faster at 150 rows and 4.29 times faster at 2,000 rows.
- **Rust.** `resize_table` and `resize_table_body` on `Engine`, `Workbook` and their actions; `TableMetadata::empty_body`.

### Performance

- **Array criteria count in one pass.** `COUNTIF` with an array of equality criteria, as in the distinct-count idiom `SUM(1/COUNTIF(A1:A20000,A1:A20000))`, builds one index of the range instead of scanning it once per criterion: about 21 ms over 20,000 cells of ASCII text. Matching keeps COUNTIF's Unicode case rules. (#559, @mcdonaldsam)
- **Array lookup values read the table once.** `LOOKUP` with an array of lookup values reads its lookup and result vectors once per call, so 1,000 lookups into a 10,000-row table take under 100 ms. (#549, @mcdonaldsam)

### Excel compatibility

- `SUMIF`, `SUMIFS`, `COUNTIF`, `COUNTIFS`, `AVERAGEIF` and `AVERAGEIFS` return one result per criterion when the criterion is an array. (#546, @mcdonaldsam)
- `ISNUMBER` and the other `IS*` functions test each element of an array or range. (#547, @mcdonaldsam)
- `XLOOKUP` and `XMATCH` look up each element of an array lookup value. (#548, @mcdonaldsam)
- `MATCH`, `VLOOKUP`, `HLOOKUP` and `LOOKUP` look up each element of an array lookup value. Shared formulas saved without a complete calculation chain now get Excel's legacy implicit intersection, so they load and calculate row by row. (#549, @mcdonaldsam)
- `^` and `POWER` return the real odd root of a negative base: `=(-8)^(1/3)` is `-2`. (#550, @mcdonaldsam)
- An error criterion such as `"#N/A"` matches cells holding that error. (#551, @mcdonaldsam)
- Rich-value metadata that only describes a formula's cached value no longer blocks loading or recalculation. (#552, @mcdonaldsam)
- Ordinary loading ignores the saved children of a dynamic array, so a recalculated spill is not blocked by its own old values. (#553, @mcdonaldsam)
- Formulas that read a linked workbook's defined names, such as `=SUM([1]!Sales)`, use the values cached for that link, in recalculation and in ordinary loading. A local name with the same spelling stays separate. (#554, @mcdonaldsam)
- `HSTACK` and `VSTACK` pad uneven inputs with `#N/A`. `UNIQUE` keeps column orientation. `SORTBY` validates its criteria and sorts along either axis. Approximate descending `XLOOKUP` searches the right way. `CEILING` rounds two negatives away from zero and keeps exact decimal multiples.
- `TYPE` classifies errors as Excel does, and `ISFORMULA` follows references.

### Fixed

- Inserting or deleting rows and columns no longer overwrites shifted values or leaves stale spill results.
- A spill that shrinks no longer erases values typed into its old area. Removing a blocking value recalculates only the spills that were waiting on it.
- An `INDIRECT` into a cell that a spill later fills now recalculates, including on the first parallel request.
- Redefining a name, or a name recovering from an error, now recalculates every formula that depends on it, directly or through other names.
- Partial cache publication preserves source formulas and package structure and also discards rich-value metadata for invalidated cells.
- Unknown-function names in reports keep the file's spelling, and different spellings of one function are counted together.

### Known limitations

- What-If tables, saved iterative seeds and external-data refresh are not implemented. Complete coverage means no known gaps, not a proof of equivalence with Excel.
- Jobs evaluate on one thread. A single long unit (a large family of formulas, a cycle or a slow custom function) can overrun a step's budget; use a worker to keep a UI responsive.
- Seeded `RAND()` streams remain specific to each target.
- Small-workbook WASM overhead and a WASM linear-memory increase for formula families are tracked as follow-ups.

## [0.13.0] - 2026-10-25

XLSX reading moves in-house: Rust, Python and JavaScript now use Formualizer's native reader by default, without a second production parser underneath it. Ordinary loading reads the workbook data it needs rather than decompressing every picture and attachment along the way. Source-preserving recalculation keeps its stricter whole-package integrity contract, and Umya remains available for rich document editing and export.

### Breaking changes and upgrading

- **Retired the Calamine parser and dependency.** `NativeXlsxAdapter` replaces its implementation. The Rust `CalamineAdapter` name, `backends::calamine` module path and `calamine` / `calamine_integration` feature names remain native compatibility aliases, not an alternate parser or fallback. Python `backend="calamine"` and JavaScript `{ backend: 'calamine' }` also select native. Most binding users can simply omit `backend`.
- **Changed Calamine-specific Rust error types.** The adapter's reader/stream associated error is now `IoError`. Removed `IoError::Calamine(calamine::Error)` and `From<calamine::Error>`; match `IoError::XlsxRead(XlsxReadError)` instead. Removed the adapter-only `external_link_target` accessor and test-only relocation-comparator injection hook. See [the native XLSX migration guide](docs/native-xlsx-migration.md) for replacements and retained interfaces.
- **Changed ordinary loading from whole-package payload validation to selective consumption.** A corrupt or very large unused image, embedded object or other unread payload no longer prevents value/formula loading. Required parts still undergo CRC, decoded-size and actual-output-limit checks. Ordinary loading is not a certificate of every ZIP member's integrity; strict source-preserving recalc retains its full-package checks and refusal policy.
- **Preserved supported rich-document capabilities.** Umya reading, mutable workbook operations and rich writing/export remain available where previously supported. Removing Calamine does not remove all spreadsheet dependencies. The former adapter used Calamine's XLSX reader, not its XLS implementation, so this does not withdraw an existing `.xls` integration.

### Highlights

- **Added explicit broader template recognition in parser SDK 4.1.0.** `template_lex::lex_template_for_certified_ast` recognises invariant sheet qualifiers, names, whitespace, `@` and general functions for callers that independently certify the parsed AST. It is not proof of purity or non-volatility. The existing `lex_template` retains its published 4.0 conservative subset; native source-family ingestion uses the new opt-in path without narrowing its existing recognition.
- **Selected the native XLSX reader by default** across Rust and the Python/JavaScript bindings, including the Python API used by Pyodide. It preserves loaded values/formulas, names and calculation settings, date/time behavior, cached external references and inert-sheet diagnostics. Cached links remain read-only: linked files are never refreshed or opened.
- **Added configurable ordinary XLSX limits before admission.** Rust exposes `XlsxLoadLimits` and additive native constructors; Python accepts keyword-only `load_limits`, including through the SheetPort path helper; JavaScript accepts nested `loadLimits`. Native and legacy backend aliases use the same options and checks.
- **Raised the ordinary compressed-input default to 127 MiB** (133,169,152 bytes). Expanded data has independent defaults: 128 MiB per consumed part and 256 MiB aggregate actual output. Callers can raise or lower these separately; a compressed-size allowance is not a guarantee that the expanded workbook, formulas or engine state fit in memory.

### Loading and safety

- **Skipped decompression of unread payloads**, including shadowed ZIP entries, while retaining the existing Compatible ZIP structure/index checks and consistent selected-member resolution. Images and attachments remain in the retained source; they are not expanded, decoded, executed or removed by a value/formula load.
- **Bounded actual consumed output throughout a load**, including lazy external-cache reads and real metadata rereads. Byte counts are based on emitted data, not trusted ZIP size claims. Existing worksheet buffers move to their consumers without a new retained-part cache. Source and part buffers grow geometrically within their allowance rather than requesting a new exact allocation for every chunk.
- **Kept required-part failures fatal.** CRC errors, declared/actual decoded-size mismatches, resource failures and cancellation cannot disappear into an unavailable external cache or a successful partial workbook. Existing best-effort unsupported-link/name semantics remain separate. Terminal safety failures also prevent subsequent sheet reads and bounds lookups through the same adapter.
- **Validated nested options strictly.** Unknown keys, booleans, negative/fractional/non-finite values and host-unrepresentable numbers are refused; JavaScript also rejects unsafe integers. Zero is a zero allowance, not unlimited. Explicit XLSX-only overrides are rejected on unsupported loading routes instead of being silently ignored.
- **Preserved independent limits and host constraints.** XML/cell/grid protections and engine geometry/formula-spool budgets still apply. Cancellation is cooperative; a single XML token is not a hard real-time cancellation boundary. Browser/WASM memory and address-space limits remain relevant even when a caller raises byte allowances.

### Performance

- **Reduced recalculation ingestion overhead** by removing redundant formula payload staging/publication work, streamlining worksheet scanning, and loading native values/formulas without another general-reader pass. These changes build on the recalculation work in 0.12.0. (#537–#539)
- **Removed decompression and CRC CPU work for unused ordinary-load parts.** The benefit depends on workbook contents; attachment-heavy examples are not representative of every formula/data-heavy workbook. Opaque payloads were already streamed through bounded scratch memory, so skipped expanded bytes must not be described as an equal reduction in peak RSS.
- **Kept benchmark comparisons distinct.** Reader-transition measurements against an already optimized Calamine control are neither an isolated default-switch speedup nor a total 0.12.0-to-0.13.0 improvement. Stage percentages are not additive. No universal speedup, wheel/WASM-size reduction or peak-memory saving is promised here.

### Compatibility and validation

- **Added boundary coverage** for selected versus unread corruption, Stored/Deflated decoded-size mismatches, exact/overflow output budgets, duplicate and Unicode member names, lazy-cache retries, retained source handles and current-position readers. Required-part checks do not depend on auditing unread content first.
- **Expanded binding coverage** for configuration validation, native aliases, Python forwarding/stubs and actual WASM/TypeScript loading. Native-versus-legacy-alias tests check API compatibility, not independent parser equivalence. Pre-retirement differential evidence used the real Calamine implementation; Pyodide wheel/SDK execution remains a separate CI gate.
- **Retained attribution** for the small shared-formula/error routines adapted from Calamine under its MIT license.

### Maintenance and versions

- **Patched documentation-site and comparative-harness dependencies**, including Next.js, PostCSS and transitive dependencies with known security advisories. The documentation site remains a static export. These updates do not change the spreadsheet evaluator's numerical behavior.
- **The Rust product crates, native CLI, Python and npm packages are 0.13.0.** `formualizer-common` and `formualizer-parse` move together to 4.1.0; publish that SDK track before the product track. `sheetport-spec` remains 0.3.3.

## [0.12.0] - 2026-10-19

This release makes `formualizer recalc` and the ordinary loader accept the same workbooks, including ones with external links, chart sheets and unevaluable names; fixes date and time cells inside formulas; aligns summation with Excel's order; removes a set of crashes reachable from formula text and workbook content; and makes recalculation about a third faster. The parser and shared-types crates move to 4.0.0 with API changes; the product crates, Python and npm packages are 0.12.0.

### Highlights

- **Workbooks with external links recalculate** from the values Excel cached in the file. Of 15,871 real spreadsheets, 2,786 have links; 1,638 of them now recalculate where all were refused before. (#518)
- **The loader accepts what recalc accepts.** `load_workbook` / `Workbook.load_path` now load every workbook recalc accepts on a 900-file sample, up from 536 of 800. (#519, #520)
- **Dates and times are correct inside formulas** for loaded and edited workbooks; `TEXT`, `COUNTIF`, `MATCH`, `VLOOKUP` and date arithmetic over date cells were wrong before. (#520)
- **`SUM` and its relatives add in Excel's order**, so results match Excel's to the last bit instead of depending on the CPU's vector width. (#530)
- **Crashes, aborts and hangs** reachable from formula text or workbook content are fixed, and `recalc` reports any remaining internal panic as an ordinary error. (#524, #525)
- **Recalculation is about a third faster** over a 275-workbook corpus, with lower peak memory. (#517, #526 to #528, #531 to #535)

### Upgrading

- **Most applications need no changes.** The Python, JavaScript and C APIs are unchanged except where noted below.
- **`formualizer-parse` and `formualizer-common` 4.0.0.** `ASTNodeType::UnaryOp` and `BinaryOp` hold `UnaryOperator` / `BinaryOperator` enums instead of strings. `ExcelError::message`, `context` and `extra` are methods instead of fields (`message()`, `set_message(..)` and so on; `kind` stays a field). `Token::make_subexp*` and `make_separator*` are removed. In the OpenFormula dialect, `;` outside a function argument list (`=A1;B1`) is rejected; its union operator is `~`.
- **`formualizer-eval` 0.12.0.** Arena nodes read back from `AstArena::get`, `DataStore::get_node` and the graph are `AstNodeData<RefId>`; `get_compact_ref(RefId)` returns the reference, or `None` for a stale id. Insertion APIs still take `CompactRefType`. `AstArena::insert_unary_op` / `insert_binary_op` take the operator enums.
- **`formualizer-workbook`.** `XlsxRecalculateResult` gains `external_links_used` and `XlsxRecalculateOptions` gains `external_links`; struct literals that list every field need updating.
- **Results that change.** Summation order (last-bit differences on order-sensitive sums), `SORT`/`SORTBY` on mixed-type columns, the overflow cases listed under Changed, and non-finite numbers now stored as `#NUM!`.

### Recalc and loading

- **External links** (#518). `formualizer recalc` reads the values Excel cached for each link; links are never refreshed, and link parts are kept byte for byte. Over the cells that read linked values, 99.3% match the result Excel stored.
  - A cell the cache omits reads as blank; on a linked sheet whose last refresh failed it reads as `#REF!`, and a range over such cells is refused.
  - Still refused, each with its own reason: DDE and OLE links, links or sheets without a cache, names defined in the linked workbook, whole-row or whole-column external ranges, `OFFSET`/`ROW`/`CELL`-style functions over external references, and `INDIRECT` text that could name another workbook.
  - The `formualizer.recalc/1` report gains an optional `external_links` object (`{"links_used": n, "refreshed": false, "policy": "cached"}`); the Python and wasm results gain the same key. `--external-links refuse` (Python `external_links="refuse"`, wasm `externalLinks: 'refuse'`, Rust `ExternalLinkPolicy::Refuse`) refuses any workbook whose formulas read link values.
  - `INDEX` over an external range, implicit intersection of a bounded external range, and defined names that are exactly one external reference read the cached source.
- **Inert sheets and unevaluable names** (#519). Workbooks with chart sheets, dialog sheets, empty module sheets, or defined names that cannot be evaluated or form a cycle now recalculate, with that content preserved unchanged.
- **The ordinary loader** (#520) applies the same rules. External references read cached values (`Workbook.cached_external_link_indices` lists the links used; a formula recalc would refuse evaluates to `#REF!` while `get_formula` keeps its text). Chart, dialog and empty module sheets are omitted and listed in `sheet_import_diagnostics`; references to them evaluate to `#REF!` and `SHEETS()` does not count them. Unevaluable names become a scoped `#NAME?` listed in `name_import_diagnostics`. New `SpreadsheetReader` provided methods: `cached_external_link_values`, `sheet_import_diagnostics`, `name_import_diagnostics`.

### Changed

- **`SUM`, `AVERAGE`, `SUMIF`, `SUMIFS`, `AVERAGEIF` and `AVERAGEIFS` add values in Excel's order** (#530): one running total, arguments left to right, each range row by row. Previously ranges used a multi-accumulator reduction whose last bits differed from Excel's whenever the order of additions matters. In a 600-workbook sample with 3,496 order-sensitive `SUM` cells, matches rise from 923 to 3,167; the remaining differences come from other cells upstream, not from the sum. Summing very large single ranges is slower (about 2x at 1,000 cells and 3.7x at 100,000 cells without blanks); real workbooks are unaffected.
- `EvalConfig::numeric_profile` is reserved for how reductions are ordered. Its only value, and the default, is `NumericProfile::ExcelCompatible`; the enum is non-exhaustive so a faster, documented profile can be added later.
- **`SORT` and `SORTBY` use Excel's order for mixed values**: numbers, then text (case-insensitive), then FALSE, TRUE, errors and blanks. `SORT({"10";"9"})` now gives "10", "9" as Excel does; mixed columns of 21 or more values no longer panic. (#525)
- Functions now return Excel's error instead of an overflowed or wrapped value: `EVEN` on very large inputs, `LCM` at 2^53 and above, `TIME` with a component of 32768 or more, `COMBIN`/`PERMUT`/`COMBINA`/`FACTDOUBLE` beyond the double range, and `FIXED`/`DOLLAR` with more than 127 decimals. (#525)
- Non-finite numbers (NaN, infinity) are stored as `#NUM!` on every load and write path: XLSX, JSON, `set_value`/`set_values`/`write_range`, workbook actions, SheetPort writes, and the Python, JavaScript and C bindings. (#525)
- `evaluation_budgets.scratch.materialized_array_cells` caps the cells any single range or array value may expand to (default 16,777,216); exceeding it returns `#NUM!` instead of allocating. Ranges are counted after trimming to the used area, so whole-column references over ordinary data are unaffected. (#525)
- `Tokenizer` in `formualizer-parse` is now an owned wrapper over the span tokenizer that `Parser` already used; the older separate tokenizer is gone. Its public surface and the Python and JavaScript `Tokenizer`/`tokenize` are unchanged. On 320,789 real-world formulas both produced identical tokens; `=true#` is now rejected like `=TRUE#`. (#524)
- `ExcelError` shrinks from 104 to 16 bytes and `LiteralValue` from 104 to 32 bytes; errors without a message allocate nothing. (#528)

### Added

- **SheetPort manifests can be built in code** in every language, producing the same structure as the YAML (#521). Python: `formualizer.sheetport` (`Manifest`, `Input`, `Output`, location and schema helpers) and `SheetPortSession(workbook, manifest)`, with `Manifest.to_yaml()` / `from_yaml()`. JavaScript: `defineManifest(...)`, `SheetPortSession.fromManifest(manifest, wb)` and `FioManifest` types. Rust: `Manifest::new(id).port(Port::input(id, location, schema))`, `Manifest::from_json_value`, `From<LiteralValue> for PortValue`, and `InputUpdate` from `(port, value)` pairs.
- The SheetPort examples in the READMEs and docs quickstart are complete programs run by the test suites; the previous quickstart called functions that did not exist. (#521)
- `Coord::try_new` in `formualizer-eval` and `LiteralValue::finite_or_num_error` in `formualizer-common`. (#525)
- `FZ_DEBUG_RECALC=1` prints the wall time of each recalculation phase to stderr. (#517)

### Performance

- **`formualizer recalc` is about a third faster.** Over a 275-workbook corpus of real spreadsheets, total recalculation time fell from 38.8 s to 25.4 s, and the largest workbooks (65,000 formulas) from about 1.06 s to 0.67 s with lower peak memory. Apart from the summation-order change above, outputs are identical to 0.11.1.
- Loading no longer parses formulas that are provably copies of one already parsed: Excel shared-formula copies, and formulas that equal the one above or to the left with references moved (the form openpyxl writes), within a conservative subset (local A1 references, pure functions, no sheet qualifiers or array constants). About 75% of corpus formulas skip parsing; `load_path` plus `evaluate_all` is about 20% faster on formula-heavy workbooks. `FZ_SOURCE_FAMILIES=off` restores parsing every formula. (#517)
- Recalculation's worksheet validation reads XML without per-element allocation, about 2.6 times faster, and checks built-in document names only in formulas that mention one. (#517)
- Formula evaluation resolves each function name once per pass instead of on every call, for single formulas and for filled-down runs (98.6% fewer function lookups on real workbooks). (#526, #531)
- Function arguments are prepared without heap allocation, and single-cell results commit without allocating; allocations per evaluated single-cell formula fall from 14 to under 1 in a scalar benchmark. (#532, #533)
- Arena nodes shrink from 88 to 16 bytes (67% less arena memory on a 10,000-formula model), and sheet-qualified ranges in function arguments resolve directly from the compact node. (#534)
- `COUNTIF(S)`, `SUMIF(S)` and `AVERAGEIF(S)` formulas testing the same range with the same criterion share one match mask (1,000 mask builds become 97 in a criteria-heavy benchmark). (#535)
- `Tokenizer::new` is about 15% faster. (#524)

### Fixed

- **Date and time cells gave wrong results inside formulas** in workbooks loaded with `load_workbook` / `Workbook.load_path` or edited with `set_value` (recalc was not affected): `TEXT(A1,"mm/dd/yyyy")` on a date returned `01/00/1900`, `COUNTIF`/`SUMIF`/`MATCH`/`VLOOKUP` did not find date keys, and a date plus a fractional number dropped the fraction, which also changed `XIRR`. Formulas now read the stored serial; typed values appear only where a value is returned to the caller. `get_value` and range reads return a date with a time of day as `datetime` (Rust `DateTime`) rather than a truncated `date`, and a time outside one day (`[h]:mm` such as 25:30, or negative) as `timedelta` (Rust `Duration`) rather than a wrapped time. (#520)
- **Crashes, aborts and hangs reachable from formula text** (#525): `BETA.DIST`/`BETA.INV` and their legacy forms recursing until the stack overflowed; `LINEST`, `TRANSPOSE`, `SORT` and array arithmetic over whole-sheet ranges trying to allocate hundreds of gigabytes; `COMBINA(0,1)` and `COMBIN`/`PERMUT`/`FACTDOUBLE`/`BINOM*` with large counts looping for a very long time; `BASE` accepting an unbounded minimum length; about twenty functions (including `MID`, `TAKE`, `DATE`, `BITLSHIFT`, `DB`) overflowing integer arithmetic on extreme arguments.
- **Crashes from workbook content** (#525): a built-in name (`_xlnm.Print_Area`, `_FilterDatabase`, `Print_Titles`) or a JSON name or table extending past the last row; a cell at `XFD1048576` making the reader allocate the full sheet rectangle (sheets are now read cell by cell); a NaN cell value in `MEDIAN`, `SMALL`, `LARGE`, `RANK`, `PERCENTILE` or `FREQUENCY`.
- **Parser crashes** (#524): a reference with many `[0]` workbook prefixes (`='[0][0]...[0]Sheet1'!A1`) was parsed recursively and overflowed the stack at about 6 KB of text under WebAssembly and 45 KB natively (Python exited with a segmentation fault). `TemplateLexeme::match_relocated` on a different template, `collect_references` on a hand-built range near `u32::MAX`, and an array literal with an unexpected separator kind in a hand-built `TokenStream` no longer panic, over-allocate or loop. `formualizer-parse` library code no longer uses `unwrap`, `expect`, `panic!` or unchecked indexing, enforced by Clippy.
- `formualizer recalc` reports an unexpected internal panic as its normal error result (`status: "error"`, exit 1, JSON still printed with `--json`) instead of exiting with code 101, and panics inside the readers during a load are returned as load errors. In Python, a panic no longer leaves the workbook's value cache unusable. (#525)
- Panics when inserting rows or columns near the edge of the grid. As in Excel, a reference pushed past row 1,048,576 or column XFD becomes `#REF!`, a range ending at the edge stays there, and an insert that would push content off the sheet is refused with nothing changed. (#517)
- A panic when inserting or deleting rows or columns next to a spilled array whose spill was blocked (#525); a panic ("members instantiate on the grid") when loading filled-down formulas whose relative range end passes their fixed end, such as `SUM(A25:A$24)` below `SUM(A24:A$24)` (#517).
- Defined names on sheets whose names contain a comma (`'Sche 3 (L-Craft, By Trade)'!$1:$3`) were imported as formulas instead of ranges; a whole-sheet print area on such a sheet was evaluated as a million-row array, taking 12.8 s instead of 0.14 s. (#517)
- SheetPort input writes to a table anchored near the bottom of the grid, and Python `duration` values beyond the supported date range (now `ValueError`). (#525)

### Versions

- The Rust product crates and the Python and npm packages are 0.12.0. `formualizer-common` and `formualizer-parse` move together to 4.0.0. `sheetport-spec` moves to 0.3.3 (manifest builders).

## [0.11.1] - 2026-10-07

A patch release with two performance fixes and a set of Excel-compatibility corrections. SUBTOTAL and AGGREGATE no longer make every recalculation re-evaluate them, and repeated lookups over large numeric ranges no longer slow down quadratically. Two changes alter formula results to match Excel: SUBTOTAL 1-11 over filtered rows, and DATEVALUE on day-first dates (see Changed).

### Changed

- **SUBTOTAL and AGGREGATE are no longer volatile.** They recalculate when a cell in their ranges changes, or when row visibility changes (manual or filter hides, row inserts and deletes, undo and redo of those). A recalculation with no edits, or after an edit outside every SUBTOTAL/AGGREGATE range, no longer re-evaluates them. On a workbook with about 4,000 SUBTOTAL formulas, that was the whole cost of an unrelated single-cell edit. (#513)
- **SUBTOTAL 1-11 skip rows hidden by a filter, as in Excel.** Only manually hidden rows still count; 101-111 skip both. `=SUBTOTAL(9,...)` over a filtered range changes value. (#515)
- **`DATEVALUE` no longer swaps day and month.** `DATEVALUE("13/1/2003")` and other day-first slash dates return `#VALUE!`, as Excel does in US locales and as `="13/1/2003"+0` already did, instead of silently reading 13 January. Year-first slash dates and dates with month names are unchanged. (#415)

### Added

- `AGGREGATE` options 4-7 (previously `#N/IMPL!`). They count nested SUBTOTAL and AGGREGATE cells; 5 and 7 skip hidden rows, 6 and 7 skip errors. (#514)

### Fixed

- Fixed repeated lookups over large numeric ranges slowing down sharply: building the shared lookup index was quadratic in the number of rows (7.4 s for four lookups over 200,000 rows, now under 0.1 s). Affects VLOOKUP, HLOOKUP, MATCH and XLOOKUP once a range is looked up more than three times. (#414)
- Fixed `%`, `_` and `\` in criteria text acting as SQL LIKE wildcards: `COUNTIF(A:A,"a%b")` counted `axxxb` and `a_b` as matches. They are literal now, while `*`, `?` and `~` keep their Excel meaning. Affects COUNTIF, SUMIF, AVERAGEIF, the `IFS` variants and MAXIFS/MINIFS. (#295)
- Fixed the sheet index keeping cells at their old positions after rows or columns were inserted or deleted, so lookups through it missed moved cells. An enclosing SUBTOTAL or AGGREGATE then counted nested subtotals in the shifted rows.
- The `formualizer-cli` crate now includes the `LICENSE-MIT` and `LICENSE-APACHE` texts. (#443)

### Versions

- The Rust product crates and the Python and npm packages are 0.11.1. `formualizer-common` and `formualizer-parse` stay at 3.2.0 and `sheetport-spec` at 0.3.2; none of them changed.

## [0.11.0] - 2026-10-06

### Recalc CLI

This release introduces `formualizer recalc`: after openpyxl or another editor saves an `.xlsx`, it recomputes the cached formula values and writes them back without rebuilding the workbook. Formula text, styles, drawings, names and untouched package content are preserved. Workbooks outside the supported subset are refused as a whole instead of published with guessed values.

- Added the native `formualizer recalc <INPUT> [-o PATH] [--check] [--json] [--max-errors N] [--now TIMESTAMP] [--tz ZONE] [--seed U64]` command. It writes in place atomically by default (a true no-op leaves the file untouched), `-o` always publishes a separate file, and `--check` computes without writing (exit 3 when stale). Exit codes are 0 success, 1 error, 2 refused, 3 stale, 64 usage error and 130 interrupted; Ctrl-C cancels cooperatively before publication. `--json` prints one `formualizer.recalc/1` object with counters, error-cell locations and structured refusals.
- Added distribution channels for the same Rust command: the `formualizer` console script and `python -m formualizer` in native Python wheels (not Pyodide); the npm package `@formualizer/cli`, a launcher with seven `@formualizer/cli-<platform>` native binary packages and no WebAssembly fallback (the unscoped `formualizer` npm package remains the WASM library); the `formualizer-cli` crate for `cargo install` and `cargo binstall`; and `formualizer-cli-v<version>-<target>` archives with `SHA256SUMS` on GitHub releases, for Linux x64/arm64 (glibc and static musl), macOS x64/arm64 and Windows x64.
- Added source-preserving XLSX writeback for new multi-cell spills and validated existing XLDAPR dynamic arrays, including growth, shrink, collapse and blocked/re-expanded anchors. Source-declared child caches are recalculated, while formula text, styled obsolete cell shells and unrelated package content are retained.
- Added current-spill references through `A1#` and `_xlfn.ANCHORARRAY(A1)` in Rust, Python and WASM evaluation.
- Added legacy fixed-extent CSE array recalculation, including single-cell top-left results, broadcasting, padding and truncation. Re-saved spills without dynamic metadata retain their declared extent; spill-reference readers return `#REF!`.
- Added strict source-preserving XLSX table admission and pre-ingestion table hydration, with byte-preserved table XML, managed-formula coverage checks and table spill obstructions.
- Enabled current volatile cache publication (`TODAY`, `NOW`, `RAND`, `OFFSET`, `INDIRECT`, `SUBTOTAL`, `AGGREGATE`) in source XLSX recalculation, sampled once per run, with hidden-row reducer refusals.
- Added reproducible runs: `--now` (RFC 3339 with an offset or `Z`) fixes `TODAY`/`NOW`, `--tz UTC|±HH:MM` sets the zone they are read in (default: the `--now` offset, otherwise host local time) and `--seed` sets the `RAND`/`RANDBETWEEN` seed, which is already stable run to run by default. With `--now`, reruns are byte-identical and `--check` is meaningful for volatile workbooks; builds without a system clock admit `TODAY`/`NOW` when `--now` is given. Invalid values exit 64. Computed `--json` reports add `clock` (`now`, `timezone`, `fixed`) and `seed`, null on refusals and errors, so any run can be replayed. `recalc --help` now describes every option, the exit codes and in-place writing.
- Added `rng_seed`, `deterministic_timestamp_utc` and `deterministic_timezone` to Python `recalculate_xlsx_file`/`recalculate_xlsx_bytes`, and an options object `{rngSeed, deterministicTimestampUtc, deterministicTimezone}` to WASM `recalculateXlsxBytes`; both results report `clock` and `seed`. Python and WASM deterministic timezones also accept `"±HH:MM"` strings.
- Added `XlsxRecalculateResult::clock_now_utc`, the instant `TODAY`/`NOW` observed. A system-clock source recalculation now takes one whole-second sample immediately before evaluation, and an invalid deterministic mode (a `Local` timezone with a fixed timestamp) is an error instead of a silent fallback to the system clock.
- Admitted the ZIP containers real spreadsheet applications write: Excel's `0xA220` growth-hint padding (desktop, Mac and Online), LibreOffice and Google Sheets data descriptors, and Info-ZIP/NTFS timestamp and owner extra fields. Previously every Excel-saved, LibreOffice and Google Sheets workbook was refused. Each extra block is parsed strictly; ZIP64, encryption, entry comments and unknown extra fields are still refused. Untouched members keep every byte; a rewritten member is written without extra fields or a data descriptor.
- Admitted the extension markup Excel 2010+ writes routinely, in the positions Excel writes it: `<x15:workbookPr chartTrackingRefBase="1"/>` in the workbook extension list, `xdr:row` in form-control and OLE-object anchors, `xm:f` in x14 data validations and conditional formats, and `mc:Ignorable`/`xr:uid`/`xr3:uid` on tables. These previously refused as `foreign workbook metadata lookalike`, `foreign worksheet lookalike` or `unsupported table attribute mc:Ignorable`. The date system still comes only from the main `workbookPr`; lookalikes inside `sheetData`, extension defined names or merge cells, other attributes and unknown namespaces are still refused.
- Added error reasons to recalculation receipts. Each `--json` `errors` entry has a `message` with the engine's reason (`Unknown function: SPDVOL`, `Undefined name: Rate`; null when the cell has none of its own, such as an inherited `#NAME?`), and the new top-level `unknown_functions` lists every function the engine does not implement with its cell count, complete even when `--max-errors` truncates `errors`. The human line shows the reason next to each listed error plus a one-line unknown-function summary. Python `recalculate_xlsx_*` and WASM `recalculateXlsxBytes` summaries add `messages` (parallel to `locations`) and `unknown_functions`; Rust adds `RecalculateErrorSummary::messages` and `RecalculateSummary::unknown_functions`. Add-in (`_xll.`), VBA/macro and other unimplemented functions keep producing `#NAME?` and are written, not refused.
- Numeric caches that agree with the computed value within one unit in the 15th significant digit (Excel's display precision) are now current: their original bytes are kept, they are not counted in `cache_cells_changed`, and `--check` reports `current` when nothing else changed. Previously last-bit differences, such as Excel's sequential `SUM` against ours, made such files stale. Zero caches against nonzero residues, larger differences and type changes are still written.
- Documented that workbooks set to "precision as displayed" (`fullPrecision="0"`) are computed in full precision, so their values can differ from Excel's displayed-precision results.
- Enabled source recalculation (`recalculate_xlsx_bytes`) and the Calamine backend in the Pyodide wheel, which builds with Pyodide 314's Rust 1.93. Pyodide has no system clock: workbooks using `TODAY`/`NOW` are refused unless `deterministic_timestamp_utc` is passed. The Pyodide byte-loading default stays `umya`.
- Excel-calculated formulas now keep their legacy (pre-dynamic-array) meaning in source recalculation. When a formula cell is listed in the workbook's calculation chain (`xl/calcChain.xml`, which Excel writes and openpyxl, XlsxWriter and umya-spreadsheet do not) and it is not an array formula, a multi-cell range or array in a value position is implicitly intersected with the formula's row or column, as Excel does (Excel 365 shows these formulas with `@`). For example, `=VLOOKUP($B$4:$B$2636,…)` in row 900 looks up `B900`, `=Sheet2!E1:E20` in row 5 reads `Sheet2!E5`, and an off-range intersection gives `#VALUE!`. Previously these cells spilled or gave `#N/A`/`#SPILL!`. Where the intersection happens follows Excel's parameter classes for functions up to Excel 2013. Formulas using newer functions, structured references, 3-D references or `LET`/`LAMBDA` keep dynamic-array evaluation. Workbooks without a calc chain, including every openpyxl-authored workbook, are unchanged. The stored formula text and the calc chain are never rewritten, so a second recalc is a no-op.
- Refused stored formulas the parser cannot read as `unparseable formula` (exit 2, with the sheet, cell and parser message) instead of failing with a Calamine I/O error (exit 1).
- Added an agent edit/recalc/inspect workflow guide, a portable `formualizer-recalc` agent skill and a Recalc CLI section on formualizer.dev with install, agent workflow, CLI reference, supported/refused and agent skill pages.

### Changed

- **`^` is now left-associative, as in Excel.** `=2^3^2` returns `64` (was `512`), and `=2^-1^2` returns `0.25` (was `2`). Formulas that chain `^` without brackets change value. (#508, @mcdonaldsam)
- **AND, OR and XOR evaluate every argument, as in Excel.** They no longer stop at the first FALSE (AND) or TRUE (OR): an error in any argument is returned, the first one in argument order, so `=AND(FALSE,1/0)` is `#DIV/0!` (was FALSE). Text and blank cells inside references are ignored, direct text arguments are `#VALUE!`, and arguments with no logical values at all give `#VALUE!`. A blank cell no longer counts as FALSE in AND.
- Retargeted the Pyodide wheel from Pyodide 0.29.x to Pyodide 314.0.7 (Python 3.14). The wheel is now tagged `pyemscripten_2026_0_wasm32` and no longer installs in Pyodide 0.29.x. CI and releases build with Rust 1.99.0; the Pyodide wheel builds with Pyodide's Rust 1.93.0.
- **Versions:** the Rust product crates and the Python and npm packages are 0.11.0. `formualizer-common` and `formualizer-parse` move together to 3.2.0 (parser resource limits, `^` associativity and printer fixes; additive API). `sheetport-spec` moves to 0.3.2 with no API change: its source dropped an emscripten-only `#![feature]` attribute for the stable-Rust Pyodide build. Rust code that matches every `CriteriaPredicate` variant without a wildcard arm must handle the new `NotBlank`, `NotTextLike` and `Text*` comparison variants.

### Added

- Added `Engine::evaluate_all_for_snapshot` for consistent one-request volatile results without suppressing iterative-SCC or other freshness checks.
- Parser resource limits. By default a formula may have at most 65,536 source bytes, 16,384 tokens, 8,192 AST nodes, 72 active Pratt-parser frames (about 64 levels of nested calls or brackets) and an AST height of 256. A formula over a limit is a parse error instead of a potential stack overflow. Rust callers can change any limit with `ParserLimits::default().with_ast_height(..)` (also `with_source_bytes`, `with_tokens`, `with_ast_nodes`, `with_pratt_frames`) and pass it to `Parser::builder().limits(..)` or `BatchParser::builder().limits(..)`. Raising the stack-sensitive limits needs more thread stack, about 2.5 KiB per extra AST level in release builds; see the `formualizer-parse` README.
- `BatchParser` bounds its token cache to 16,384 entries and 8 MiB of source and token payload (FIFO). `BatchParser::builder().cache_capacity(entries, bytes)` configures it; zero entries disables caching.
- Externally constructed token streams are validated (ordered, disjoint, in-bounds UTF-8 spans) before parsing.

### Fixed

- Fixed `@` (implicit intersection) on whole-row and whole-column references, such as `=@21:21` or `=@A:A`, which returned `#VALUE!` when the formula's column or row lay outside the row's or column's used cells. The intersection now uses the sheet bounds.
- Fixed `@` on a relative range in formulas filled down a column (one shape shared by many cells): every cell intersected the first cell's range, so rows past that range returned `#VALUE!` (for example `=@A4:A10` filled from `B5` gave `#VALUE!` from `B11` on).
- Fixed silently wrong values in recurrences filled down a column that also read a fixed cell in that same column, such as a decay schedule `B9=+B8-(B8*$B$4)` with its rate in `B4`. Once the run was long enough (about 32 rows or more), every row computed as if the fixed cell were blank, so the schedule repeated its starting value instead of 17700, 17405, and so on. The same applied to fixed cells below the run and to an absolute-row reference to the row above the run. Affected 0.10.0 and 0.10.1; 0.9.3 and earlier were not affected.
- Applied `IF` elementwise to array and range conditions with singleton-axis broadcasting, lazy branch evaluation and per-element errors. Scalar conditions retain short-circuit reference selection.
- Preserved calculation names during Calamine import, including supported constants, grounded formulas and sheet-local shadowing; refused unsupported or cyclic definitions instead of publishing metadata-loss `#NAME?` results.
- Lowered bare table names (`SUM(Table1)`, `VLOOKUP(x,Table1,2,FALSE)`) to the table data body in source XLSX recalculation instead of publishing `#NAME?`; a defined name pointing at a bare table name now refuses as unsupported (exit 2) rather than failing as a backend error.
- Refused multi-cell shared formulas whose sheet qualifiers Calamine's shared-formula expansion would rewrite (such as `'Q1'!`, `'FY2024'!` or a name containing `"`), including qualifiers injected by cross-sheet table lowering. Previously followers could silently read another sheet.
- Refused cell-sourced or computed `INDIRECT` text in table-bearing source workbooks, and `[#This Row]` in a table's totals row, instead of publishing values from unsupported table resolution.
- Admitted tables that extend past the last stored cell when the worksheet has no `<dimension>`.
- Refused source XLSX `SUBTOTAL`/`AGGREGATE` results whose hidden-row exclusion could not be proved: range, intersection and union operators are checked over their whole row span (function operands, names and LET/LAMBDA-bound arguments are refused), and zero-height rows, collapsed outline groups and `zeroHeight` sheets count as hidden. Previously `SUBTOTAL(109,A1:A2:A5)` and similar forms could publish sums that included hidden rows.
- Left snapshot mode when `Engine::evaluate_all_for_snapshot` unwinds from a panic, so a caller that catches the panic and keeps the engine gets ordinary volatile redirty on its next evaluation.
- Recalculated readers of cells written by `Engine::bulk_set_formulas`, including chains, range, cross-sheet and formula-family readers. Previously only the written cells were recomputed and their dependents kept stale values, unlike `Engine::set_cell_formula`.
- Reported a dynamic-array spill blocked by another formula or by another spill as `#SPILL!` on the anchor (with its attempted extent, encoded as for a value blocker) instead of aborting the evaluation with a `BlockedByFormula`/`BlockedBySpill` error; `formualizer recalc` now writes the blocked anchor and exits 0. The blocking formula evaluates normally, the anchor's dependents see `#SPILL!` and its `A1#` readers `#REF!`. Removing the blocker re-spills the anchor on the next recalc.
- Made a formula entered into a live spill block it, as on a fresh evaluation: the anchor becomes `#SPILL!` and the new formula keeps its value. Previously the anchor overwrote the formula's cell on its next recompute and could delete the formula when its spill was cleared; an anchor entered into a live spill was itself `#SPILL!`. When two spill extents collide without either anchor inside the other's rectangle, the anchor first in (sheet, column, row) order spills and the other is `#SPILL!`, whatever the evaluation or edit order.
- Cleared a spill when `Engine::set_cell_value` replaces its anchor formula with a value. Previously the old children and their ownership remained.
- A range from a cell to a reference function's result parses as the range operator followed by the call. `=SUM(B10:INDEX(B:B,5))` and `=STDEV(G3:OFFSET(G3,-4,0))` now compute the range, where they previously returned `#NAME?` for an unknown function `B10:INDEX`. (#501, @mcdonaldsam)
- A quoted sheet span such as `'Jan 24:Mar 24'!B5` is read as a 3D reference over those sheets, not as one sheet with a colon in its name. 3D references are not evaluated yet, so these formulas return `#N/IMPL!` instead of a silent `#REF!`, and XLSX cache recalculation refuses such workbooks rather than writing `#REF!`. The printer writes such spans the way Excel does. (#502, @mcdonaldsam)
- `Table1[]` refers to the table's data body, like `Table1`, instead of including the header and totals rows. (#503, @mcdonaldsam)
- A defined name on either side of `:` parses as the range operator (`=SUM(D22:Total)`, `Start:B10`), where it was a parse error. Name endpoints are not resolved yet, so these ranges return `#N/IMPL!` with an explanatory message; Excel computes the bounding range. XLSX cache recalculation refuses such workbooks instead of writing a value. (#504, @mcdonaldsam)
- Ranges with a deleted end, which Excel writes as `=SUM(A1:#REF!)`, `=#REF!:A1` or `=Sheet1!#REF!:A1`, parse and evaluate to `#REF!`, as in Excel. (#505, @mcdonaldsam)
- A defined name whose sheet was deleted, which Excel shows as `=#REF!#REF!`, parses as a single `#REF!` error. (#506, @mcdonaldsam)
- The pretty printer and `canonical_formula` keep brackets the formula needs. `A1*(B1*C1)` and `1=(2=3)` no longer print in a form that re-parses differently. A union passed as an argument keeps its brackets, so `RANK(A1,(B1,B5))` and `LARGE((F38,C38),1)` keep the same number of arguments when printed. The same applies inside nested calls and array constants, such as `SUM((A1,B1)+1)`. (#507, @mcdonaldsam)
- Criteria functions (COUNTIF, SUMIF, AVERAGEIF, their *IFS forms, MAXIFS/MINIFS) follow Excel: a criterion that references an empty cell is 0, so blank cells no longer match it; wildcards match text only, never numbers; `"="` matches only blank cells and `"<>"` every non-blank cell; text comparisons such as `">b"` compare text; trailing spaces in criteria text are significant; and date text such as `"=2/1/02"` or `">2/15/02"` matches dates. `CriteriaPredicate` has new variants for these cases.
- SUBTOTAL ignores cells in its ranges whose formulas contain SUBTOTAL, and AGGREGATE (options 0 to 3) ignores cells containing SUBTOTAL or AGGREGATE, so nested subtotals are no longer counted twice. Finding those cells checks a filled-down column of formulas once rather than per cell, so running totals such as `SUBTOTAL(9,$B$2:B2)` stay about as fast as in 0.10.1.
- `VLOOKUP` and `HLOOKUP` pass an empty matched cell to the surrounding formula as blank, as Excel does: `ISBLANK(VLOOKUP(..))` is TRUE, `VLOOKUP(..)&""` is empty text and `VLOOKUP(..)=""` is TRUE. A cell holding only the lookup still shows 0.
- Database functions (DSUM, DCOUNT, DGET, ...) match no records when a criteria header is not a database label, instead of ignoring that column, and return the error of an error database or criteria argument (such as a name defined as `#REF!`) instead of `#VALUE!`. DSUM with no matching records returns 0, not -0.
- TEXT renders date and time format codes as Excel does: `yy`, `ddd`/`dddd`, month names, `m`/`mm` as minutes after `h` or before `s`, AM/PM and A/P, elapsed `[h]`/`[m]`/`[s]`, fractional seconds, and quoted or escaped literals. `DATEVALUE(TEXT(date,"mm/dd/yy"))` now round-trips.
- YEAR, MONTH and DAY of 0 or a blank cell return 1900, 1 and 0 (Excel's "January 0, 1900"), and `DAY(60)` is 29.
- YEARFRAC returns a positive value when the start date is after the end date, and bases 0 and 1 follow Excel's month-end and leap-year rules. DAYS360 (US method) moves an end date only when it is the 31st, so `DAYS360("11/24/2001","11/30/2001")` is 6.
- HOUR rounds the time to the nearest second, like MINUTE and SECOND, so a serial a hair below the hour returns that hour (`HOUR(37054.54166666666)` is 13). TEXT time codes round the same way.
- Text such as "NaN", "inf" or "1e400" is no longer read as a number; arithmetic on it returns `#VALUE!`. VALUE converts date and time text with Excel's two-digit-year rule (`VALUE("12/31/00")` is 36891), and DATEVALUE accepts a date followed by a time.
- REPT with a negative count, including fractions such as -0.13, returns `#VALUE!`; the 32,767-character limit counts characters, not bytes.
- Added the Excel 2007 statistical names NORMSDIST, NORMSINV, NORMDIST, NORMINV, TDIST, CHIDIST, CHIINV, FDIST, FINV, BETADIST, BETAINV, GAMMADIST, LOGNORMDIST, LOGINV, POISSON, BINOMDIST, EXPONDIST, WEIBULL, HYPGEOMDIST and NEGBINOMDIST with their original argument lists and tails, and made TINV two-tailed with truncated degrees of freedom. GAMMA.INV, CHISQ.INV, F.INV and BETA.INV no longer return wrong values in the tails.
- CORREL, PEARSON, RSQ, SLOPE, INTERCEPT, STEYX, COVAR, COVARIANCE.P/S and FORECAST skip a position when either array has a blank, text or logical value there, instead of returning `#N/A`.
- LINEST, LOGEST, TREND and GROWTH support several x variables (multiple regression), with the full statistics block, collinear columns removed as Excel does, and legacy array formulas wider than the result padded with `#N/A` instead of `#REF!`.
- Formulas using Excel's current-workbook qualifier (`[0]!Name`, `[0]Sheet1!A1`) resolve to the local name or sheet instead of `#NAME?`.
- XLSX import keeps stored zero-length strings as empty text, so COUNTA counts them, ISBLANK is FALSE and references return `""`, and keeps the exact value of date- and time-formatted numbers instead of rounding them to whole seconds.

### Known limitations

- Fresh unmarked 1x1 results remain scalars, so their spill readers return `#REF!`. In the mutable workbook API, overwriting a spill child with a value can leave spill readers stale until the anchor recomputes, and clearing a value blocker does not by itself re-spill the anchor. Source-preserving XLSX recalculation uses declared ownership instead and recalculates those children.
- What-If data tables, connection-backed tables, external links, rich/unknown metadata, shared-family multi-cell spills and spill publication across merged cells remain unsupported. This subset has no Excel execution oracle and makes no Excel-equivalence claim.
- A formula taller than the default AST height of 256 is rejected. For example, more than 256 operands chained with `+` or `&` is a parse error, even though Excel accepts it within its 8,192-character limit. Version 0.10.1 evaluated such chains up to roughly 2,700 terms and overflowed the stack beyond that. Workbook, XLSX, Python, WASM and C API parse sites use the default limits. In release builds, a default-height formula needs about 0.9 MiB of thread stack on the deepest path, XLSX cache recalculation. Debug builds need several times more.

Thanks to @mcdonaldsam for the parser fixes in this release.

## [0.10.1] - 2026-09-30

### Fixed

- Corrected cumulative interest and principal allocation in `CUMIPMT` and `CUMPRINC`. #498
- Corrected `CHISQ.TEST` degrees of freedom for rectangular tables and one-dimensional inputs. #498
- Rejected ragged array literals at parse time instead of accepting inconsistent row widths. #498
- Returned catchable `#NUM!` errors for `POWER` and `EXP` overflow. #498
- Honored tilde-escaped wildcards in criteria functions and `SEARCH`. #498
- Recalculated spill readers and their dependents when a spill committed earlier in the same evaluation pass, rather than leaving stale results. #498
- Applied `IFERROR` and `IFNA` elementwise to arrays and ranges, including annotated arrays, with singleton-axis broadcasting. Clean inputs leave the fallback unevaluated; matching errors evaluate it at most once. Generated results respect the array-size cap, and cancellation and resource-limit failures propagate instead of selecting a fallback.
- Checked range-result spill limits before materializing cells, without limiting intermediate ranges used by reductions.
- Preserved retryable work when live cancellation occurred during the final evaluation unit: the request now returns cancellation without committing or cleaning that unit.

### Validation

- Added permanent correctness-oracled benchmark scenarios for error guards and excluded expected wrong answers from timing comparisons. Performance acceptance remains pending; no new quantitative performance claim is made here.

### Versions

- Prepared product crates and Python/npm packages at `0.10.1`, with `formualizer-common` and `formualizer-parse` at `3.1.4` for the parser fix. `sheetport-spec` remains `0.3.1`; CFFI and benchmark-core remain `0.1.0`.

## [0.10.0] - 2026-09-29

**Formualizer 0.10 is a new engine under the same API.** In 0.9.3, every formula cell had its own parse tree, its own graph vertex and its own edge list, and was evaluated one cell at a time. That is gone. When you fill a formula down a column, the whole run is now one unit: one dependency node, one shared template, and one evaluation that reads its inputs as typed Arrow columns and writes its results back as a block. Lookups and conditional aggregates over a fixed table index that table once, not once per cell. Cells that only hold values no longer cost a graph vertex at all.

Your values don't change. Every step of this work was checked against the previous engine, cell by cell, on the full test corpus, the Enron workbook sample and a 1M-formula model. The exceptions are the Excel-compatibility fixes listed below, where 0.9.3 was wrong.

Against 0.9.3 on the same machine and inputs (release builds; head as a fraction of 0.9.3, geomean; lower is better):

| | load + first calculation | edit + recalculation (value / formula) | heap after calculation | peak heap |
|---|---|---|---|---|
| Enron workbook sample (25 files) | **0.31×** | **0.15× / 0.04×** | **0.13×** | **0.09×** |
| Generated finance and operations models (2) | **0.29×** | **0.22× / 0.12×** | **0.06×** | **0.07×** |
| Synthetic benchmark workbooks (17) | **0.30×** | **0.10× / 0.04×** | **0.21×** | **0.21×** |

- **A 1M-formula financial model:**
  - loads in 4.2 s (was 25.1 s) and calculates in 0.38 s (was 4.8 s);
  - recalculates a value edit in 52 ms (was 2.5 s);
  - holds 45 MB of heap (was 897 MB), and peaks at 195 MB during calculation (was 2.9 GB).
- **The 17 end-to-end benchmark scenarios:** full calculation 0.18× and edit + recalculation 0.22× of 0.9.3; against 0.9.3's opt-in span mode, loading is 0.09×.
- **Individual workloads:** 1,000 `SUMIFS` over a 100k-row fact table calculate in 55 ms (was 9.6 s). A cross-sheet dimension lookup calculates in 56 ms (was 16.9 s).
- **Against LibreOffice Calc 24.2** (headless, threaded) on 52 workbooks and generated workloads: load + first calculation takes 0.24× LibreOffice's time (faster in 48 of 52), and calculation alone 0.44×. Lookup- and criteria-heavy models load and calculate 7–150× faster: 40k `INDEX`/`MATCH` over a 50k-row table take 0.35 s against 53 s. Details in [benchmarks/0.10-vs-0.9.3.md](benchmarks/0.10-vs-0.9.3.md#libreoffice-calc).

### Highlights

- **One dependency structure, built for copied formulas.**
  - A region-node dependency authority replaces the per-cell dependency graph. A family of copied formulas is a single node with relative edges, however many rows it covers.
  - Dirty propagation, scheduling, cycles, targeted evaluation, inspection and structural edits all come from it.
- **Formula families evaluate as one unit.**
  - A run of copies evaluates through one template.
  - Arithmetic, comparisons, `IF`, `IFERROR`, `AND`, `OR`, `ROUND`, `ABS`, `MIN`, `MAX`, `SUM`, the `IS*` tests and date parts run over typed number lanes.
  - Results are bit-identical to the per-cell path, with the same error precedence and number formats.
- **Range and lookup kernels.**
  - Windowed and anchored `SUM`/`AVERAGE`/`MIN`/`MAX`/`COUNT` reduce each cell's slice in the scalar function's order, bit-identically.
  - `SUMIF(S)`/`COUNTIF(S)`/`AVERAGEIF(S)` index their fixed ranges once per run, including whole columns.
  - Calls that read the same table for every row (`INDEX`/`MATCH`/`VLOOKUP` over a fixed range) are computed once per run.
  - Lookup indexes are built once and shared across threads.
  - Recurrences and running totals (`=C2+D1` filled down) evaluate as one sequential chain.
- **Far less memory.**
  - Copied formulas share one template instead of storing their own tree.
  - Value cells have no dependency vertex.
  - The loader keeps small sheets small.
  - Heap after the first calculation is about an eighth of 0.9.3 on the Enron workbooks, and a twentieth on the 1M-formula model.
- **Fast loading in every mode.**
  - The interactive mode that Python, WASM and the C API use by default builds its graph through the same grouping and compression as an eager load.
  - Files without a `<dimension>` element no longer load in quadratic time.
- **More Excel-compatible.** Comparisons rank types as Excel does, and `ROUND` and `TEXT` round Excel's 15-digit decimal view. `TEXT` renders real number formats, `&` propagates errors and broadcasts over arrays, and `XLOOKUP`, `OFFSET`, `INDEX`, `SWITCH`, `SEQUENCE` and the criteria functions follow Excel on edge cases they got wrong. Each fix was measured against Excel and is listed under Fixed.

### Upgrading

- **Most applications need no changes.** The workbook, Python, WASM and C APIs are unchanged, and none of them exposes the internals that changed.
- **The `BestEffort` default:** a formula that references a missing sheet or table now loads and evaluates to an error instead of failing preparation. `PreparationPolicy::Strict` keeps the old behavior. See [Changed](#changed).
- **Low-level `formualizer-eval` users:** the dependency graph's internals, vertex ids and change-log events changed. See [Breaking changes](#breaking-changes-low-level-formualizer-eval-api) and [migrating to the dependency authority](docs/dependency-authority-migration.md).
- **Versions:** the Rust product crates and the Python and npm packages are 0.10.0. `formualizer-common` and `formualizer-parse` move together to 3.1.3 (the external-range parsing fix and the coordinate hasher change); `sheetport-spec` stays at 0.3.1.
- **FormulaPlane span evaluation is gone.** Its opt-in switches (`with_span_evaluation`, `FormulaPlaneMode` and the Python/WASM toggles) are accepted and ignored. The default engine is faster than span mode was.

### Changed

- **Preparation policy default is now `BestEffort`.** A formula that references a sheet or table that does not exist is accepted instead of failing preparation ("Sheet not found", "Undefined table").
  - It evaluates to an error value while the target is missing, which `IFERROR` and friends see like any other cell error.
  - It re-binds and recalculates when the sheet or table is added (`add_sheet`, implicit sheet creation, `define_table`).
  - This applies to direct assignment, batch and deferred ingest, and imported workbooks.
  - **The previous behavior is kept exactly under `PreparationPolicy::Strict`:** set `EvalConfig::preparation_policy` / `with_preparation_policy(PreparationPolicy::Strict)` in Rust, or `EvaluationConfig.strict_preparation = True` in Python (new property).
  - References to a *removed* sheet are unchanged under both policies: `#REF!`, healed when the sheet returns.
  - See [preparation errors](docs/preparation-error-policy.md).
- **Results that 0.9.3 could leave stale are now current:**
  - dynamic references (`INDIRECT`/`OFFSET`) whose target is still dirty re-plan in the same recalculation;
  - readers of newly spilled cells recalculate in the same request, and a whole-column reader sees a spill committed earlier in the same pass;
  - `Table[Col]` readers order after formulas in the table body;
  - restored formulas stay current after undoing a row or column insert or delete;
  - a missing table under `BestEffort` evaluates to `#NAME?` (was `#N/IMPL!`).
- **The interactive build matches the eager load.** A workbook loaded with `defer_graph_building` (the `WorkbookConfig::interactive()` default of every binding) builds its graph at the first evaluation through the eager load's family grouping, id pre-allocation and compression.
  - The load itself still only reads values and stages formula texts.
  - Targeted preparation and edits before the first evaluation are unchanged.
  - The umya and JSON loaders group copied formulas as the Calamine loader does.
- **FormulaPlane span evaluation was removed.** Its switches are accepted and ignored, and values are unchanged; with the dependency authority as the only runtime path, spans were never placed. The parts ingest still uses (canonical templates, dependency summaries) moved to `engine::template`.
- **Performance switches.** `EvalConfig::{family_execution, family_kernels, family_lift, formula_compression}` (all default `true`) turn the family paths off and restore per-cell evaluation and storage. They are meant for differential testing, not tuning.
- **Inspection work budgets** charge one unit per reported reader.

### Breaking changes (low-level `formualizer-eval` API)

None of these are exposed by the workbook API or the Python, WASM or C bindings. [Migrating to the dependency authority](docs/dependency-authority-migration.md) lists the replacements.

**Dependency graph**
- Legacy's dependency structures exist only with the new `legacy_oracle` feature, a differential-testing aid that is never a runtime path. Gone from normal builds:
  - modules `engine::csr_edges`, `engine::delta_edges`, `engine::topo`;
  - `engine::Scheduler`;
  - `DependencyGraph::{get_dependents, get_dependencies, get_range_dependencies, add_dependency_edge, add_edges_nobatch, build_edges_from_adjacency, add_range_edges, rebuild_edges, flush_pending_edge_deltas, edges_delta_size, edges_rebuild_count}`;
  - the public field `NamedRange::dependents`.
- `EvalConfig`'s Pearce–Kelly and stripe knobs are accepted and ignored.
- `ChangeEvent::RemoveVertex`'s edge fields and `VertexSnapshot::out_edges` are always empty.
- `InspectionUnavailableReason` gains `DependencyAuthorityUnavailable`.
- The `unified_authority` feature is a no-op.
- `Layer` gains a private field; build one with `Layer::new(vertices)`. Within a schedule layer, acyclic cells are ordered by position (sheet, column, row) rather than by vertex id; cycle members keep vertex-id order.

**Formulas and ids**
- **Compressed family members:**
  - `DependencyGraph::get_formula_id`, `get_formula_id_and_volatile`, `get_formula_node` and `get_formula_node_and_volatile` return `None` for a compressed family member.
  - Use `DependencyGraph::formula_view(VertexId) -> Option<FormulaView>` (`template`, `row_delta`, `col_delta`; `#[non_exhaustive]`), or `get_formula` for the instantiated tree.
- **One id space.** A formula cell's `VertexId` is its dependency-authority id.
  - `AuthorityHost::vertex_of_id`, `vertex_of_id_bytes` and `journal` are removed.
  - Symbol binding identities (names, tables, sources) start at `authority::identity::HOST_SYMBOL_ID_BASE` (2^31).
  - Vertex ids stop at `vertex_store::MAX_VERTEX_ID` (2^31 - 1, was `u32::MAX`).
- **Id lifecycle.**
  - Ids belong to formula cells. A formula replaced by a value retires its id at the cell, and a formula entered there again takes it back.
  - Undo and redo restore original ids, including after a structural delete; legacy re-created the cell on a new vertex.
  - Ids are never reused for another cell and never renumbered.
- **Load numbering.** Formula vertices created by a bulk load are numbered column by column per sheet, so each column of a family is one id run; legacy used staging order. Cycle iteration is by cell position and does not change.
- **Value cells have no vertex.**
  - `DependencyGraph::get_vertex_id_for_address`, `get_vertex_for_cell` and `Engine::vertex_for_cell` return `None` for value and empty cells.
  - `get_vertex_id_for_address` returns `Option<VertexId>` (was `Option<&VertexId>`). `sheet_index` / `sheet_index_mut` list neither compressed members nor value cells.
  - `VertexEditor::set_cell_value` returns `VertexId(0)`, and a value edit's `OperationSummary` lists only the dirtied formulas.
  - `VertexEditor::add_vertex` creates an empty vertex explicitly, and spill children are value cells without vertices.
  - `EngineBaselineStats::graph_vertex_count` counts formula cells and names; `dirty_vertex_count` no longer counts edited value cells.
  - A value edit is admitted under an `EvaluationBudgets` limit of zero new vertices, since it allocates none; formula edits are still charged.
  - An extent record keeps the used extent that open ranges resolve against, so results over `A:A` and `A1:A` are unchanged.
- **Change logs:**
  - no `VertexMoved`, `RemoveVertex` or `AddVertex` events for value cells;
  - undoing a formula typed into a value or empty cell no longer logs a `RemoveVertex` or marks the cell's readers `#REF!`;
  - row and column edits log `FormulaAdjusted` in vertex-id order (was hash order).

**Configuration and extension points**
- `EvalConfig` gains the public fields `family_execution`, `family_kernels`, `family_lift` and `formula_compression`; struct literals need `..Default::default()`.
- `Function` gains the hidden, defaulted `family_kernel()` method and the hidden `FamilyKernel` enum. Only built-ins return one; an override registered under the same name keeps the scalar path.
- `interpreter::LocalBinding` gains `ValueWithReference { value, reference }`, so exhaustive matches need an arm. `CustomCallable::invoke_with_references` defaults to `invoke`. (#483)

**FormulaPlane removal**
- The public module `formualizer_eval::formula_plane` is removed with all its items. These are its descriptor types (template, run, partition and virtual-reference ids, grid shapes, `FormulaRunStore`, span counters). None had an engine use.
- The hidden `relocate_ast_for_template_placement` is now `engine::template::relocate::relocate_ast_for_template_placement`.
- The `formula_plane_diagnostics` feature's module is `engine::template::diagnostics`, with only `canonical_template_diagnostic`.
- These are kept, but always `0` or ignored:
  - the `formula_plane_*` counters of `EngineBaselineStats`;
  - `PreparationRevision::{authority, authority_indexes, authority_indexed_plane}`;
  - `EvalConfig::max_formula_plane_cache_*` and `WorkbookLoadLimits::max_formula_plane_fallback_cells`;
  - `FormulaCompressedPreparation::{is_direct, direct_family_count, direct_cell_count}`.
- Tracing: the `structural.edit` event is gone, and `evaluate.summary` drops its always-zero span fields.

### Performance

Numbers are against the previous development build unless marked "vs 0.9.3".

- **Loading:**
  - Copied formulas are grouped as a sheet streams in; a copy stores a reference to its family's template and its tree is never built.
  - Formula dependencies are planned 10,000 cells at a time.
  - The Arrow builder keeps exact-size lanes for small sheets and doesn't pre-reserve text space.
  - Sheets without a `<dimension>` element grow once per batch instead of re-copying a chunk per row.
  - Spilled formula spools write 64 KB blocks.
  - Result: 1M-formula model load 25.1 → 4.2 s vs 0.9.3.
- **Evaluation:**
  - Families run through their template on typed lanes, with range, criteria and lookup kernels.
  - The schedule is built from the planner's runs, not its cells.
  - Recurrences are one chain unit.
  - The dirty and committed sets are bitmaps.
  - Layers of cheap formulas don't wake the thread pool.
  - Result: 1M-formula model first calculation 4.8 → 0.38 s vs 0.9.3.
- **Recalculation:**
  - One-cell and small recalculations skip the planner's discovery passes.
  - Recalculations covered by the kept schedule reuse it.
  - Edited cells patch the merged column instead of re-merging it.
  - A recalculation no longer copies untouched parts of a block write, so its cost doesn't grow with the column or the session: a one-cell recalc of a 512k-row column takes about 5 µs, not 519 µs.
- **Structural edits:**
  - Row and column inserts and deletes move each run of copied formulas as one block, adjusting its template once.
  - Change-log events for the run are built only when the log is read.
  - Inserting rows into the middle of a 50k-row family takes 22 ms (was 0.25 s).
- **Hashing:** `CoordBuildHasher` now avalanches every hash; all rows below 8192 of a column used to share one probe position (a 50k-cell column fill: 72 → 1.2 ms). Hash values change; nothing depended on them.
- **Builtins:** loading builtins is a no-op once they are registered, and per-shape formula analysis is reused within a load.

### Fixed

**Excel compatibility** (each measured against Excel for the web or desktop Excel):
- Comparison operators (`=`, `<>`, `<`, `<=`, `>`, `>=`) rank types like Excel, number < text < boolean, instead of coercing.
  - `TRUE=1` and `"5"=5` are now `FALSE`, and `TRUE>1` is `TRUE`.
  - A blank cell takes the other operand's type as its zero value.
  - This applies element by element over arrays and ranges.
  - Criteria functions are unchanged.
  - Part of #291. (#481, @tommy230)
- `ROUND`, `ROUNDUP`, `ROUNDDOWN`, `TRUNC` and `MROUND` round Excel's 15-significant-digit decimal view:
  - `=ROUND(1.005,2)` is `1.01` (was `1`), and `=ROUNDDOWN(1.15*100,0)` is `115` (was `114`);
  - extreme `digits` no longer return NaN. (#484, @tommy230)
- `TEXT` renders number formats like Excel:
  - supported: `0`/`#` placeholders, grouping, trailing-comma scaling, `%`, literal text, colour tags and up to three sections;
  - digits round on the 15-digit view, and results over 255 characters are `#VALUE!`;
  - `=TEXT(0.0975,"0.00%")` is `9.75%` (was `10%`), and `=TEXT(7,"0000")` is `0007` (was `7`);
  - date, scientific and fraction codes keep their previous rendering. (#492, @tommy230)
- The `&` operator returns an error operand (the left one first) instead of spelling it into the text, and works element by element over arrays and ranges. (#491, @tommy230)
- `XLOOKUP` returns `#VALUE!` when its lookup and return arrays declare different lengths, before any search and regardless of `if_not_found`. (#490, @tommy230)
- `OFFSET` and `INDEX` coerce blank, boolean and numeric-text position arguments as Excel does. A result past the sheet edge is `#REF!` instead of a panic or overflow. (#487, @tommy230)
- `INDEX` and `OFFSET` accept a defined name as their reference. (#374; #482, @tommy230)
- LET locals and LAMBDA parameters bound to a range keep the range in reference positions: `=LET(r,A1:A3,MATCH(2,r,0))` is `2` (was `#NAME?`). (#373; #483, @tommy230)
- `SWITCH` matches a blank cell against `0`, on either side. (#488, @tommy230)
- `SEQUENCE` defaults omitted `columns`, `start` and `step` to 1. (#480, @tommy230)
- `SUMIF(S)`, `COUNTIF(S)` and `AVERAGEIF(S)`:
  - an error value where a range belongs, such as the `#REF!` Excel leaves after a referenced column is deleted, is the result, not a silent `0`. (#479, @yuvalsegev)
  - a quoted numeric criterion such as `"3200"` matches numeric cells as well as text: `=COUNTIF(A1:A3,"3200")` over `3200`, `3200`, `"3200"` is `3` (was `1`). (#493, @birgerlie)
- Statistics:
  - `ERFC` for arguments ≥ 4 (a sign error in the rational correction); normal-CDF tails, `GAUSS` near zero and `NORM.S.INV` computed to machine precision, with `NORM.S.INV` using Wichura's AS241. (#471, @cloudexible)
  - `Z.TEST` without `sigma` uses the sample standard deviation, as Excel does. (#472, @cloudexible)

**Loading and parsing**
- External-workbook ranges such as `[16]jan94!$A$53:$IV$163` and `'[Book.xlsx]My Sheet'!A1:B2` parse as one external range reference.
- The Calamine loader keeps the spaces around an XML entity in a defined name (`'Alpha & Beta Rates'!$A$1`). (#489, @tommy230)
- The stored copy of a postfix-call formula such as `=LAMBDA(x,x+1)(B1)` keeps its callee and arguments.
- Defining a name over a whole-sheet range no longer overflows a 32-bit cell count, which caused a debug panic or an endless loop.

**Engine correctness**
- A dynamic reader (`OFFSET`, `INDIRECT`) in a layer of eight or more formulas could read a same-layer formula's previous value in a sequential recalculation after structural edits; it now re-plans after them.
- A computed General result clears a date format that the cell's previous result left, on the small-layer write path too.

**Bindings**
- C API: every entry point that returns a status catches panics and reports them as `fz_status` instead of aborting the host, and workbook lock poisoning is an error, not a panic. (#469, @Ocean82)
- WASM: cell and range coordinates are checked against Excel's grid, and lock failures throw instead of returning empty results. (#470, @Ocean82)

Thanks to @tommy230, @cloudexible, @Ocean82, @yuvalsegev and @birgerlie for the fixes in this release.

## [0.9.3] - 2026-09-11

- Aligned Rust product crates and Python/npm bindings at 0.9.3. Parser/common move together to **3.1.2** because the date/time text parsing change below lives in `formualizer-common`; `formualizer-parse` moves in lockstep with no source change and product crates now pin `formualizer-parse = "3.1.2"`. SheetPort spec remains 0.3.1.

### Changed

- Date/time text parsing accepts more Excel-compatible forms: single-digit years (`"1/2/5"`), `24:00`/`24:00:00` as midnight, truncated fractional seconds on a full `HH:MM:SS.f` field, and month-year-only forms (`"Jan 2003"`, `"January 2003"`) resolving to the first of the month. The month-year form requires a four-digit year, so `"Jan 3"` is not read as `2003-01-01`, and fractional-second truncation only fires when the dot terminates a full `HH:MM:SS` field, so a single-colon `"12:00.5"` is rejected as `#VALUE!` rather than silently accepted as `12:00`. Partially addresses #290; the `"24:00"`-as-a-full-day arithmetic case, sub-second retention, and `DATEVALUE`/`TIMEVALUE` datetime routing are tracked separately in #416. (#398)

### Fixed

- Computed the standard normal CDF with the Hart (1968) rational approximation as given by West (2005), replacing the Abramowitz & Stegun 7.1.26 formula that was accurate only to about 7e-8. `NORM.S.DIST`, `NORM.DIST`, `LOGNORM.DIST`, `GAUSS` and `Z.TEST` now agree with a 90-digit reference to about 2e-16 absolute error across the sampled real line, and `NORM.S.DIST(0,TRUE)` is exactly 0.5. Corrected a mistyped Cody CALERF constant in the small-argument `ERF` branch that skewed `ERF`, `ERF.PRECISE`, `ERFC` and `ERFC.PRECISE` by up to about 1e-7 near the origin. Relative accuracy in the far tails, large-argument `ERFC`, the inverse-normal family and the `Z.TEST` sample-versus-population deviation convention are tracked separately in #464. Contributed by @cloudexible. (#458, #461)
- Fixed endian-sensitive Bessel word extraction and integer-overflow paths, preserving extreme-order parity. `BESSELJ`/`BESSELY` now reject recurrence orders above 1,000,000 with `#NUM!` instead of risking unbounded work; existing constant-time paths remain available. No order-only or Debye cutoff fabricates zero/infinity for representable results. (#465)

- Prevent spills from overwriting pending formulas without preparing blockers; retain bounded, admitted retry regions and release failed reservations. Existing interactive Empty-overlay visibility remains unchanged.

- Fixed logged workbook formula setters silently swallowing binding/admission failures and clearing existing spills on rejection. Rejected assignments now report errors like unlogged setters; existing deferred-validation and non-atomic batch policies remain unchanged. Added fallible low-level editor APIs without changing legacy signatures. See [formula assignment contracts](docs/formula-assignment-failures.md). (#451)
- Fixed dependency edges disappearing across split bulk-ingest calls and stale consumers after bulk formula replacement. Complete initial loads retain their fast path. (#456)
- Preserved imported/staged formula sources after compressed preparation failures so inspection, edits and retries remain possible; corrected inspection of formula text without a leading `=` without changing genuine string-literal formulas. (#452, #455)
- Fixed blank criteria masks mistaking absent numeric/boolean text-lane data for empty cells, without adding numeric-string caches. Mixed wildcard masks now preserve the existing scalar matching policy across imported and edited data. (#457)
- Counted implicit blanks in COUNTIF/COUNTBLANK ranges arithmetically while keeping physical views bounded, including direct whole-row/column extents and available spill members beyond graph placement bounds. This addresses part of #285, not all blank-range or cross-engine criteria semantics. See [criteria compatibility](docs/criteria-ingest-compatibility.md).
- Isolated ordinary and supported shared/fragmented Calamine formula targets from unrelated preparation failures using indexed source selection. Partial families retain validated residual compression; complete-family demands retain compressed preparation without per-member AST expansion. Preserve source order, selected edits, retries and retained locator admission. Unsupported/reconciliation-dependent sources remain conservative; shared coordinate metadata adds disclosed linear cold storage. See [target preparation](docs/imported-target-preparation.md). (#453)
- Documented and tested the existing preparation-error boundary: spreadsheet guards do not turn unresolved-sheet/table preparation or request-level admission/cancellation failures into fallback values. No new reference-error policy was introduced. (#454)

### Python bindings

- Added a Python undo/redo/cancel regression suite with real outcome assertions; the two pre-existing defects it exposes (#301, #412) are pinned as strict expected failures rather than hidden. Contributed by @Ocean82. (#401)

### Security and hardening

- Bumped the docs site's `fumadocs-mdx` from 14 to 15, dropping the transitive `js-yaml` dependency flagged by SNYK-JS-JSYAML-18313070, and aligned `fumadocs-core`/`fumadocs-ui` with the MDX upgrade. Docs-site only; no published package payload changes. Contributed by @Ocean82. (#402)

## [0.9.2] - 2026-09-10

- Aligned Rust product crates and Python/npm bindings at 0.9.2; parser/common remain at 3.1.1 and SheetPort spec at 0.3.1. Cache-only XLSX APIs are additive and explicitly invoked; Python support is native-only, not Pyodide.
- Added explicitly invoked cache-only XLSX recalculation through Calamine, available by default in `formualizer-workbook` and the facade through the removable `xlsx-recalc` feature, with bounded namespace-aware admission, typed cache repair, source-epoch handling and package-preserving ZIP32 writeback. Unsupported metadata/results fail without publishing partial output.
- Exposed the shared cache-only core through Rust byte/file APIs, Python byte/file functions and a WASM `Uint8Array` API, without changing existing workbook APIs.
- Added cancellable Calamine byte ingestion and cooperative read/row/replay checkpoints.

- Added `UmyaAdapter::into_document` for both Umya backends, allowing evaluator ingestion and rich-document ownership to share one import without cloning or serializing the workbook.

- Added the opt-in `umya3` backend to `formualizer-workbook` and the facade (0.9.1), sharing adapter algorithms with the unchanged Umya 2 backend.
- Fixed lost border colours on Umya 3.1 XLSX import and colour-selector collisions during export using paired, bounded compatibility I/O. The cold writer repairs emitted colour definitions and style references from the authoritative document, retaining RGB/indexed/theme identity and tint without reimporting a workbook or evaluator.

## [0.9.0] - 2026-09-06

### Highlights

- Improved lookup, reference-returning conditional, LET/LAMBDA, and temporal-value compatibility.
- Fixed stale results after structural, named-symbol, logged, and atomic edits, with broader FormulaPlane parity coverage.
- Reduced repeated criteria work, registry locking, range traversal, and schedule copying; exactly converged nonvolatile cycles can remain clean between recalculations.
- Added Python workbook clock control, hardened parser and binding error paths, and corrected release package contents.

### Compatibility notes

- Rust callers constructing or matching `RangeKey::OpenRect` must use its four independent optional axis bounds instead of the former two optional coordinates. (#371)
- Review temporal egress and runtime XLSX source selection below when upgrading. The `mmap` feature is now a compatibility no-op; mapping is an explicit runtime choice.
- Product crates and Python/npm bindings move to **0.9.0**; common/parse move together to **3.1.1**. `sheetport-spec` remains **0.3.1** and the internal C ABI crate remains **0.1.0**.

### Changed

- **Exactly converged circular cells are no longer re-run on every recalc.** Under `CyclePolicy::Iterate` the engine redirtied every iterating SCC at the end of each recalc, so every circular cell in a workbook was re-evaluated on every recalculation, like Excel. An SCC is now retained clean across recalcs when the recalc that iterated it stopped because every member reproduced its previous value exactly — `|Δ| == 0` for numbers, identity for text, booleans and errors, and never a NaN identity — before the `max_iterations` cap, with no volatile and no dynamic-reference (`INDIRECT`/`OFFSET`) member. Such an SCC is a fixed point of its own inputs, so re-running it with the same inputs cannot change a value: it runs again only when the dirty graph reaches a member (a precedent edit, a formula change, a structural edit, a name rebinding) or when a config knob that can change its result changes between recalcs (cycle policy or tolerance, date system, workbook seed, volatile level, deterministic mode, range-expansion limits) or when a function that a member calls is registered or replaced in the function registry. Tolerance-only convergence (`|Δ| < max_change` but non-zero), capped SCCs (including the `max_iterations: 1` accumulator contract) and volatile cycles keep re-running every recalc, exactly as before. Retention is unconditional (there is no knob): it changes only the work done, never a value, and retained SCCs are invalidated by the same machinery that invalidates every other formula. `CycleTelemetry::reused_sccs` and `CycleTelemetry::reused_scc_members` count the retained SCCs served without a re-run in a request, and `EngineBaselineStats::retained_scc_members` reports the retained population. Measured in release on 78 ring SCCs of 120 members each (9,360 circular cells) plus three downstream column families: a no-change recalc goes 70 ms -> 0.3 ms, an unrelated-cell edit 84 ms -> 0.9 ms, and an edit feeding one SCC goes 72 ms -> 2.6 ms with exactly one SCC re-run (two passes), on identical checksums. (#368)

- FormulaPlane correctness now covers mixed-pass named-symbol scheduling with dynamic fail-closed preflight, format preservation across broadcast and computed-overlay writeback, transactional demotion of retained spans before Off-mode legacy evaluation without FormulaPlane dispatch, and dependent healing after name redefinition.
- FormulaPlane now admits `IF`, `IFS`, and `CHOOSE` spans when every result arm is a single cell or a statically scalar expression. Range, open-range, named, volatile, and dynamic-reference arms remain on the legacy path.
- Added the `CELL` and `HYPERLINK` builtins. Per the determinism decision in #239, `CELL` implements only the workbook/cell-property info types — `contents`, `address`, `col`, `row` and `type` — while host-dependent selectors (`format`, `filename`, `parentheses`, `prefix`, `protect`, `width`) and calls without a reference return `#VALUE!`. Argument errors propagate with their own kind (`=CELL("row",1/0)` is `#DIV/0!`), `contents` and `type` accept a literal in the reference position, and 3-D references are rejected. `HYPERLINK` returns its friendly name or link location as text. `CELL` is context-dependent (`WorkbookMetadata`) like `SHEET`/`SHEETS`, so the formula-plane ingest rejects it. Off-sheet `address` qualification is fixed as part of #333; `CELL("contents", <blank>)` still yields Empty rather than Excel's `0` and is left open there pending the #319 blank-coercion study. (#329)
- Calamine XLSX path loading now selects its retained backing source at runtime with `XlsxPathSource::{SharedFile, DirectMmap}`. `SharedFile` remains the safe default; explicit `DirectMmap` never silently falls back and carries a caller-enforced no-destructive-mutation contract. Python exposes the same choice through `XlsxPathSource` on `load_workbook` and `Workbook.load_path`.

  **The `mmap` Cargo feature no longer selects any behaviour.** Enabling it does not change how `SpreadsheetReader::open_path` loads a file: the default source is `XlsxPathSource::SharedFile` with or without the feature, and `XlsxPathSource::DirectMmap` is the only way to obtain a memory mapping. The feature is retained purely so existing `features = ["mmap"]` declarations keep compiling; it is a no-op alias and can be dropped from downstream manifests. A test compiled only under `--features calamine,mmap` pins this.

  **`memmap2` is now an unconditional dependency of the `calamine` feature** (on `unix` and `windows` targets; it is not pulled in on wasm). It was previously reachable only through `mmap`. Keeping it behind `mmap` was considered and rejected: because mapping is now a runtime choice on a public enum variant, gating the dependency would make `XlsxPathSource::DirectMmap` return `ErrorKind::Unsupported` in every default `calamine` build — including the Python extension, which enables `calamine` but not `mmap` — and would reintroduce exactly the build-time behaviour selection this change removes. `memmap2` is a small, dependency-free crate, so the unconditional cost is one extra compilation unit.

- The Calamine `SharedFile` XLSX source now keeps a 64 KiB per-cursor readahead window behind the shared file lock, so a ZIP scanner's many small reads coalesce into few locked `seek`+`read` pairs. The window is keyed by absolute offset, so seeks landing inside it are served from memory. Measured on a 60 MiB, 12-sheet package with 48 scoped names and eight external-link targets, counting `read` syscalls on the workbook fd: metadata-forced 268 -> 17, open-only 69 -> 11; on a 46 KiB package, metadata-forced 255 -> 14. Wall time is unchanged. Snapshot semantics are unchanged — `SharedFile` was never a snapshot, and concurrent truncation still surfaces as ordinary EOF/I/O/ZIP errors.

- Named-range definitions now track structural inserts and deletes like all other references; previously they stayed pinned to their original coordinates. Deleting a band containing a name target now invalidates the definition to `#REF!`. (#170)
- Computed temporals are numeric during evaluation (`ISNUMBER`/`TYPE` now match Excel). Native scalar, range, table, Python, and SheetPort egress materializes date/time values from the cell's effective format; callers can opt into uniform raw serials. A known datetime class preserves midnight datetimes, while calamine's code-lossy date-ish signal can only classify pure fractions as time, day-plus-fraction serials as datetime, and integers as date.
- Arrow dependencies upgraded 58.2 → 59.2 across `formualizer-eval` (`arrow`, `arrow-array`, `arrow-buffer`, `arrow-schema`, `arrow-select`, `arrow-cast`). No API or behaviour change; full suite green on the pinned surface, native and wasm32.

- **Parser/SDK track `parse-v3.1.1`.** The previously published 3.1.0 track introduced `NumberFormat`, `FormatClass`, and `numfmt::builtin_code`. This release advances both parser-track crates to 3.1.1 for parser hardening and package-content corrections; product crates now pin `formualizer-parse = "3.1.1"`. Release preflight requires matching common/parse versions and actual registry availability before the product track can publish. (#439, #444)
- Pyodide wheel documentation now reflects distribution reality: native wheels are on PyPI, while Pyodide wheels are built and smoke-tested and retained as the `wheels-pyodide` Actions artifact for download or self-hosting from a compatible wheel URL.

### Performance

- Bounded range traversal to relevant row segments and projected numeric/error lanes without repeatedly materializing unrelated values. Preserved order, overlays, ownership and cancellation behavior. Synthetic results and the small generic-head regression are documented in the benchmark report; these are not universal workbook speedup claims. (#436)
- Shared immutable cached legacy schedules instead of deep-copying nested vectors on eligible requests. Cache eligibility and target routing are unchanged. Synthetic same-chain edit/recalculation medians improved, with shared-host attribution limits and a small alternating-case regression retained in the report. (#441)

- **Reduced criteria, registry, and exact-lookup overhead.** Criteria masks are memoized per invocation, predicate, and column with a conservative 1 MiB admission charge; ordinary registry hits take a read lock and clone only the current function handle; exact indexes are reclaimed at exclusive Engine snapshot-mutation boundaries with retained-payload admission accounting. Matching rules are unchanged; tranche probes show less repeated mask work and fewer direct-registry allocations, while no-edit lookup recalculation reuses the index. (#431)

### Fixed

- Resolved LET/LAMBDA locals before workbook named-range lookup in range-consuming arguments, so expressions such as `LET(r,A1:A3,SUM(r))` work and local names consistently shadow workbook names. (#339)
- Preserved selected references through `IF`, `IFS`, and `CHOOSE`, allowing compositions such as `OFFSET(IF(TRUE,A1,B1),2,0)`. `IFERROR` and `IFNA` remain value-returning. (#369)
- Propagated `IF` condition errors unchanged without evaluating either arm. (#372)
- Made bounded single-cell `INDEX` selection read only the selected cell, avoiding phantom cycles under runtime cycle detection with bulk ingest. Static-cycle behavior and other INDEX shapes remain unchanged. (#370)
- Preserved independent row/column bounds in open ranges, fixed zero-column plan labels, and handled wholly unbounded range dependencies without dropping coverage. (#371, #377)
- Treated an omitted `XLOOKUP` fallback as absent rather than numeric zero, and kept exact text needles from matching numeric cells. (#340)

- Logged formula/topology edits, atomic commits, and undo/redo now invalidate cached schedules and retained plans according to the replayed operation. Partial replay failures invalidate before returning; existing-cell value-only edits preserve eligible schedule hits while clearing lookup snapshots. (#435)

- Logged Engine mutations now use a complete operation-local capture for graph rollback, Arrow mirroring, FormulaPlane invalidation, and explicit action journals before publishing to the caller's optional audit `ChangeLog`. Disabled, zero-cap, and saturated audit policies no longer make a direct edit or atomic rollback incomplete, and failed actions no longer evict older retained audit entries. Retention policy is unchanged: index-based `undo_logged` can replay only events still present in its external log and cannot recover disabled or evicted history; explicit `ActionJournal` undo/redo remains the retention-independent path. (#434)

- **FormulaPlane first evaluation is linear again when a rejected legacy formula column sits next to accepted spans.** The mixed-schedule dirty projection merged every changed cell into its consumer's dirty domain with a clone-and-compare `Vec` union, so a column of `n` dirty legacy cells cost O(n²) on the all-dirty first evaluation whenever any span was present on the sheet. On a running-balance column (`InternalDependency` reject) plus two unrelated span families, the Authoritative penalty over `Off` grew 37 → 168 → 736 → 3,100 ms across 2,400 / 4,680 / 9,360 / 18,720 rows (4.2x to 4.5x per doubling, `probe-fp-reject-chain --spans 2`); it is now 2 → 13 → 9 → 56 ms, an Authoritative/Off ratio of 1.03x to 1.11x at every size. Dirty domains now accumulate through a hash-backed `DirtyDomainAccumulator` shared by the closure and the mixed scheduler, with identical output (arrival order, cross-kind dedupe, `Whole` absorption). `probe-fp-reject-chain --spans 2 --max-ratio 3` pins the shape in the parity workflow. (#405)
- Approximate `MATCH` over an array literal now applies the same sortedness guard as the reference-backed path and as `VLOOKUP`/`HLOOKUP`, so `MATCH(2.5, {3,2,1}, 1)` returns `#N/A` on data that is not ascending instead of a silently wrong position. Previously the array-literal branch called the unguarded search, so an ascending `MATCH` over descending data returned a match while the equivalent `VLOOKUP(..., TRUE)` returned `#N/A` — a new inconsistency introduced by the very change meant to make lookups consistent. The guard now lives in the shared `binary_search_match` (ascending for `match_type` 1, descending for -1). The `MATCH`, `VLOOKUP` and `HLOOKUP` docstrings, and the generated `vlookup`/`hlookup` reference pages, are corrected to describe the `#N/A`-on-unsorted behaviour rather than the previous "can return incorrect rows". (#283)
- Exact `MATCH`, `VLOOKUP` and `HLOOKUP` no longer select a blank candidate as numeric zero; their blank lookup values still select real numeric zero, including signed `-0`. In exact and wildcard modes, `XMATCH` and `XLOOKUP` instead match a blank lookup value only to a blank candidate, choosing the first or last blank according to search direction. Numeric zero never selects a blank, empty text remains distinct, and indexed and scan paths agree. (#319)
- FormulaPlane span evaluation now fails closed when a placement produces an array result instead of collapsing it to the array's top-left element. A span publishes exactly one value per placement, while the legacy evaluator routes `LiteralValue::Array` results into the spill planner, so the collapse would have broadcast a single value across the whole span while legacy spilled a rectangle. The sink now returns a typed error before anything is published; the coordinator drops the layer's uncommitted write buffer, transactionally demotes the offending span to legacy vertices, and replans, so the placements re-evaluate on the legacy path with correct spill semantics. No stock template reaches this today — it is a fail-closed backstop for future dynamic-array admission — and it is pinned by a test-only function with declared-scalar semantics that returns an array at runtime. (#388)
- **A row or column delete inside a FormulaPlane span no longer serves pre-delete values when the span's reads are displaced from its placements.** A span whose formulas read a band elsewhere on the sheet (e.g. `C150:C270` holding `=A{r-140}`) survived a delete that straddled its result domain by *compacting*: the domain closed over the deleted band, the template AST was kept verbatim and only the origin was carried through the delete. That keeps one relative offset for the whole surviving domain, but placements above the band keep their authored offset while placements below move up and must read the same cells as before — two different offsets. Deleting rows 200:201 left `C200` serving `=A60`'s value where Excel and the legacy per-cell path serve `=A62`'s; trimming the head with the origin row surviving diverged the same way. Compaction is now gated on an explicit frame identity (read, placement and origin displacement must satisfy `d_r == d_p - d_o` for every relative read bound of every surviving placement, and no read bound may land inside the deleted band); when it does not hold the span splits at the deleted band into an untouched upper half and a shifted lower half — the same surgery mid-domain inserts already use — and demotes to per-cell formulas when that split is not provably clean. Lockstep deletes, tail trims and whole-span shifts still compact into a single span. (#171)
- **Deleting or rebinding a name no longer leaves formula-backed dependent names serving stale values.** `DependencyGraph::delete_name` and `update_name` dirtied the deleted name's dependents with a non-propagating mark, which is correct for a grid formula (a leaf of the invalidation walk) but wrong for a dependent that is itself a name vertex: a `NamedDefinition::Formula` such as `B_name = "=A_name*2"` was dirtied and recomputed, while every cell reading `B_name` kept its cached value. With `A_name -> $A$1`, `B_name = "=A_name*2"` and `C1 = "=B_name"`, deleting `A_name` left `C1` at its old number instead of `#NAME?`, and later writes to `A1` did not reach it either. A cell referencing the deleted name directly always invalidated correctly; only the name-to-name edge was missed. Both paths now propagate through `mark_dirty_many` (which honours deferred-dirty scopes), and `delete_name` additionally re-extracts the dependency edges of affected name vertices via `rebuild_name_dependencies`, the same healing pass cell formulas already received, so a later define re-binds them. (#365)

- FormulaPlane computed-format writes now commit with values and stale-sideband purging only after authoritative commit-window preflight, without per-placement locks or virgin-lane format hash work. General recomputation clears only covered computed formats, and General source-format runs now fall through to computed formats while genuine source and user-overlay formats retain precedence.
- SheetPort ports now coerce temporal values to the manifest-declared type at the port boundary: `number`/`integer` ports receive serials regardless of the engine's `TemporalEgress` policy, and `date`/`datetime` ports receive native temporals; the manifest is the protocol contract, engine egress is only a default.
- Date arithmetic no longer conditionally propagates `LiteralValue::Date`; a position-keyed, non-sticky scalar format annotation carries temporal display class independently, fixing #312 without exposing annotations to bulk numeric kernels. Date-plus-time yields datetime, date-plus-percent and date-plus-plain-number yield date, and unspecified class pairs drop the annotation. Selection functions preserve the chosen scalar annotation, including `IFERROR`, `IFNA`, and scalar-argument `MAX`/`MIN`; `MAX`/`MIN` over multi-cell ranges do not yet recover the winning cell's format.
- Before merge, the unreleased format channel was hardened so row, column, and sheet structural edits purge affected derived-format positions, and value/formula writes invalidate format state in both ephemeral and interactive/changelog modes. This prevents shifted plain values and logged overwrites from inheriting stale temporal formats; neither pre-merge regression shipped.
- Temporal values saved through `Workbook::to_xlsx_bytes` round-trip as date-system-aware numeric serials instead of text, restoring arithmetic while leaving display and number-format fidelity to the format channel. (#355)

- Structural row inserts and deletes now invalidate compressed open-range readers when the edited axis intersects and an indexed occupied column crosses the range. Bounded formulas whose AST is adjusted remain conservatively dirtied, and column edits retain conservative cross-axis invalidation because Arrow has no cheap occupied-row index. (#313, #314)
- **A structural edit no longer reaches a defined name, table or external source.** Those three, plus sheet-scoped names, are identified by name and have no position on any sheet, but the graph gave them fabricated grid coordinates on a real user-visible sheet: the first workbook name landed on `Sheet1!$A$1`, the second on `$B$1`, and a table on its range's anchor cell. The only thing separating such a vertex from the actual cell at that address was its deliberate absence from the cell index — a convention, not a structural property. Two code paths broke it, and both are fixed by giving symbols their own address space. (#302, #304)

  A **default-sheet row or column insert** shifted a name's vertex onto an addressable cell *and* published it in the cell index at the new address. Every dependency resolved afterwards against that address then bound to the name instead of the cell. Three consequences followed, each measured against a matched control that varied only the insert row: a formula written later as `=A2+1` acquired `deps == ["NamedScalar@Sheet1!$A$2"]` rather than a direct cell edge, so editing the *name's* target dirtied an unrelated default-sheet formula; an ordinary data write at the hijacked address rewrote the name's own vertex from `NamedScalar` to `Cell`, silently destroying the name while `resolve_name_entry` kept returning it; and deleting the row the vertex then occupied stranded the name, after which `=Tracked+1` served `71` where `701` was correct. The same happened for sheet-scoped names, for tables, for expanded ranges that merely *covered* the address, and for the vertex's later positions after repeated inserts. (#304)

  A **structural edit on a completely unrelated sheet** dropped formula→name edges. Deleting row 1 or column 1 of the default sheet swept up any name vertex parked at `$A$1` as an ordinary resident of that row or column and deleted it, taking its edges with it — even when both the formula and the name's target lived on another sheet entirely. Subsequent changes to the name's target no longer dirtied the formula, which then served silently stale values. (#302)

  Symbol vertices now hold a `SymbolAddr` in an address space disjoint from the grid's, and the structures keyed by position — the cell index, the per-sheet range index, and the iteration that drives every structural edit — accept a `GridAddr`, which a symbol cannot produce. `NameScope` is now purely lookup metadata and no longer decides where a vertex lives. Evaluation results are unchanged; a name's scope, resolution and dirty propagation all behave exactly as before.

### Python bindings

- Added `Workbook.set_deterministic_clock` to pin time on an existing workbook for its next recalculation, including deterministic embedding and Pyodide use. (#341)
- Accepted `NImpl` and `Error` in `LiteralValue.error`, allowing all canonical error kinds to round-trip. (#354)
- Replaced panicking AST/Token conversions and a Sheet cache-lock unwrap with Python error propagation while preserving callback reentrancy guards. (#404)

### Packaging

- Included canonical project license texts in Rust, Python, and npm package payloads. Python's declared license remains MIT; shipping both repository texts does not change that declaration. The published `sheetport-spec` 0.3.1 payload is unchanged. (#444)
- Pinned native Rust/package release builds to Rust 1.93.0; Pyodide retains its xbuildenv-derived toolchain. Made release-preflight fixtures independent of the product version. (#442, #444)

### Security and hardening

- Bounded parser recursion to 72 parser frames so excessively nested formulas return a parser error instead of exhausting the stack, with accepted-boundary coverage for 64 nested calls and parentheses. The limit counts parser frames rather than Excel nesting levels; recursive destruction of very long flat ASTs remains a separate known limitation (#411). Original recursion guard contributed by @chiliec. (#408)
- Release preflight now fails closed when declared binding feature profiles drift from the canonical value-feature policy; Pyodide's explicit `system-clock` opt-out remains the only approved exception. (#433)

- Bumped the docs site to Next.js `16.2.11`, clearing nine npm advisories affecting `next` `16.2.6` (four high: GHSA-89xv-2m56-2m9x, GHSA-p9j2-gv94-2wf4, GHSA-6gpp-xcg3-4w24, GHSA-m99w-x7hq-7vfj). The docs site's `bun.lock` was removed; `pnpm-lock.yaml` is the only lockfile the site builds and deploys from.

### Known limitations

- Workbook undo can drop a dependent formula edge after writing a referenced empty cell (#301), leave a retained formula AST and dependency edge referring to different rows after undoing a logged row insertion (#303), truncate the changelog and lose the undone operation's audit record (#367), or leave an evaluated formula written to a fresh cell in place (#412). Long flat, left-associative chains can overflow the stack during recursive AST drop even when parsing returns `Ok` (#411).

### Contributors

Thanks to @Ocean82, @chiliec, and @tommy230 for contributed fixes, parser hardening, and independently captured lookup compatibility cases and reruns. The integration preserves original authorship. (#438, #439)

## [0.8.4] - 2026-08-14

### Changed

- **Loading a file no longer leaves a phantom default sheet, so sheet indices shift.** A freshly constructed `Workbook`/`Engine` is seeded with one default sheet (`Sheet1`), and every backend loader appended the file's sheets alongside it. Loading a workbook whose sheets were `Data` and `Extra` produced `sheet_names() == ["Sheet1", "Data", "Extra"]` — a sheet that does not exist in the file — and `SHEET()` on the file's first sheet returned `2` instead of `1`. The default sheet is now folded into the file's first sheet, so the same load produces `["Data", "Extra"]` with `SHEET()` returning `1` and `2`. This affects the calamine, umya, json and csv backends alike; previously only csv was accidentally immune, because its sheet name is `Sheet1` by default and so always collided with the seeded one. (#332)

  Concretely, for any file whose first sheet is not named `Sheet1`: `Workbook::sheet_names()` (and `wb.sheet_names` in the Python and WASM bindings) loses the leading `"Sheet1"`; `SHEET()` and `SHEETS()` return one less than before; engine `SheetId`s shift down by one (`Data#1` becomes `Data#0`); and a saved artifact no longer carries the injected empty sheet — measured, `to_xlsx_bytes()` after a calamine load wrote `["Sheet1", "Data", "Extra"]` into the output file and now writes `["Data", "Extra"]`. Sheets are addressed by name everywhere they are persisted (the JSON document format keys sheets by name, SheetPort manifests bind by sheet name), so no stored artifact embeds an index that this changes; the change is confined to in-memory ids, `SHEET()`/`SHEETS()` values, `sheet_names()` output, and the sheet list written into saved files.

  The fold happens only when the engine is otherwise untouched — one sheet, the default one, with no cells, no named ranges, no staged formulas and no row-visibility state. `EngineLoadStream::stream_into_engine` is public and takes a caller-supplied engine; when that engine already holds user content, the default sheet is left exactly as it is and the file's sheets are added alongside it, so existing data is never renamed away or overwritten. All four backends now route sheet registration through one shared entry point, `Engine::adopt_file_sheets`.

- **A file containing two sheets whose names differ only by case is now rejected at load** with `#VALUE!: Duplicate sheet name in workbook`. Sheet names are unique and case-insensitive in Excel, and `add_sheet` is idempotent, so such a file previously merged the two sheets silently and let the second sheet's cells overwrite the first's. (#332)

### Performance

- `Workbook::set_values` — the batch path behind `Sheet.setValues` in the JS/WASM binding — pre-allocates the Arrow sheet to the batch extent once instead of growing it a row at a time. Each per-cell growth rebuilt the whole column's type-tag array and every present lane, so a batch of N cells did O(N²) work. Measured natively on a single numeric column: 20,000 rows went from 835 ms to 126 ms, a 6.6× improvement, with per-cell cost flat rather than growing with N. Contributed externally. (#335)

### Fixed

- A name scoped to a single sheet no longer answers a query that asked for no scope. `has_name(name, None)` and `resolved_name_value(name, None)` mapped the absent scope to the *default* sheet, and sheet-scoped names are resolved before workbook-scoped ones, so a name scoped only to `Sheet1` was indistinguishable from a workbook-scoped name — while the same query against any other sheet correctly reported it absent. An unscoped query now means workbook scope, and nothing else. (#110)
- Target preparation no longer pulls in the default sheet for range dependencies that carry an unresolved sheet locator. A `Current` locator means "the sheet this reference lives on", and two sites substituted the workbook default instead — one of them via a `_` wildcard that also swallowed named-sheet locators, so a sheet name that failed to resolve silently became the default sheet. A named formula scoped to `Alpha` with a whole-column dependency selected cells on both `Alpha` and `Sheet1`; it now selects `Alpha` alone. Sheet resolution for these paths is now a single derivation that requires an explicit context sheet, and every locator variant is matched exhaustively so a new variant is a compile error rather than a silent default. (#110)

- Batch writes no longer report a sheet extent larger than the cells they wrote. `set_formulas` computed its pre-allocation from the row count including trailing empty rows, which write nothing, so a batch ending in an empty row reported one row too many — and a batch anchored at the last grid row reported row 1,048,577, which cannot exist. `set_values` inherited the same computation when it gained pre-allocation. Both now derive the extent from the last row that actually contains cells. (#335)

- Date-typed cells are treated as the numbers they are throughout the financial and statistical builtins. Excel has no separate date type on the sheet — a date cell holds a serial and is only formatted as a date — but three copy-pasted private coercion helpers plus two range collectors had no date arm, so `Date`/`DateTime`/`Time`/`Duration` cells were dropped or rejected. The consequences ranged from loud to invisible: `PRICE`, `YIELD`, `ACCRINT`, `ACCRINTM`, `TBILLPRICE`, `TBILLEQ`, `TBILLYIELD` returned `#VALUE!` when handed the date cells a workbook loaded from XLSX actually contains in their `settlement`/`maturity`/`issue` arguments; `NPV` returned `#VALUE!`; `XNPV`/`XIRR` returned `#NUM!` on their `values` argument; and `IRR`, `MIRR`, `MEDIAN`, `STDEV`, `VAR`, `LARGE`, `SMALL`, `PRODUCT`, `DEVSQ`, `PERCENTILE`, `QUARTILE`, `CORREL`, `SLOPE`, `RSQ`, `COVARIANCE`, `MAXA`, `MINA`, `AVERAGEA`, `STDEVA`, `VARA` and their siblings returned a *different number* with no error at all — while `SUM`, `AVERAGE` and `COUNT` over the very same range counted the date. All of these now agree with the numerically identical serial. (#328)
- `XNPV` and `XIRR` truncate date serials to whole days. A cell holding `2024-01-01 12:00` (serial 45292.5) now discounts as day 45292, matching Microsoft's documented remark that numbers in dates are truncated to integers, and reproduced against LibreOffice 24.2.7.2, which returns `308.187137202582` where formualizer previously returned `308.357947738306`. (#328)
- The date-serial conversion used by the financial builtins is now the crate-central `coercion::to_serial_strict` rather than three local duplicates, so it honours the workbook's date system and covers `Time`/`Duration` as well as `Date`/`DateTime`. (#328)

### Python bindings

- `SheetPortSession.evaluate_once`, `write_inputs`, `read_inputs` and `read_outputs` release the GIL while the engine runs. `SheetPortSession` owns a `Workbook` and `from_manifest_yaml` accepts a user-supplied one, so Python-backed custom functions are reachable from a SheetPort evaluation and hit exactly the deadlock fixed on `Workbook.evaluate_*`: the calling thread held the GIL waiting for the parallel layer while rayon workers blocked in `PyGILState_Ensure`. (#327)
- Using a `Workbook` from inside one of its own Python custom functions raises `RuntimeError` instead of hanging forever. The engine holds a non-reentrant lock for the duration of an evaluation, so `get_value` on an uncached cell, `set_value`, `sheet_names`, a nested `evaluate_*`, `Sheet.get_cell` and every other workbook operation could never be granted and blocked permanently — non-deterministically, since `get_value` served from the compatibility cache returned normally. `cancel()` and `reset_cancel()` remain safe from a callback, and a callback may still drive a *different* workbook. The contract is documented on `register_function`. (#327)
- The Python test suite is bounded by `faulthandler_timeout` with `faulthandler_exit_on_timeout`, and every CI job has a `timeout-minutes`. A deadlock regression now fails in 90 seconds with every thread's stack dumped, instead of running until GitHub's six-hour default. Measured: neither pytest-timeout's `thread` nor its `signal` method fires during a GIL deadlock, because both need to execute Python. (#327)

## [0.8.3] - 2026-08-13

### Fixed

- Approximate `MATCH`, `VLOOKUP`, and `HLOOKUP` skip error cells in the lookup range instead of propagating them. 0.8.2 introduced range-wide propagation, which diverged from desktop Excel on 8 of 10 measured oracle rows: a single `#DIV/0!` anywhere in a lookup column poisoned every approximate lookup over that column, where Excel answers normally. Error cells are projected out of the search exactly like blanks and other-class entries — they cannot be returned, do not break sortedness, and are not propagated even when a bisection probe lands on one. A range with nothing searchable left yields `#N/A`, and exact mode still never matches an error cell. Oracle contributed by an external reporter running desktop Excel 16.105.3 under AppleScript automation. (#326)
- Descending approximate `MATCH` returns the *first* entry of an exact-match run rather than the last, matching Excel; the last qualifying entry is still returned when the needle falls between two values. This affected ranges with fewer than eight searchable entries, whose linear path lacked the exact-match rule the bisection path already had. (#326)

## [0.8.2] - 2026-08-11

### Fixed

- Python wheels evaluate `TODAY()` and `NOW()` against the host clock. The binding did not enable the `system-clock` feature, so the engine fell back to a fixed clock at the UTC epoch and every volatile date/time builtin answered 1970-01-01 in every published wheel — silently, with no error and no type difference, so any ageing bucket or accrual-to-date returned a plausible wrong number. Reported externally. (#318)
- Temporal values compare as workbook-date-system serials across exact and approximate lookup paths, including warm lookup indexes. (#316)
- Approximate `MATCH`, `VLOOKUP`, and `HLOOKUP` skip blank and incomparable entries without losing original-range positions, while propagating lookup-range errors. (#317)
- Descending approximate `MATCH` returns the last qualifying entry for ranges with eight or more searchable values, including ranges with interior blanks. (#320)

## [0.8.1] - 2026-08-11

### Fixed

- Row and column deletion now recalculates formulas that read affected whole-column, whole-row, or other compressed open ranges, instead of returning stale pre-deletion values while reporting them as current. Insertion still does not invalidate position-sensitive open-range readers such as `MATCH` and `INDEX`; that pre-existing gap is tracked separately. (#306)
- Arithmetic on a date-typed cell no longer returns `#NUM!` when the result falls outside the representable date range. `Date`/`DateTime` operands keep their temporal tag when the resulting serial is representable, and degrade to a plain number when it is not, instead of manufacturing a numeric-domain error. This most visibly affected `end_date - start_date` accrual expressions whenever the period ran backwards: a perfectly ordinary negative day count became `#NUM!` and propagated through every downstream cell. NaN and infinity operands continue to error. Reported externally with a full reproduction and LibreOffice cross-check. (#310)

## [0.8.0] - 2026-08-10

### Engine introspection (new)

- Added `formualizer_eval::engine::inspect`, a public, engine-native introspection API: `inspect_cell`, `precedents`, `dependents`, `trace`, and `range_page`. Reports are owned, stamped snapshots addressed in A1 space, bounded by explicit `max_work` discovery budgets that degrade in band rather than failing, with truncation reported through `TruncationReport`/`OmittedCount`. Declared references come from the formula authority rather than the dependency graph, so precedent shape and source order survive; the graph supplies reverse reachability and state. Cycle classification is complete, not merely sound: a reachability post-pass guarantees that an unmarked link is safe to expand. Bounded `dependents` selection is canonical — the address-least N of the candidates discovered within budget — so truncated reports do not depend on internal representation.
- Reports are plane-independent: legacy and authoritative FormulaPlane engines return field-identical reports for identical logical workbook state, apart from state stamps, with two documented exceptions — per-cell staleness may be more conservative under FormulaPlane authority after structural edits and before re-evaluation, and reports produced under a binding `max_work` budget are representation-dependent in how much they discover.
- Python bindings expose all five entry points with keyword options matching core defaults, immutable typed reports, `Arc`-backed trace graphs whose node handles outlive their parents, A1-keyed mapping access, bounded `__repr__`, `to_dict()`, value equality and hashing where the core defines them, and a typed exception hierarchy carrying stable codes. Every output enum carries an explicit `Unknown` member so future core variants can never masquerade as a specific known one.
- WASM bindings expose the same surface with owned maps-as-objects reports, decimal-string `u64` stamps and omitted counts, stable tagged enum and value shapes, typed inspection errors including binding-side input validation, and an explicit hand-written TypeScript surface checked against real runtime output by a committed conformance gate.

### Added

- `formualizer_common::{CellAddress, RangeArea}` grid address types with validated construction and total `Display`, plus `address::format_a1_sheet_name` and `a1_sheet_name_needs_quoting`.
- A unified used-extent resolver behind explicit `ExtentPolicy` variants, replacing roughly two dozen ad hoc extent derivations while preserving each site's documented behaviour.
- A streaming, source-ordered semantic reference collector (`engine::refs`) now used by the graph, ingest, and plan-expansion paths, replacing three independent walks.

### Fixed

- Omitted function-argument slots are represented in the AST and evaluated as Excel does, instead of being silently treated as empty text or blank cells. (#277)
- `DCOUNTA` and `DGET` no longer mishandle empty-text criteria. (#281)
- `VLOOKUP` and `HLOOKUP` default `range_lookup` to approximate matching, matching Excel and LibreOffice. (#280)
- Formula results reached through a truly blank cell publish numeric `0`. (#279)
- Date and time text values coerce correctly in arithmetic. (#289)
- Wildcard `*` matching in criteria is correct for all patterns, verified by 64,687,036 differential comparisons against two independent reference implementations. (#284)
- `NPV` accepts variadic value arguments with Excel's reference and array semantics, verified against 804 corpus workbook cells. (#293)
- Saturating area arithmetic at three reference-collection sites, and heap-based iteration replacing recursion in reference collection, so deeply nested formulas no longer risk stack exhaustion.
- `Engine::get_cell` returned the anchor placement's literals for parameterized span families under FormulaPlane authority, producing wrong formula text.


### Python bindings

- Added immutable, typed reports for `Workbook.inspect_cell`, `precedents`, `dependents`, `trace`, and `range_page`, including A1-keyed trace-node access, bounded representations, serialization helpers, state stamps, and inspection-specific exceptions.

### Breaking changes

- VLOOKUP and HLOOKUP now default `range_lookup` to approximate matching (`TRUE`), matching Excel and LibreOffice. Existing formulas that relied on the old exact default should pass `FALSE` or `0` explicitly to keep exact matching; numeric zero and explicitly omitted slots are exact.

#### Parser/SDK 3.0 preparation

- `ASTNodeType` adds the `Omitted` variant for explicitly omitted function-argument slots. Exhaustive Rust matches and AST projections must handle the new node; it remains distinct from empty text and blank-cell values. (#277)
- `formualizer-common` and `formualizer-parse` now share version 3.0.0. The major records the removal of the four 2.0 token-vector/classifier `Parser` constructors in favor of source strings, `TokenStream`, and `ParserBuilder`; the deleted token-vector parser is not restored. See `docs/parser-sdk-3-migration.md`. (#257)
- Reported error/outcome vocabularies (`ExcelErrorKind`, resource and staleness reasons, `ExcelErrorExtra`, common coordinate/address/value errors, `RecoveryAction`, and `ParsingError`) are now non-exhaustive. Downstream output mappings use deliberate future fallbacks, while caller-supplied/core enums remain exhaustive. Serde unknown variants remain a separate wire-compatibility concern. (#257)
- Restored the inexpensive legacy `formualizer_common::value::{datetime_to_serial, serial_to_datetime}` paths as forwarding reexports; the root and `date_serial` paths remain available. (#257)

#### Rust product API freeze (#259)

- **FnCaps representation:** `bits`, `from_bits*`, and the `Flags::{Bits,Primitive}` associated representations widen from `u16` to `u32`, because `LOCAL_ENVIRONMENT` and `MAY_SPILL` use bits above 15. Callers persisting or transporting capability bits must use `u32`; inferred integer types generally need no source change.
- **Checked graph mutations:** `DependencyGraph::add_dependency_edge`, `DependencyGraph::bulk_insert_values`, and `DependencyGraph::set_cell_value_bulk_untracked` now return `Result<(), ExcelError>` instead of `()`. Propagate with `?` or deliberately handle each error; do not discard it.
- **Checked editor transaction:** `Engine::edit_with_logger` now returns `Result<T, EditorError>` instead of `T`. Propagate or handle validation and rollback failures.
- **Opaque cancellation:** `Engine::{evaluate_all_cancellable,evaluate_cells_cancellable,evaluate_until_cancellable,cancellation_token}`, `Workbook::{evaluate_all_cancellable,evaluate_cells_cancellable}`, `EvaluationContext::cancellation_token`, `FunctionContext::cancellation_token`, and `RangeView::with_cancel_token` use `CancelToken` rather than released raw `Arc<AtomicBool>` handles. Existing flags migrate with `CancelToken::from_flag(Arc::clone(&flag))`; context implementers should clone the handle, and hot loops should poll `is_cancelled()`. (#233)
- **Compatibility restoration (A):** The nine `formualizer_eval::builtins::datetime` paths (`create_date_normalized`, `date_to_serial`, `date_to_serial_for`, `datetime_to_serial`, `datetime_to_serial_for`, `serial_to_date`, `serial_to_datetime`, `serial_to_datetime_for`, and `time_to_fraction`), four-argument Excel-1900 `ArrowSheet::new_sparse`, explicit `new_sparse_with_date_system`, and the already-restored common date aliases are available again. The documented typed `#NUM!` hardening remains for 0.7.1 cases that panicked.
- **Accidental-surface narrowing (B):** Raw `TableEntry` lookup, the graph-only `first_load_assume_new` hint, dynamic-reference collector storage, policy/context variants, raw FormulaPlane tuple construction, concrete builtin implementations, default test support, and transaction prototypes are no longer supported public surface. Migrate direct callers to `TableMetadata`, `Engine::first_load_assume_new`, released reference-adjustment conveniences, opaque FormulaPlane descriptors/accessors, `builtins::load_builtins`, the opt-in `test-support` feature, or the retained production editor APIs as applicable; dynamic-reference collector storage has no supported public replacement.
- **Extensible outputs (C):** Approved report/output enums and structs are non-exhaustive. Downstream enum matches need `_`; report struct literals are unsupported, while fields on engine-returned values remain readable. Treat `TargetEvalDelta` sheet IDs and FormulaPlane route IDs/epochs as request/session-local telemetry that must not be persisted or replayed; Python and WASM map future SheetPort errors to generic fallbacks.
- **Package/freeze evidence (D):** CFFI, Python, and WASM Cargo packages are non-publishable on crates.io; use their C library/header, PyPI wheel, and npm channels instead.

### Added

- Exposed all five engine introspection entry points through the WASM workbook binding with owned maps-as-objects reports, decimal-string state stamps and omitted counts, stable tagged enum/value shapes, typed inspection errors, and an explicit TypeScript surface. Duration values retain the inherited `TimeDelta { secs: N, nanos: N }` debug string pending a coordinated pre-1.0 workbook value-convention revision.
- Added the read-only engine-native introspection API: stamped owned cell snapshots, declared precedents, bounded direct and range-covering dependents, bounded BFS trace DAGs with reachability-based cycle/convergence/spill semantics, and revision-checked semantic range pages. Reports preserve canonical sheet casing and source-ordered reference shape without semantic mutation, though inspection may warm snapshot-guarded performance caches. Inspection reports are plane-independent: legacy and authoritative FormulaPlane engines return field-identical semantics for identical logical workbook state, apart from state stamps. Two exceptions apply: after structural edits and before re-evaluation, per-cell staleness may be more conservative (`Dirty`) under FormulaPlane authority than legacy; and reports produced under a binding `max_work` budget are representation-dependent in how much they discover. Bounded dependents retain the first `max_results` by canonical address from all candidates discovered within `max_work`, making non-work-bound truncation deterministic across authorities. `formualizer-eval` exposes serialization behind its new non-default `serde` feature; stamps and request option structs deserialize as well as serialize. Ordinary dependents now leave `Dependent::via` empty, reserving it for spill-anchor queries, and `SnapshotOptions::include_values` uses the same plural spelling as the other options. The `formualizer` facade reexports the inspection DTOs as types-only until workbook and binding integration lands; call the engine methods through `formualizer-eval` for now.
- Added binding-neutral `CellAddress` and open-ended `RangeArea` types to `formualizer-common`, with checked in-grid 1-based construction, finite `RangeAddress` conversions, serde support, and total canonical quoted-sheet A1 display for cells, including `#REF!` sentinels for unchecked zero coordinates and unbounded bijective base-26 rendering beyond XFD. `TryFrom<RangeAddress> for CellAddress` now consistently reports `SheetAddressError`.
- Tables can be defined at runtime, without a serialise-and-reload round trip: `Workbook::define_table` (Rust), `Workbook.addTable` (WASM) and `Workbook.add_table` (Python), plus `tables()` / `getTables()` to list them. Tables are metadata over cells that already exist, so populate the region first; structured references resolve immediately afterwards and edits inside the region propagate. Definitions are validated up front -- unknown sheet, 1-based range violations, an inverted range, a header row with no data rows, and a header count that does not match the range width are all rejected by name rather than silently producing a table whose columns read outside its own range. The WASM binding rejects unknown keys instead of ignoring them and ships `TableDefinition`/`TableMetadata` TypeScript interfaces. (#212)
- Documented the JSON workbook format in `docs/json-workbook-format.md`, including the previously undocumented `tables` entry, the adjacently tagged cell-value shape, and the trap that a `tables` key outside a sheet is silently ignored. The worked example and the documented defaults are covered by tests. (#212)
- Added canonical checked Excel 1900/1904 date-serial conversion APIs to `formualizer-common`, including separate display semantics for serials 0 and 60 and source-compatible Excel-1900 wrappers for the existing common API.
- Added C5 revision-bound compatibility and typed target recalculation plans with deterministic `PlanStale` reasons, cross-engine rejection, value-edit reuse, and shared run-local C4 execution. SheetPort now builds compact symbolic target requests for cells, ranges, names, bounded layouts, and the supported full-v0 native-table output subset; one-shot and batch execution use the same target-plan path with explicit stale policy, option restoration, and baseline output restoration. Layout scan limits count data rows after the header, and `until_marker` retains its prior blank-row termination behavior.
- Completed C4 unified mixed target evaluation. Cell, range, cancellable, until, full, and delta paths now share typed target preparation and one request ledger across legacy vertices, FormulaPlane spans, symbols, spill anchors, and proven value-only cells. Accounted precedent adjacency and exact cache-skip builders preserve demanded closure locality without demotion; event-scoped dirty subleases acknowledge only completely flushed consumer closures; mixed SCCs retain exact demotion and existing cycle semantics; volatile and dynamic references use one epoch plus bounded runtime replanning and monotone workbook widening. Added versioned `TargetEvalDelta` run/region records for legacy, span, and spill writes while preserving unlimited-by-default `EvalDelta` compatibility and explicit caller-limited typed expansion overflow.
- Completed C3 deferred FormulaPlane source-unit preparation. Target discovery selects and consumes an intersecting deferred source package atomically, never splits residual replay ownership, preserves source order and exact replay/failure restoration, and publishes legacy graph work plus checked FormulaPlane authority in one transaction. Off replays the selected package to the legacy graph, Shadow prepares FormulaPlane placements but keeps legacy graph authority, and authoritative experimental mode commits supported placements directly while replaying exact fallbacks; unrelated packages remain staged.
- Completed C2 transactional target preparation for Off and Shadow modes. Typed targets use bounded sheet indexes, immutable function-planning snapshots, exact/Sheets/Workbook widening, prepared addition or replacement publication, scoped graph-source scratch, structured stale reasons, and common exact graph admission across direct, bulk, logged/replay, staged, demotion, fragmented, compressed-fallback, and generic graph mutation seams. C3 extends the same transaction to deferred FormulaPlane source packages.
- Added C1b exact non-materializing request topology for FormulaPlane mixed-cache skips. Candidate, edge, and retained-byte overflow now retains spans and selects paged/indexed, bounded in-memory, explicit native delete-on-drop scratch, or work-accounted no-disk repeated-pass construction; cache compilation publishes only complete topology or an explicit skip. Retained mixed-cache and topology/schedule-discovery scratch budgets are now active with typed exhaustion, strategy/pass/cap telemetry, skip streaks, and operator guidance; C2 activates graph admission and graph-source scratch.
- Added a reproducible C1-exit structural and cold-process gate at `docs/architecture/evaluation-c1-exit-gate.md`.
- Added the C1a evaluation resource contract with one all-unset-by-default `EvaluationBudgets` configuration, optional envelope-to-budget derivation, field-level legacy mapping diagnostics, checked request ledgers, common-mode work/deadline checkpoints, and typed resource exhaustion details. Explicit budget fields win only their conflicting legacy mappings; retained/scratch/cache settings are observational, and graph/materialization admission remains declarative until C2's single composed transaction. Recommended named constructors/default sets are deferred until calibration and will not be enums or modes.
- Added observational evaluation-resource telemetry with monotonic request IDs, typed cap reasons, FormulaPlane topology/cache/materialization/dirty-lease counters, staged preparation and phase timings, replay-spool storage counters, and cold-process load-envelope JSON reporting. Defaults, fallback strategies, errors, and evaluation behavior are unchanged.
- Added Calamine-backed in-memory XLSX loading to the native Python binding and made it the default for `Workbook.from_bytes` and `load_workbook_bytes`; Pyodide retains its Umya fallback.
- Added backend-neutral source-family ingest with anchor-once FormulaPlane authority for proven complete domains. Calamine supplies bounded XLSX evidence and exact replay for eager and deferred loading, with structural-edit, cycle-demotion, and source-family telemetry support.
- Added registry-owned function semantic contracts so safe current and future ordinary functions can use FormulaPlane authority without a secondary supported-name list, while exceptional and untrusted functions continue to replay conservatively.
- Added bounded fragmented shared-formula evidence, exact coordinate-disposition replay, one-analysis Shadow preparation, and typed ordinary-exception ownership as the replay-only foundation for transactional fragmented authority.
- Added graph-owned FormulaPlane dirty authority with generation-leased region and exact-span work, unified sparse legacy dirty tracking, explicit global-invalidation telemetry, and retry-safe prefix acknowledgement.
- Added exact span-region structural dirty events so row and column shifts schedule only moved or cleared placement intervals while preserving post-lease retry identity.

### Improved

- Consolidated the engine's graph, ingest, and planning AST dependency walks behind one crate-private semantic reference collector without changing their independent policies or behavior.
- Consolidated whole-axis and partially open used-extent resolution behind one internal policy-driven resolver while preserving the distinct runtime, virtual-dependency, graph, and semantic policies.
- Narrowed the published eval API to stable table metadata, reference-adjustment conveniences, builtin loading/date compatibility helpers, and opaque Formula Plane descriptors; test-only helpers now require the non-default `test-support` feature. (#259)
- Upgraded Calamine-backed XLSX loading to Calamine 0.36 and a single-pass value/formula metadata stream, preserving formula-only worksheet dimensions, cached-value semantics, load limits, shared-formula relocation, and malformed-family fallback.

### Testing / internal

- Added a fixed-seed AST-to-edge parity harness covering structural edits, compressed ranges, symbol vertices, dirty propagation, and mutation-tested edge-maintenance failures.
- Pinned a fourth AST-to-edge finding, `AST_EDGE_INSERT_SHIFTS_NAME_VERTEX_ONTO_GRID`: a default-sheet row or column insert shifts a workbook-name vertex off its `Sheet1!$A$1` home onto an addressable cell, so references resolved afterwards bind to the name vertex instead of the cell. The campaign carve-out for default-sheet inserts is narrowed to that shape, restoring formula and value overwrite coverage on the default sheet.

### Fixed

- `Engine::get_cell` now reconstructs placement-specific literals for parameterized authoritative FormulaPlane families instead of returning the anchor placement's formula text for every member.
- Whole-surface ranges whose cell count overflows `u32` are now always kept as compressed range dependencies instead of panicking or attempting expansion.
- Lookup wildcards now let `*` consume zero or more characters instead of at most one, including multi-star backtracking, `?` adjacency, `~` escapes, case-insensitive Unicode text, and exact-mode VLOOKUP/HLOOKUP/MATCH plus wildcard-mode XLOOKUP/XMATCH. (#284)
- `NPV` now accepts up to 254 scalar, reference, and array cash-flow arguments in argument order. Text, blank, and logical cells in references are ignored without consuming periods, direct text and computed-array text return `#VALUE!`, omitted slots count as zero, errors propagate, and `rate=-1` returns `#NUM!`. (#293)
- Arithmetic operators now coerce supported en-US date, time, and datetime text operands to serial numbers using the workbook's 1900 or 1904 date system. Two-digit years in slash and English month-name forms use the Excel 29/30 window, ISO dates require a four-digit year, slash dates use month/day/year ordering, and `T` is restricted to ISO datetimes; aggregate, comparison, criteria, `N`, and concatenation text semantics remain unchanged. (#289)
- `DATEVALUE` and `TIMEVALUE` now use the shared deterministic temporal parsers: two-digit date years use the Excel 29/30 window, surrounding whitespace is accepted, interior slash-date whitespace is rejected, and whitespace around time separators is accepted. `DATEVALUE` retains its pre-existing unambiguous day/month/year and year/month/day slash fallbacks for compatibility. (#289)
- Date, datetime, time, and duration literals used by `*`, `/`, `^`, unary minus, or `%` now convert under the workbook's selected date system instead of implicitly using the Excel-1900 system. (#289)
- Database functions now distinguish explicit empty text from genuinely blank field cells: `DCOUNTA` counts the former, while `DGET` ignores the latter, matching LibreOffice and Excel. (#281)
- Formula cells whose final result passes through a truly blank cell now publish numeric `0`, matching Excel and LibreOffice, while direct blank-cell inspection and range semantics remain unchanged. Blank elements in spilled results are likewise published as zero; JSON persistence and Python/WASM value surfaces now expose these computed results as `0` instead of empty/`None`/`null`. (#279)
- Explicitly omitted function arguments now retain their syntax through parsing and canonical rendering, coerce as Excel empty arguments (`0`, `FALSE`, or empty text by context), and count as numeric zero in aggregates without changing absent optional defaults or blank-reference behavior. (#277)
- `TEXT` with an empty format string (explicit `""` or an omitted second argument) now returns empty text, matching Excel and LibreOffice; it previously rendered the value as if unformatted. (#277)
- Restored the released `formualizer_eval::builtins::datetime` conversion helpers and sparse-sheet constructor compatibility paths, including explicit 1904 date-system handling. The eval decode wrappers retain released 0.7.1 component-clamping and negative-fraction behavior; as an intentional safety deviation, infinities and chrono date/duration overflow now return typed `#NUM!` instead of panicking. (#259)

- CFFI targeted cell evaluation now reports both the targeted graph-preparation error and the distinct full-graph fallback error when both preparation attempts fail.
- CFFI canonical formula rendering now honors the selected Excel or OpenFormula dialect while retaining canonical Excel output and existing input/output contracts.
- CFFI status errors now use canonical JSON string escaping, preserving valid round-trippable messages for control characters and other special text.
- CFFI cell and rectangular block entry points now reject zero, out-of-grid, and overflowing Excel coordinates with a typed status before touching workbook state, preventing packed-coordinate aborts.
- CFFI `RangeAddress` JSON and CBOR boundaries now reject zero, inverted, and out-of-grid ranges before formatting or workbook reads, preventing malformed-bound underflow and out-of-grid materialization.
- Python `Workbook.undo()` and `redo()` now invalidate the compatibility cell cache before replay, so `Workbook.get_value()` and existing `Sheet` handles immediately reflect authoritative values after successful, failed, or no-op replay without introducing a cache-lock panic.
- Authoritative FormulaPlane fallback no longer reports a false `#CIRC!` when a statically indexed compressed range contains the formula cell but `INDEX` selects a different cell. Whole-row, whole-column, bounded, omitted-column, zero, negative, and genuine self-selection cases now follow the same reference semantics in Off and authoritative modes.
- Deferred malformed-formula retries now publish one parse diagnostic per successful ingest event instead of duplicating a source record during authoritative replay; a later distinct ingest of the same malformed source still emits its own diagnostic.
- Compatibility-widened target preparation now performs the same final graph, authority, staged, symbol, provider, and relevant function-semantic revision validation as exact preparation before publishing. Provider changes and injected final-validation failures remain atomic in Off, Shadow, and authoritative modes.
- Prepared `sheetport-spec` 0.3.1 as a validator-only patch: layout `header_row` now rejects 0 and values above Excel's 1,048,576-row limit. The manifest protocol and canonical schema remain fio 0.3.0, while product dependency requirements adopt a 0.3.1 floor so packaged behavior matches the path source tested in the workspace. (#258)
- Authoritative FormulaPlane families are no longer replayed to the legacy graph when an unrelated function is registered between planning and commit. Semantic validation now scopes registry changes to the functions used by each prepared family while retaining conservative fallback for affected functions and truncated change history. (#241)
- Range-consuming builtins accept a scalar as a 1x1 array, matching Excel. `=TRANSPOSE(2)`, `=SORT(2)`, `=UNIQUE(2)`, `=TAKE(2,1)`, `=DROP(2,0)`, `=FILTER(2,1)`, XLOOKUP, XMATCH, SORTBY, GROUPBY, PIVOTBY, CHOOSEROWS and CHOOSECOLS previously returned `#REF!`. An error argument now also keeps its own error rather than being masked, so `=TRANSPOSE(NA())` is `#N/A` instead of `#REF!`. The promotion is opt-in through the new `ArgumentHandle::range_view_or_scalar`, not a change to `range_view` itself, because several builtins use a resolution failure as type dispatch: statistical functions coerce a direct scalar (`=MEDIAN(TRUE)` is `1`) while skipping a range cell of the same type, and a D-function's scalar criteria argument is an error rather than an empty criteria block that matches every row. (#224)
- Layout selectors are no longer capped by a declared row limit. `LayoutDescriptor.max_scan_rows` bounded both the scan and the preparation envelope, which meant a contiguous table longer than the limit failed with `LayoutExhausted` -- at the 100,000-row default, a 150,000-row table was unresolvable -- while a short table on a large sheet still declared a 100,000-row envelope and evaluated rows that were not part of its output. Both bounds are now derived from the sheet's used range via `sheet_dimensions()`, which is a property of the workbook and so stays deterministic for a given input. Measured cost is unchanged: preparation tracks populated cells, not envelope extent, and is flat (~9ms) across used ranges from 200 to 1,000,000 rows. `max_scan_rows` is removed from the manifest and the `fio-0.3` schema, which returns that schema to its released shape; manifests that set it are rejected as unknown fields, and manifests that omit it are unaffected. `SheetPortError::LayoutExhausted` remains as a defensive guard for stores that cannot report dimensions.
- Unified engine cancellation onto a single source. Cancellation previously arrived through two independent channels: `PrepareTargetsOptions::cancel` drove the target-preparation checkpoints while a separate `cancel_flag` argument drove evaluation, so a caller that supplied only the evaluation flag -- which is what `evaluate_targets_cancellable` did -- got no cancellation at any preparation checkpoint, the phase that dominates on large workbooks. There is now one `CancelToken` carried on `TargetEvalOptions` (renamed from `PrepareTargetsOptions`, which remains as a deprecated alias), hoisted onto the engine for the duration of a call and read by both phases. `CancelToken` replaces the raw `Arc<AtomicBool>` in engine, workbook and SheetPort entry points, hiding the representation so richer cancellation can be added without a break; use `CancelToken::from_flag` to adopt a flag you already own. (#229)
- Reduced the pre-0.8.0 public surface further: telemetry, resource-reason and ledger-error enums are now `#[non_exhaustive]` so new variants are not breaking changes, and the redundant `evaluate_targets_cancellable` / `evaluate_recalc_plan_cancellable` wrappers were removed in favour of the `..._with_options` and `..._with_controls` forms they were strict subsets of. Caller-supplied configuration enums such as `DiskScratchPolicy` remain exhaustive on purpose. (#229)
- Narrowed public API that was exposed only for tests and benchmarks before it could be frozen by a release: the engine's `ResourceLedger` accounting mechanism is now crate-internal (its budget, snapshot and error types remain public), `set_before_target_preparation_commit_hook` is crate-internal, and the cross-crate test seam `set_before_prepared_span_commit_hook` plus SheetPort's `workbook_for_benchmark` are marked `#[doc(hidden)]`.
- Date functions now follow the workbook's 1900 or 1904 date system instead of assuming 1900. `DATEVALUE`, `EDATE`, `EOMONTH`, `YEAR`/`MONTH`/`DAY`, `HOUR`/`MINUTE`/`SECOND`, `DAYS`, `DAYS360`, `DATEDIF`, `YEARFRAC`, `WEEKDAY`, `WEEKNUM`, `ISOWEEKNUM`, `WORKDAY`, `NETWORKDAYS`, and the bond day-count functions previously decoded every serial through a fixed Excel-1900 mapping, so a 1904 workbook stored dates correctly and then computed answers four years and a day off -- `YEAR(A1)` disagreed with `TEXT(A1,"yyyy")` on the same cell. Date-bearing literals passed to these functions were affected by the same fixed mapping and now resolve through the workbook's system as well. (#225)
- Planning snapshot capture is now validated against the functions a request actually named instead of the global registry epoch. Registering any function previously invalidated concurrent captures, which surfaced as spurious `RegistryChangedDuringCapture` results and, under authoritative FormulaPlane mode, as family fallbacks that misreported an unrelated registration as a provider revision change. Capture stays conservative when the bounded semantic change log has been truncated. (#223)
- Date and datetime values now retain the workbook's 1900 or 1904 date system through Arrow storage, sparse overlays, and FormulaPlane writes instead of decoding through an implicit 1900-only path.
- Dynamic-array builtins (`FILTER`, `SORT`, `SORTBY`, `UNIQUE`, `TRANSPOSE`, `TAKE`, `DROP`, `XLOOKUP`, `XMATCH`, `GROUPBY`, `PIVOTBY`) now accept computed array arguments such as `FILTER(A1:A3,B1:B3="x")`, `SORT(SEQUENCE(3))`, and `TRANSPOSE({1,2})` instead of rejecting them with `#REF!`. Their data arguments no longer claim reference semantics, and `range_view` resolves through the same cached value-or-reference path, so references keep their lazy views, volatile expressions are still evaluated once, and genuine reference failures are preserved. (#216, #218)
- Aggregate and range-consuming math functions now consume computed arrays through one cached value-or-reference path, preserving conditional reference fallback, exact errors, cancellation, and single evaluation of volatile or custom expressions. (#211)
- `TEXT` date formatting now follows the workbook's 1900 or 1904 date system, preserves Excel's display-only serial 60, rejects invalid serials safely, and carries rounded times across day boundaries without corrupting near-midnight datetimes. (#210)
- `CONCAT` and `TEXTJOIN` now expand range and computed-array arguments in row-major order with exact blank/error handling and Excel's 32,767-character limit, while legacy `CONCATENATE` retains scalar top-left behavior. (#209)
- Formula tokenization now accepts TAB, CR, LF, and CRLF as lexical whitespace in both tokenizer frontends while preserving raw source spans. Only an ASCII space can spell the range-intersection operator, whose semantic token/AST value is canonicalized to `" "` even when its source run also contains line breaks or tabs.
- Structural row and column deletes now rewrite invalidated reference leaves to ordinary `#REF!` error literals instead of magic `#REF` sheet sentinels. This preserves lazy `IF`/`IFERROR` semantics, dependency rewiring, formula display/reparse, undo/redo, whole-axis adjustment, cross-sheet locality, and legitimate worksheets named `#REF` across legacy and FormulaPlane structural paths.
- Fixed deferred `evaluate_cells_with_delta` requests missing transitive formula precedents staged on non-target sheets.
- Fixed experimental FormulaPlane capacity fallbacks evaluating legacy readers before required span results were available. Unsafe requests now transactionally demote exactly their scheduled spans, retain pending dirty regions across failed attempts, and fail closed behind a finite materialization limit.

### Security and hardening

- Added a credential-free release preflight that packages each Rust release track through a temporary local registry in publish order, verifies downstream archives against the exact prospective upstream bytes, and rejects source drift when a package version already exists on crates.io. Clean-checkout, symlink, archive-member, checksum, exclusive-lock, and exact isolated-tool guards keep the pre-tag check transactional; tag workflows repeat it before any publish job receives a registry token. (#257, #258)
- Upgraded PyO3 and NumPy bindings to 0.29.0, resolving the PyO3 out-of-bounds iterator and missing closure `Sync` advisories. Upgraded `pyo3-stub-gen` to 0.23.0, made existing clone-based Python extraction explicit, and aligned generated stubs with the private maturin extension-module path while preserving the public `formualizer` package API.

### Performance

- Experimental authoritative FormulaPlane evaluation now contracts proven span-disconnected legacy islands into the compressed legacy scheduler while retaining span-connected legacy producers in the mixed cycle detector. Dynamic references, names, spills, structural-summary uncertainty, and boundary-discovery overflow fail closed to the global mixed planner. (#251)
- Mixed FormulaPlane topology overflow now retains the bounded, accounted prefix and its indexes instead of discarding successful compile work. Paged schedule discovery reuses complete cached sources and derives only the uncovered tail exactly, so dense growing-range workbooks avoid rebuilding the same overflowed topology on every recalculation.
- Experimental authoritative FormulaPlane evaluation now uses the existing consumer-read interval index when exact schedule construction falls back after topology-cache overflow, avoiding full-table scans per dirty formula during the first evaluation of bulk-loaded workbooks. (#240)
- Experimental authoritative FormulaPlane evaluation now caches accounted consumer and precedent topology across warm and value-only evaluations. Exact graph, authority, semantic, provider, and dynamic-reference revisions invalidate or bypass stale cache generations; candidate, edge, and retained-byte cache overflow selects exact paged/run/native/repeated-pass request topology without span demotion, while span-free and warm no-dirty requests retain topology-free sparse paths.
- Proven complete source-formula families now parse and analyze one anchor and avoid per-descendant strings, ASTs, staging entries, and graph vertices. In same-machine release probes, a clean 100k-family load improved from 997 ms and 313 MiB RSS under forced replay to 129 ms and 26 MiB RSS; a 1M-family load completed in 2.2 s at 167 MiB RSS instead of 13.1 s at 3.0 GiB.

## [0.7.1] - 2026-07-02

### Fixed

- INDEX and OFFSET now clamp unbounded whole-column/whole-row range arguments (`B:B`, `2:2`, `Data!$A:$C`) to the sheet's used region instead of returning `#REF!`, restoring the common `INDEX(range, MATCH(...), MATCH(...))` lookup pattern. (#162, #163)
- INDEX supports `row_num`/`column_num` of 0 to return the entire column or row, matching Excel, in both the reference and array-constant paths. (#156)
- FIND and SEARCH index by character rather than byte, fixing incorrect positions and a panic on multi-byte UTF-8 text (e.g. `SEARCH("?z","éz")`). (#153)
- TEXT returns non-numeric text unchanged instead of `#VALUE!`, matching Excel; locale-ambiguous numeric-looking strings such as `"1.234,56"` still error. (#155)
- SUMIFS/COUNTIFS/SUMIF `<>text` criteria now match blank cells, matching Excel, with whole-column and edge-case coverage. (#160, #161)
- INDIRECT resolves defined names and tables when `a1_style` is FALSE. (#154)

### Performance

- Release builds (crates, Python wheels, npm/WASM packages) now compile with fat LTO and `codegen-units = 1` for smaller, faster artifacts. (#19, #20)

## [0.7.0] - 2026-06-12

### Breaking changes

- Added the `Iterate` variant to the public `CyclePolicy` enum; downstream code matching `CyclePolicy` exhaustively must add an arm. (#130)

### Added

- Added Excel-style iterative calculation: `CyclePolicy::Iterate` evaluates intentional circular references with configurable max-iteration and convergence-threshold settings, built on runtime SCC cycle detection via live-edge iteration so only genuinely cyclic cells iterate and short-circuited branches never create false cycles. (#118, #119, #130)
- Added XLSX `calcPr` round-trip so workbooks authored with iterative calculation enabled in Excel load and save with the same cycle configuration, plus Python and WASM/JS cycle-configuration surfaces. (#131)
- Added WASM cycle configuration on the plain `new Workbook(options)` constructor and a `lastCycleTelemetry()` accessor exposing iteration, convergence, and cycle-outcome telemetry for the most recent evaluation. (#138)
- Added FormulaPlane named-range support: formulas referencing defined names with concrete cell or range definitions now canonicalize, fingerprint, and evaluate as spans; names resolve per cell at projection time with the same scope/shadowing semantics as legacy evaluation, and define/update/delete of a name invalidates affected spans. (#147)
- Added FormulaPlane mixed-anchor range support so tail reads (e.g. `$A2:$A$100`) and running totals (e.g. `$B$2:$B2`) evaluate as spans with placement-precise dirty projection. (#145)
- Added MIT and Apache-2.0 license files to the repository.

### Improved

- Improved cycle evaluation infrastructure with condensation-ordered schedule units, per-SCC cycle outcomes, and a live-edge collector with lazy `SHORT_CIRCUIT` dispatch. (#116, #117, #118)
- Excluded FormulaPlane span members from static cycle detection so span-covered families do not produce spurious cycle verdicts. (#121)

### Performance

- Batched cell edits now run one multi-source dirty propagation per bulk operation instead of one per cell, making large `write_range`/`set_values` calls up to ~270x faster (15.9 s to 59 ms for a 20k-cell batch with changelog off). (#139)
- Changelog old-state capture is recorded directly at edit time instead of patched by an O(N²) reverse scan, reducing a 20k-cell batch with changelog on from 506 ms to 112 ms (combined with #139, ~144x end to end). (#140)
- Hot-path improvements from profiling: iterative Tarjan SCC (no recursion-depth limits), fixed exponentially repeated dispatch on deeply nested expressions, multi-source dirty marking, and aggregate infinity sanitization. (#136)
- Amortized CSR edge rebuilds across per-cell formula edits instead of rebuilding per edit. (#127)
- Recorded per-cell staged-formula deltas in the changelog instead of whole-sheet snapshots. (#128)
- Stored schedule units as indices instead of cloned layers. (#117)
- `IFERROR`/`IFNA` now short-circuit (the fallback branch is not evaluated when the value is clean), `SEQUENCE`/`RANDARRAY` reject array shapes beyond Excel grid limits before allocating, and order-statistic functions (`LARGE`, `SMALL`, `MEDIAN`, `PERCENTILE.*`, `QUARTILE.*`) use quickselect instead of full sorts (~12x on large ranges). (#141)
- Fixed a FormulaPlane mixed-mode interaction (degenerate rectangle routing and a repeated demote spin) that made authoritative evaluation slower than Off on mixed workbooks; the mixed corpus improved from 996 ms to 26 ms, faster than Off. (#143)
- Linearized the FormulaPlane reject path with O(1) candidate mapping on family rejection, reducing the ingest penalty of a 50k-cell dependent chain from 863 ms to 112 ms. (#146)

### Fixed

- Fixed unqualified references in cross-sheet formula contexts leaking to the default sheet. (#110, #114)
- Fixed spill projections and region locks not being torn down when a cycle stamps `#CIRC!`. (#115)
- Fixed whole-axis and stripe self-inclusion not being detected as circular references. (#129)
- Fixed `CycleTelemetry` not being populated on the workbook/Arrow evaluate path. (#124)
- Fixed two iterative-calculation edge-case bugs found by corpus testing, and hardened the pre-ship surface with per-cycle clock snapshots, Python telemetry, and persistence pins. (#134, #135)
- Fixed a wasm32 panic from clock access during evaluation under the JS runtime. (#138)
- Fixed the Umya XLSX loader registering defined names after eager formula ingest, which prevented named formulas from resolving at ingest time. (#147)

### Tooling and quality

- Added a property-test oracle evaluating random guarded workbooks against a reference lazy interpreter. (#122)
- Added standing SCC cost-model probes (phantom pairs, iterate workloads) and an iterative-calculation edge-case corpus. (#123, #132, #135)
- Added the FormulaPlane span-coverage corpus, `probe-fp-coverage`, and generator-driven pinning tests as the standing coverage measurement for fingerprint expansions. (#142)
- Added the adaptive formula partition architecture document describing the unified evaluation end state. (#148)
- Added cycle detection and iterative calculation guides, reference pages, and interactive sandboxes to the docs site. (#137)

## [0.6.0] - 2026-06-03

### Breaking changes

- Consolidated parser implementations by removing the legacy token-vector parser and making the source-span parser the public `Parser`; consumers relying on legacy parser internals should update to the canonical parser APIs. (#104)

### Added

- Added experimental opt-in FormulaPlane span evaluation for large copied-formula families. The default workbook path remains the stable dependency graph; span evaluation must be enabled explicitly through Rust, Python, WASM/JS, or C FFI configuration.
- Added sparse initial ingest paths for JSON, Umya, and Calamine loaders to avoid materializing formatting-only worksheet extent as populated cells.
- Added publishable Calamine-backed XLSX loading improvements that preserve sparse-friendly engine ingest while remaining compatible with the crates.io Calamine API.
- Added benchmark corpus tooling and structural invariants for Off/Auth parity, backend comparison, and FormulaPlane promotion metrics.
- Added idiomatic parser APIs including `Parser::new`, builder-based construction, `TokenStream` parsing, `FromStr`, and `TryFrom` conversions for `Parser` and `ASTNode`. (#104)
- Added 28 worksheet functions across engineering, info/reference, lookup/array-shape, and text categories, including Bessel functions, `FORMULATEXT`, `SHEET`, `SHEETS`, `ISREF`, `TOCOL`, `TOROW`, and byte-oriented text functions. (#101)

### Improved

- Improved FormulaPlane promotion and evaluation for arithmetic, lookup, criteria aggregate, whole-axis, cross-sheet, and affine literal formula families.
- Improved structural edit handling for promoted spans, including row/column insert/delete shifting, bounded dirty projection, and conservative demotion when required.
- Reduced FormulaPlane memory usage for integer-like affine literal families by encoding literal bindings compactly instead of retaining one dictionary entry per placement.
- Kept FormulaPlane structural demotion linear by pre-creating direct-dependency placeholder vertices before batched edge insertion and by clearing computed overlays by range instead of one cell at a time.
- Optimized holiday handling in `NETWORKDAYS`, `WORKDAY`, and their `.INTL` variants by deduplicating holidays once and using binary search during date loops. (#102)
- Aligned direct XLSX helper dependencies with the newer Calamine/`zip` stack where possible.

### Fixed

- Preserved default stable semantics by keeping FormulaPlane/span evaluation disabled unless explicitly requested.
- Preserved Off/Auth parity across the validated benchmark corpus while falling back to the legacy graph for unsupported span shapes.
- Fixed parser handling for leading empty function arguments such as `=FOO(,A1:C3)`, preserving the intended empty-argument arity. (#103, #104)
- Hardened FormulaPlane sheet lifecycle operations so add/remove/duplicate/rename operations preserve unrelated spans, demote only affected spans, reject unbounded references to unknown sheets without creating phantom sheets, and avoid region-index panics or iterator overflow. (#105)
- Fixed deferred graph-building evaluation so `evaluate_cell` and `evaluate_cells` drain all staged sheets before demand evaluation, preventing cross-sheet references to staged formula cells from resolving as `None`. (#106)
- Fixed date functions to coerce `Date` and `DateTime` cells through the common lenient numeric path, and corrected `EDATE`/`EOMONTH` negative-month year-boundary handling. (#107)
- Fixed named-range incremental evaluation by walking through `Named`/`Range` pass-through vertices in demand subgraphs and preserving named-range edges through CSR rebuilds. (#108)

### Security and hardening

- Updated lockfiles to pick up patched `openssl`, `thin-vec`, and `tmp` versions, clearing high-severity Dependabot alerts in Rust and benchmark harness dependencies.

### Known limitations

- FormulaPlane span evaluation remains experimental and opt-in in this release.
- Internal dependency chains such as running balances and cumulative schedules remain on the legacy dependency graph.
- Array-literal formula families are not span-promoted.
- Calamine-backed structured table metadata is still incomplete for some table-reference workloads; Umya remains the fuller XLSX compatibility path for those cases.
- Calamine formula-record streaming is deferred until the upstream API is available in a crates.io release.

## [0.5.9] - 2026-05-18

### Fixed

- Treated unary `+` as a pass-through (identity) operator to match Excel/LibreOffice semantics. Previously, `=+A1` returned `#VALUE!` when `A1` held a non-numeric string such as `"2014F"`; the leading-`=+` idiom is common in finance models carried over from Lotus 1-2-3 and now preserves text, booleans, and other non-numeric operand types. Unary `-` and `%` retain their numeric-coercion semantics. (#100)
- Preserved computed-overlay accounting when edits remove previously computed values, preventing stale overlay memory estimates and keeping later recalc flushes consistent. (#95)

### Performance

- Improved computed formula overlay flushing by buffering formula-result writes and coalescing them into sparse, dense, or run-length overlay fragments instead of emitting every result as an individual point write; narrow layers now use the direct point-write path so deep chains do not pay coalescing overhead when there is nothing to coalesce. In local `v0.5.8` → 0.5.9-candidate A/B runs with a 20 GiB process memory cap, `headline_100k_single_edit` incremental recalc improved from 22.01 ms to 6.89 ms (3.19x), `agg_countifs_multi_criteria_100k` incremental recalc improved from 9.80 ms to 8.35 ms (1.17x), and a 50k-row finance repeated-edit probe improved total recalc from 223.83 ms to 170.75 ms (1.31x) with flat peak RSS. The adversarial `chain_100k` watchlist scenario is much closer to baseline after the narrow-layer fast path (57.58 ms to 63.23 ms, 0.91x). (#95)
- Added finance-shaped recalc probes and computed-overlay observability coverage for dense, sparse, and run-length formula-result flush patterns.

### Changed

- Bumped Arrow dependencies from the 56.x series to `58.2.0` and Wasmtime from `42.0.2` to `43.0.2`. (#95, #97)
- Bumped the docs site to Next.js `16.2.6` to pick up current security fixes.

### Tooling and quality

- Hardened the WASM CI path with explicit portable-wasm and wasm-js profile checks, artifact import validation, and Node.js 24 for npm release builds.
- Refreshed Python development dependencies, including `pytest` `9.0.3`.

## [0.5.8] - 2026-04-27

### Breaking changes

- Bumped the parser SDK track to `2.0.0` because parser AST enums now expose additional variants for new Excel syntax, including LAMBDA immediate-invocation calls and 3D sheet references. Consumers that exhaustively match parser AST enums may need to handle the new cases.

### Added

- Added parser support for Excel reference operators, including `:` range composition and space intersection, with precedence coverage and pretty-printer round-trips. (#69)
- Added parser support for 3D sheet-range references such as `Sheet1:Sheet3!A1` and `Sheet1:Sheet3!A1:B2`. (#70)
- Added parser support for dynamic-array spill postfix references such as `A1#`. (#71)
- Added parser support for real structured/table reference parsing, including special items, column ranges, escapes, Unicode column names, and display round-trips. (#73)
- Added parser support for LAMBDA immediate invocation syntax such as `LAMBDA(x, x + 1)(2)`. (#68)
- Added a differential harness that compares the classic token parser and canonical span parser and documents remaining parser-front-end divergence. (#77)

### Fixed

- Accepted lowercase and mixed-case boolean literals such as `true` and `fAlSe` without misclassifying longer named ranges. (#72)
- Tightened scientific-notation tokenization so incomplete exponent forms no longer consume following operators or references. (#78)
- Preserved pending `A1:` prefixes before double-quoted strings instead of silently discarding them. (#79)
- Preserved error kind for sheet-qualified error literals and accepted lowercase sheet-qualified error literals. (#74)
- Recognized modern Excel `#SPILL!` and `#CALC!` error literals. (#75)
- Prevented R1C1-shaped inputs from being misclassified as structured table references while preserving valid A1 references such as `R1`. (#76)

### Tooling and quality

- Excluded Pyodide/Emscripten wheels from PyPI uploads while continuing to build and smoke-test them in release workflows.

## [0.5.7] - 2026-04-26

### Fixed

- Fixed unary minus precedence to bind tighter than exponentiation, matching Excel semantics (`=-2^2` now evaluates to `4` instead of `-4`). (#65)

### Performance

- Fixed O(N²) bulk-ingest scaling for row-major formulas by introducing `CoordBuildHasher` for packed coordinate keys and applying it to the hot dependency-graph and spill-commit maps. (#67)

## [0.5.6] - 2026-04-14

### Fixed

- Raised the default workbook logical-cell ingest budget from `8_000_000` to `128_000_000`, allowing much larger dense workbooks to load through the existing `load_workbook(...)`, `Workbook.load_path(...)`, and `recalculate_file(...)` paths while keeping row, column, and sparse-sheet guardrails in place. (#57)

## [0.5.5] - 2026-04-13

### Security and hardening

- Hardened native Wasmtime-backed plugins by enforcing fuel and memory budgets, revoking cached modules on unregister, capping guest ABI payload sizing, and bumping `wasmtime` to `42.0.2` to clear the current security advisories. (#42, #44, #51)
- Added workbook ingest guardrails for oversized logical sheets and extreme sparse-sheet ratios across JSON, Calamine, and Umya loaders. (#47)
- Hardened workbook coordinate validation across Python and wasm bindings so zero-based or non-positive coordinates are rejected consistently. (#45)

### Fixed

- Fixed `SheetPort` evaluation overrides leaking after invalid deterministic-mode requests and made staged input writes atomic across multi-port and range updates. (#43, #46)
- Restored whole/open-ended range dependency scheduling for far-formula rows and dynamic `INDIRECT` consumers, improving recalculation correctness for compressed and open-ended ranges. (#48)
- Fixed `INDEX` over single-row references so two-argument calls like `INDEX(A1:C1, 2)` resolve horizontally and match Excel/Python SDK expectations. (#50)

### Tooling and quality

- Bumped `next` in the docs site to `16.2.3` to resolve the remaining product-track Dependabot alert. (#52)

## [0.5.4] - 2026-04-06

### Fixed

- Fixed UTF-8-safe parsing for structured table specifiers so non-ASCII structured references no longer panic on invalid byte boundaries. (#40)
- Fixed Unicode case-insensitive matching for structured table names and headers, named ranges, database field/header matching, and exact/wildcard lookup text matching across parser, evaluator, and workbook integration paths. (#40)
- Fixed `SUMIFS` and related structured-table evaluation regressions for Unicode headers and criteria values, with new regression coverage across parser, engine, Arrow-backed evaluation, and workbook loader tests. (#40)

### Performance

- Improved text-heavy `MATCH`/`XMATCH`/`XLOOKUP` exact and wildcard scans by reusing cached lowered Arrow text lanes for view-backed searches and prepared text matchers for vector/reverse scan paths. In evaluator smoke benchmarks, this reduced lookup scan times by about `1.85x` for exact Arrow-view matches, `1.20x` for Arrow-view wildcards, `1.73x` for exact vector scans, and `3.05x` for vector wildcard scans.

## [0.5.3] - 2026-04-01

### Added

- Added explicit dual-runtime WebAssembly profiles: `portable-wasm` for raw/wasmtime-safe guests and `wasm-js` for browser/Node hosts via `wasm-bindgen`.
- Added CI validation for both wasm profiles, including a standalone portable wasm probe that inspects the final emitted `.wasm` import section to catch `wasm-bindgen`/browser regressions.

### Fixed

- Removed `wasm-bindgen`/JS runtime leakage from the portable wasm path by minimizing core chrono features, splitting ambient system clock support from the portable evaluator, and routing dynamic lookup randomness through the deterministic workbook-seeded RNG pathway.
- Preserved the browser/Node wasm story by making the JS binding crate explicitly opt into the `wasm-js` runtime profile instead of relying on incidental transitive behavior.
- Made GitHub release creation fall back gracefully to generated release notes when a `CHANGELOG.md` section for the tagged version is missing.

### Tooling and quality

- Excluded `formualizer-bench-core` from the default expensive workspace-wide clippy/test CI path so the comparative IronCalc benchmark harness no longer inflates baseline CI minutes.

## [0.5.2] - 2026-04-01

### Fixed

- Resolved all 9 open Dependabot security alerts (npm): bumped `next`, `rollup`, `picomatch`, `fumadocs-*`, and `brace-expansion` across docs-site, bindings/wasm, and benchmarks/harness.
- Enabled `formualizer-sheetport` standalone compilation for `wasm32-unknown-unknown` by removing the unconditional `umya_integration` feature and adding target-conditional `getrandom` wasm shims.
- Enabled `formualizer-eval` (and downstream `formualizer-workbook`, `formualizer-cffi`, `xtask`) compilation for `wasm32-unknown-unknown` by adding the same `getrandom` 0.2 + 0.3 wasm shims.

### Changed

- `formualizer-sheetport` no longer unconditionally enables the `umya_integration` feature on `formualizer-workbook`. Consumers needing umya support should enable the new `umya` feature on `formualizer-sheetport`.

## [0.5.1] - 2026-03-22

> Supersedes the incomplete `0.5.0` product release.

### Added

- Added pending symbolic formula healing so formulas referencing not-yet-defined names now evaluate as `#NAME?` and automatically heal when a matching workbook-scoped, sheet-scoped, or source-backed name is later created. (#33)
- Added the `RRI` financial function for equivalent rate-of-return calculations. (#25)

### Fixed

- Improved `IRR` convergence by using a two-phase solver with a Brent-method fallback, reducing `#NUM!` failures on difficult cash-flow patterns. (#24)
- Corrected `WEEKDAY`, `WEEKNUM`, and `DATEDIF("YD")` behavior by switching to serial-based date arithmetic that handles Excel's 1900 date-system quirks correctly. (#23)
- Hardened function arity validation with `min_args` checks to prevent panics when functions are called with too few arguments. (#26)
- Preserved workbook-global and sheet-local defined names across both Umya and Calamine import pathways, including correct local shadowing and same-name isolation across sheets. (#34)

### Performance

- Added recalculation plan reuse and static schedule caching for stable workbook topologies, improving repeat recalculation performance on unchanged dependency graphs. (#28)

### Tooling and quality

- Added a comparative benchmark harness with scenario plans, real-world anchors, and fairness-oriented reporting to improve performance validation and regression tracking. (#28)
- Expanded JSON-driven conformance coverage across info, logical, lookup, text, and date function families. (#32)

## [0.5.0] - 2026-03-22

- Incomplete product release due to partial publication during the release workflow. Superseded by `0.5.1`.

[Unreleased]: https://github.com/PSU3D0/formualizer/compare/v0.9.0...HEAD
[0.9.0]: https://github.com/PSU3D0/formualizer/compare/v0.8.4...v0.9.0
[0.8.4]: https://github.com/PSU3D0/formualizer/compare/v0.8.3...v0.8.4
[0.8.3]: https://github.com/PSU3D0/formualizer/compare/v0.8.2...v0.8.3
[0.8.2]: https://github.com/PSU3D0/formualizer/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/PSU3D0/formualizer/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/PSU3D0/formualizer/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/PSU3D0/formualizer/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/PSU3D0/formualizer/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/PSU3D0/formualizer/compare/v0.5.9...v0.6.0
[0.5.9]: https://github.com/PSU3D0/formualizer/compare/v0.5.8...v0.5.9
[0.5.8]: https://github.com/PSU3D0/formualizer/compare/v0.5.7...v0.5.8
[0.5.7]: https://github.com/PSU3D0/formualizer/compare/v0.5.6...v0.5.7
[0.5.6]: https://github.com/PSU3D0/formualizer/compare/v0.5.5...v0.5.6
[0.5.5]: https://github.com/PSU3D0/formualizer/compare/v0.5.4...v0.5.5
[0.5.4]: https://github.com/PSU3D0/formualizer/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/PSU3D0/formualizer/compare/v0.5.2...v0.5.3
[0.5.2]: https://github.com/PSU3D0/formualizer/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/PSU3D0/formualizer/compare/v0.4.4...v0.5.1
[0.5.0]: https://github.com/PSU3D0/formualizer/releases/tag/v0.5.0
