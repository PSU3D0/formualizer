import * as wasm from '../pkg/formualizer_wasm.js';
import { recalc, evaluateWithYield } from './recalc.js';
import type { RecalcJob, RecalcJobOptions, RecalcOptions, EvaluateWithYieldOptions, RecalcOutcome, RecalcResult } from './recalc.js';
import {
  executeSetValues,
  executeSetColumns,
  executeSetCells,
  CellTag,
  ExcelErrorCode,
  type WriteRangeReport,
  type CellErrorInput,
  type CellScalarInput,
  type DenseColumnInput,
  type DenseTextValues,
  type SetColumnsOptions,
  type SetArrowIpcOptions,
  type SparseCellBlockInput,
  type SparseCellTuple,
  type SparseCellObject,
  type SetCellsInput,
  type PackedBlockTarget,
} from './bulk.js';
export { RecalcJob } from './recalc.js';
export type * from './recalc.js';
export { CellTag, ExcelErrorCode };
export type {
  WriteRangeReport,
  CellErrorInput,
  CellScalarInput,
  DenseColumnInput,
  DenseTextValues,
  SetColumnsOptions,
  SetArrowIpcOptions,
  SparseCellBlockInput,
  SparseCellTuple,
  SparseCellObject,
  SetCellsInput,
};

let wasmInitialized = false;
let wasmInitPromise: Promise<void> | null = null;

/**
 * Initialize the WASM module. This must be called before using any other functions.
 * Safe to call multiple times - subsequent calls will return the same promise.
 */
export async function initializeWasm(): Promise<void> {
  if (!wasmInitPromise) {
    // wasm-pack `--target bundler` initializes at module import time.
    wasmInitPromise = Promise.resolve().then(() => {
      wasmInitialized = true;
    });
  }
  return wasmInitPromise;
}

/**
 * Ensure WASM is initialized before calling a function
 */
async function ensureInitialized<T>(fn: () => T): Promise<T> {
  if (!wasmInitialized) {
    await initializeWasm();
  }
  return fn();
}

export interface Token {
  tokenType: string;
  subtype: string;
  value: string;
  pos: number;
  end: number;
}

export type {
  FormulaRepair,
  TokenDiagnostic,
  TokenRecovery,
  UnrepairableReason,
} from '../pkg/formualizer_wasm.js';
import type { FormulaRepair, TokenDiagnostic } from '../pkg/formualizer_wasm.js';

export interface ReferenceData {
  sheet?: string;
  rowStart: number;
  colStart: number;
  rowEnd: number;
  colEnd: number;
  rowAbsStart: boolean;
  colAbsStart: boolean;
  rowAbsEnd: boolean;
  colAbsEnd: boolean;
}

export interface ASTNodeData {
  type: 'number' | 'text' | 'boolean' | 'reference' | 'function' | 'binaryOp' | 'unaryOp' | 'array' | 'error';
  value?: number | string | boolean;
  reference?: ReferenceData;
  name?: string;
  args?: ASTNodeData[];
  op?: string;
  left?: ASTNodeData;
  right?: ASTNodeData;
  operand?: ASTNodeData;
  elements?: ASTNodeData[][];
  message?: string;
  sourceStart?: number;
  sourceEnd?: number;
  sourceTokenType?: string;
  sourceTokenSubtype?: string;
}

export enum FormulaDialect {
  Excel = 'excel',
  OpenFormula = 'openFormula',
}

function resolveDialect(dialect?: FormulaDialect): wasm.FormulaDialect | undefined {
  if (dialect === undefined) {
    return undefined;
  }

  return dialect === FormulaDialect.OpenFormula
    ? wasm.FormulaDialect.OpenFormula
    : wasm.FormulaDialect.Excel;
}

function normalizeWasmValue<T>(value: unknown): T {
  if (value instanceof Map) {
    const obj: Record<string, unknown> = {};
    for (const [k, v] of value.entries()) {
      obj[String(k)] = normalizeWasmValue(v);
    }
    return obj as T;
  }

  if (Array.isArray(value)) {
    return value.map((item) => normalizeWasmValue(item)) as T;
  }

  if (value && typeof value === 'object') {
    const obj: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      obj[k] = normalizeWasmValue(v);
    }
    return obj as T;
  }

  return value as T;
}

export class Tokenizer {
  private inner: wasm.Tokenizer;

  constructor(formula: string, dialect?: FormulaDialect) {
    this.inner = new wasm.Tokenizer(formula, resolveDialect(dialect));
  }

  /**
   * Tokenize text that may not parse. Never throws: malformed spans become
   * tokens and are reported by `diagnostics()`. For a formula the constructor
   * accepts, the tokens are the same as the constructor's and `diagnostics()`
   * is empty. Call after `initializeWasm()`.
   */
  static bestEffort(formula: string, dialect?: FormulaDialect): Tokenizer {
    const tokenizer = Object.create(Tokenizer.prototype) as Tokenizer;
    tokenizer.inner = wasm.Tokenizer.bestEffort(formula, resolveDialect(dialect));
    return tokenizer;
  }

  /** Recovery diagnostics; always empty for the strict constructor. */
  diagnostics(): TokenDiagnostic[] {
    return normalizeWasmValue<TokenDiagnostic[]>(this.inner.diagnostics());
  }

  get tokens(): Token[] {
    return normalizeWasmValue<Token[]>(this.inner.tokens() as unknown);
  }

  render(): string {
    return this.inner.render();
  }

  get length(): number {
    return this.inner.length();
  }

  getToken(index: number): Token {
    return normalizeWasmValue<Token>(this.inner.getToken(index) as unknown);
  }

  toString(): string {
    return this.inner.toString();
  }
}

export class Parser {
  private inner: wasm.Parser;

  constructor(formula: string, dialect?: FormulaDialect) {
    this.inner = new wasm.Parser(formula, resolveDialect(dialect));
  }

  parse(): ASTNodeData {
    const ast = this.inner.parse();
    return normalizeWasmValue<ASTNodeData>(ast.toJSON() as unknown);
  }
}

export class ASTNode {
  private inner: wasm.ASTNode;

  constructor(inner: wasm.ASTNode) {
    this.inner = inner;
  }

  toJSON(): ASTNodeData {
    return normalizeWasmValue<ASTNodeData>(this.inner.toJSON() as unknown);
  }

  toString(): string {
    return this.inner.toString();
  }

  getType(): string {
    return this.inner.getType();
  }
}

export class Reference {
  private inner: wasm.Reference;

  constructor(
    sheet: string | undefined,
    rowStart: number,
    colStart: number,
    rowEnd: number,
    colEnd: number,
    rowAbsStart: boolean,
    colAbsStart: boolean,
    rowAbsEnd: boolean,
    colAbsEnd: boolean,
  ) {
    this.inner = new wasm.Reference(
      sheet,
      rowStart,
      colStart,
      rowEnd,
      colEnd,
      rowAbsStart,
      colAbsStart,
      rowAbsEnd,
      colAbsEnd,
    );
  }

  get sheet(): string | undefined {
    return this.inner.sheet;
  }

  get rowStart(): number {
    return this.inner.rowStart;
  }

  get colStart(): number {
    return this.inner.colStart;
  }

  get rowEnd(): number {
    return this.inner.rowEnd;
  }

  get colEnd(): number {
    return this.inner.colEnd;
  }

  get rowAbsStart(): boolean {
    return this.inner.rowAbsStart;
  }

  get colAbsStart(): boolean {
    return this.inner.colAbsStart;
  }

  get rowAbsEnd(): boolean {
    return this.inner.rowAbsEnd;
  }

  get colAbsEnd(): boolean {
    return this.inner.colAbsEnd;
  }

  isSingleCell(): boolean {
    return this.inner.isSingleCell();
  }

  isRange(): boolean {
    return this.inner.isRange();
  }

  toString(): string {
    return this.inner.toString();
  }

  toJSON(): ReferenceData {
    return normalizeWasmValue<ReferenceData>(this.inner.toJSON() as unknown);
  }
}

/**
 * Tokenize a formula string
 */
export async function tokenize(
  formula: string,
  dialect?: FormulaDialect,
): Promise<Tokenizer> {
  return ensureInitialized(() => new Tokenizer(formula, dialect));
}

/**
 * Check a typed formula and repair it if only closers are missing: an
 * unclosed `(`, `{` or `"` is closed, innermost first, and the result is
 * returned only if it parses. Nothing inside the text is changed.
 *
 * Synchronous, so a cell editor can call it in its commit handler; call it
 * after `initializeWasm()`, like the `Tokenizer` and `Parser` constructors.
 */
export function repairFormula(formula: string, dialect?: FormulaDialect): FormulaRepair {
  return normalizeWasmValue<FormulaRepair>(wasm.repairFormula(formula, resolveDialect(dialect)));
}

/**
 * Parse a formula string into an AST
 */
export async function parse(
  formula: string,
  dialect?: FormulaDialect,
): Promise<ASTNodeData> {
  return ensureInitialized(() => {
    const ast = wasm.parse(formula, resolveDialect(dialect));
    return normalizeWasmValue<ASTNodeData>(ast.toJSON() as unknown);
  });
}

/** The documented signature of one builtin function; see {@link listBuiltinFunctions}. */
export type BuiltinFunctionInfo = wasm.BuiltinFunctionInfo;
/** One argument slot of a {@link BuiltinFunctionInfo}. */
export type BuiltinArgInfo = wasm.BuiltinArgInfo;
/** The repeating slots of a {@link BuiltinFunctionInfo}. */
export type BuiltinArgRepeat = wasm.BuiltinArgRepeat;

/**
 * The documented signature of every builtin function, sorted by name: aliases,
 * a one-line description, argument names and documented arity.
 * Use for editor hints only. Evaluation may accept other arities.
 * Cache the result for repeated lookups. Each call returns new objects.
 * Synchronous and needs no workbook. Custom functions are listed by
 * `Workbook.listFunctions`.
 */
export function listBuiltinFunctions(): BuiltinFunctionInfo[] {
  return wasm.listBuiltinFunctions();
}

export type CellScalar = null | undefined | boolean | number | bigint | string | Date | CellErrorInput | TraceErrorValue;
export type CellArray = CellScalar[] | CellScalar[][];
export type CellValue = CellScalar | CellArray;

/** An owned, absolute, 1-based workbook address. */
export interface CellAddress {
  sheet: string;
  row: number;
  column: number;
}

/**
 * An owned, absolute range whose null bounds denote open sides. The runtime
 * input also accepts omitted bounds as open; this shared input/output shape
 * keeps them required because reports always emit all four keys.
 */
export interface RangeArea {
  sheet: string;
  startRow: number | null;
  startColumn: number | null;
  endRow: number | null;
  endColumn: number | null;
}

/** A finite, inclusive, 1-based range. */
export interface FiniteRangeAddress {
  sheet: string;
  startRow: number;
  startColumn: number;
  endRow: number;
  endColumn: number;
}

/**
 * Correlates an owned report with engine state. Both u64 counters are decimal
 * strings so identity remains exact beyond JavaScript's safe-integer range.
 */
export interface StateStamp {
  mutationRevision: string;
  recalcEpoch: string;
}

export interface TraceErrorValue {
  kind: 'error';
  code: string;
  message?: string;
}

export interface TraceTemporalValue {
  /** `time` is engine-reachable but current WASM ingestion promotes it to `datetime`. */
  kind: 'date' | 'datetime' | 'time' | 'duration';
  /** Duration currently uses `TimeDelta { secs: N, nanos: N }`, inherited from workbook values. */
  value: string;
}

export interface TracePendingValue {
  kind: 'pending';
}

/**
 * Inspection value shape. Ordinary primitives and two-dimensional arrays use
 * the existing workbook value convention; errors and ambiguous non-JSON
 * values use stable tagged objects.
 */
export type TraceValue =
  | null
  | boolean
  | number
  | string
  | TraceValue[][]
  | TraceErrorValue
  | TraceTemporalValue
  | TracePendingValue;

export type Staleness = 'current' | 'dirty' | 'neverEvaluated';

export type SpillRole =
  | { role: 'anchor'; extent: FiniteRangeAddress }
  | { role: 'member'; anchor: CellAddress };

export interface CellSnapshot {
  address: CellAddress;
  /** Canonical formula text, not the original whitespace. */
  formula: string | null;
  /**
   * Null for an empty value, when excluded, and for `neverEvaluated` cells;
   * inspect `valueIncluded` and `staleness` to distinguish those cases.
   */
  value: TraceValue | null;
  valueIncluded: boolean;
  staleness: Staleness;
  volatile: boolean;
  spill: SpillRole | null;
}

export interface CellSnapshotReport {
  stamp: StateStamp;
  cell: CellSnapshot;
}

export type NameResolution =
  | { kind: 'cell'; address: CellAddress }
  | { kind: 'range'; declared: RangeArea; resolved: FiniteRangeAddress | null }
  | { kind: 'literal'; value: TraceValue }
  /** Engine-reachable, but unavailable through current WASM ingestion paths. */
  | { kind: 'formula'; formula: string; value: TraceValue | null }
  | { kind: 'unresolved' };

export type SemanticReference =
  | { kind: 'cell'; address: CellAddress }
  | {
      kind: 'range';
      declared: RangeArea;
      resolved: FiniteRangeAddress | null;
      /** Grid-bounded and therefore represented exactly as a JS number. */
      cellCount: number;
    }
  | { kind: 'name'; name: string; resolution: NameResolution }
  | {
      kind: 'table';
      name: string;
      specifier: string;
      resolved: FiniteRangeAddress;
    }
  | { kind: 'external'; raw: string }
  | { kind: 'unsupported'; text: string; reason: string };

/** `observed` is reserved for forward compatibility and is not emitted by phase-1 core. */
export type Provenance = 'declared' | 'observed';
export type TraceLinkKind = 'formula' | 'spillAnchor' | 'spillReader';
export type LinkDisposition = 'expanded' | 'convergent' | 'cycle' | 'elided';

/** Counts are decimal u64 strings, including lower bounds. */
export type OmittedCount =
  | { kind: 'exact'; count: string }
  | { kind: 'atLeast'; count: string };

/**
 * Budget exhaustion degrades in-band. `incomplete: true` with `omitted: null`
 * means the omitted count is unknown rather than zero.
 */
export interface TruncationReport {
  incomplete: boolean;
  omitted: OmittedCount | null;
}

export interface Precedent {
  reference: SemanticReference;
  provenance: Provenance;
}

export interface PrecedentReport {
  stamp: StateStamp;
  cell: CellAddress;
  precedents: Precedent[];
  truncation: TruncationReport;
}

export interface Dependent {
  cell: CellAddress;
  /** Spill member addresses used to discover a spill-anchor reader. */
  via: CellAddress[];
}

export interface DependentsReport {
  stamp: StateStamp;
  cell: CellAddress;
  dependents: Dependent[];
  truncation: TruncationReport;
}

export type TraceDirection = 'precedents' | 'dependents';

export interface TraceLinkTarget {
  /** Response-local node id; never reuse it as an engine input. */
  node: number;
  disposition: LinkDisposition;
}

export interface TraceLink {
  reference: SemanticReference;
  kind: TraceLinkKind;
  /** Present only when `kind` is `formula`. */
  provenance?: Provenance;
  targets: TraceLinkTarget[];
  omitted: OmittedCount | null;
}

export interface TraceNode {
  /** Response-local node id. */
  id: number;
  cell: CellSnapshot;
  links: TraceLink[];
}

export interface TraceGraph {
  stamp: StateStamp;
  direction: TraceDirection;
  /** One response-local id per requested root, preserving request order. */
  roots: number[];
  nodes: TraceNode[];
  truncation: TruncationReport;
}

export interface RangePage {
  stamp: StateStamp;
  declared: RangeArea;
  resolved: FiniteRangeAddress | null;
  total: number;
  /** Echoes the requested row-major offset, even when beyond `total`. */
  offset: number;
  items: CellSnapshot[];
  /** Null means this page completed the resolved area. */
  nextOffset: number | null;
}

export interface SnapshotOptions {
  /** Defaults to true. */
  includeValues?: boolean;
}

export interface PrecedentOptions {
  /** Defaults to 256; zero degrades to in-band truncation. */
  maxLinks?: number;
  /** Defaults to 100,000; non-negative safe integer, with exhaustion in-band. */
  maxWork?: number;
}

export interface DependentsOptions {
  /**
   * Maximum output count. When bounded, the result retains the address-least N
   * candidates discovered within `maxWork`, in canonical sheet/row/column order.
   * Defaults to 256; zero is allowed.
   */
  maxResults?: number;
  /** Defaults to 100,000; non-negative safe integer, with exhaustion in-band. */
  maxWork?: number;
}

/** Trace requires a non-empty roots array. */
export interface TraceOptions {
  /** Defaults to `precedents`. */
  direction?: TraceDirection;
  /** Defaults to 6; zero degrades to elided links. */
  maxDepth?: number;
  /** Defaults to 512 and must be at least the number of unique roots. */
  maxNodes?: number;
  /** Defaults to 1,024; zero degrades to in-band truncation. */
  maxLinks?: number;
  /** Defaults to 100,000; non-negative safe integer, with exhaustion in-band. */
  maxWork?: number;
  /** Defaults to 256; global range-member expansion budget for the whole call. */
  rangeMemberBudget?: number;
  /** Defaults to true. */
  includeValues?: boolean;
}

export interface RangePageOptions {
  /** Defaults to 0; zero-based row-major non-negative safe integer. */
  offset?: number;
  /** Defaults to 100 and must be at least 1. */
  limit?: number;
  /** Defaults to true. */
  includeValues?: boolean;
  /** Defaults to unchecked; a mismatch throws `REVISION_MISMATCH`. */
  expectedStamp?: StateStamp;
}

/** Stable machine-readable properties carried by thrown inspection errors. */
export interface InspectJsError extends Error {
  kind: 'InspectError';
  code:
    | 'SHEET_NOT_FOUND'
    | 'INVALID_ADDRESS'
    | 'INVALID_OPTIONS'
    | 'DEPENDENCY_STATE_UNAVAILABLE'
    | 'REVISION_MISMATCH'
    | 'RESOURCE_EXHAUSTED'
    | 'INSPECT_ERROR';
  inspect_code: InspectJsError['code'];
}

export interface CustomFunctionOptions {
  minArgs?: number;
  maxArgs?: number | null;
  volatile?: boolean;
  threadSafe?: boolean;
  deterministic?: boolean;
  allowOverrideBuiltin?: boolean;
}

export interface RegisteredFunctionInfo {
  name: string;
  minArgs: number;
  maxArgs: number | null;
  volatile: boolean;
  threadSafe: boolean;
  deterministic: boolean;
  allowOverrideBuiltin: boolean;
}

/** `'utc'`, `'local'`, a fixed offset such as `'+02:00'`, or offset seconds. */
export type DeterministicTimezone = 'utc' | 'local' | `${'+' | '-'}${string}:${string}` | number;

export interface SheetPortEvaluateOptions {
  freezeVolatile?: boolean;
  rngSeed?: number;
  deterministicTimestampUtc?: Date | string;
  deterministicTimezone?: DeterministicTimezone;
}

/** Ordinary XLSX admission/consumption limits; independent of evaluation limits. */
export type XlsxLoadLimits = wasm.XlsxLoadLimits;

/** Options for the Workbook constructor and JSON/XLSX loaders. */
export interface WorkbookLoadOptions {
  /** XLSX only. Partial limits inherit Rust defaults; zero means zero.
   * Values must be non-negative safe integers within the host allocation width.
   * Unknown nested keys are rejected. Does not bound JS-to-WASM transfer memory.
   */
  loadLimits?: XlsxLoadLimits;
  /** XLSX reader only: native is the default; calamine is a native compatibility alias. */
  backend?: 'calamine' | 'native';
  /** Opt into experimental FormulaPlane span evaluation. */
  spanEvaluation?: boolean;
  /** Enable or disable changelog recording for undo/redo. */
  enableChangelog?: boolean;
  /** Cycle detection mode (spec §2). */
  cycleDetection?: 'static' | 'runtime';
  /** Cycle policy for live cycles (spec §2). `'iterate'` implies runtime detection. */
  cyclePolicy?: 'error' | 'iterate';
  /** Iterative-calculation max passes per SCC per recalc (Excel default 100). */
  iterateMaxIterations?: number;
  /** Iterative-calculation absolute convergence threshold (Excel default 0.001). */
  iterateMaxChange?: number;
  /** Maximum evaluation work units for one outer request. */
  maxWorkUnits?: number;
  /** Maximum elapsed evaluation time in milliseconds for one outer request. */
  maxEvalTimeMs?: number;
}

/**
 * Per-recalc telemetry from runtime SCC / iterative-calculation evaluation
 * (RFC #113, spec §10). Counters reset at the start of every evaluation
 * request; all-zero when cycle detection is `'static'` or nothing cyclic
 * was evaluated.
 */
export interface CycleTelemetry {
  /** SCC tasks executed (static SCCs that reached Runtime evaluation). */
  staticSccs: number;
  /** SCC tasks whose live subgraph was acyclic - values produced. */
  phantomSccs: number;
  /** Distinct live cycles witnessed across all SCC tasks. */
  liveCyclesWitnessed: number;
  /** Cells stamped `#CIRC!` by Runtime SCC tasks. */
  circCellsStamped: number;
  /** Evaluation sweeps over (subsets of) SCC members, totalled across tasks. */
  settlePassesTotal: number;
  /** Largest pass count any single SCC task needed. */
  maxPassesSingleScc: number;
  /** SCC tasks that entered iterative calculation. */
  iteratedSccs: number;
  /** Iterating SCC tasks that stopped because every member converged. */
  convergedSccs: number;
  /** SCC tasks that stopped at a pass cap (NOT an error under iterate). */
  cappedSccs: number;
  /** Largest |delta| observed in any member's final-pass convergence check. */
  maxAbsDeltaAtStop: number;
  /** Identical-bit NaN comparisons treated as converged (spec §6 NaN rule). */
  nanConverged: number;
  /** Retained exactly-converged SCCs served without a re-run this request. */
  reusedSccs: number;
  /** Members of the SCCs counted in `reusedSccs`. */
  reusedSccMembers: number;
  /** Wall-clock milliseconds spent inside Runtime SCC tasks. */
  elapsedMs: number;
}

/**
 * setValues, setColumns and setCells validate caller inputs before writing. Above
 * 2,000,000 cells the engine commits each chunk independently. If it rejects a
 * later chunk, earlier chunks remain on the sheet.
 */
export interface SheetApi extends Omit<wasm.Sheet, 'setValues'> {
  setValues(startRow: number, startCol: number, rows: readonly (readonly CellScalarInput[])[]): WriteRangeReport;
  setColumns(
    startRow: number,
    startCol: number,
    columns: readonly DenseColumnInput[],
    options?: SetColumnsOptions,
  ): WriteRangeReport;
  setCells(cells: SetCellsInput): WriteRangeReport;
  /** Requires Cargo feature `arrow-ipc`. Headers and record batches commit as they are read. */
  setArrowIpc?(startRow: number, startCol: number, bytes: Uint8Array, options?: SetArrowIpcOptions): WriteRangeReport;
}

/** What one full evaluation changed; see {@link WorkbookApi.evaluateAllWithDelta}. */
export interface EvaluationDelta {
  /** Coalesced, bounded, 1-based rectangles, as in a `StepReport`. */
  changed: FiniteRangeAddress[];
  /** Sheets that changed, when more than `maxDeltaRecords` rectangles did. */
  overflowSheets: string[];
  result: RecalcResult;
}

export interface EvaluateAllWithDeltaOptions {
  /** Rectangles reported before falling back to `overflowSheets` (default 1,024). */
  maxDeltaRecords?: number;
}

/**
 * Where a workbook stands with respect to a source-preserving save:
 * `none` (no source attached), `ingested` (opened, no pass yet), `clean` (a
 * full pass stands; the bytes can be taken), `dirty` (edited or partially
 * evaluated since), `invalidated` (a call released the source) or `poisoned`.
 */
export type PreservationState = 'none' | 'ingested' | 'clean' | 'dirty' | 'poisoned' | 'invalidated';

export interface PreservationPassReport {
  pass: number;
  computedVertices: number;
  cycleErrors: number;
  elapsedMs: number;
  /** The pass recomputed RAND-like formulas: their values differ from the pass before. */
  volatileRecomputed: boolean;
  /** RFC 3339 instant NOW()/TODAY() observed, the same in every pass. */
  clockNowUtc: string | null;
}

export interface PreservationStatus {
  state: PreservationState;
  /** Completed full passes. */
  pass: number;
  /** Cells that differ from the source. */
  edits: number;
  /** Why `toPreservedXlsxBytes()` would throw now, or null. */
  saveBlockedBy: string | null;
  lastPass: PreservationPassReport | null;
}

/**
 * One cell edit of a source-preserving workbook, with 1-based coordinates
 * and a value as `setValue` takes it (`null` clears the cell). The `formula`
 * form is refused until formula edits are available.
 */
export type PreservingEdit =
  | readonly [sheet: string, row: number, column: number, value: CellScalar]
  | { sheet: string; row: number; column: number; value: CellScalar; formula?: never }
  | { sheet: string; row: number; column: number; formula: string; value?: never };

/** A source-preserving state error: no source attached, or no full pass standing. */
export interface PreservingStateError extends Error {
  kind: 'PreservingState';
}

/** Bulk methods use the input validation and per-chunk commit semantics of {@link SheetApi}. */
export interface WorkbookApi extends Omit<wasm.Workbook, 'sheet' | 'beginRecalc' | 'pendingCellsInRect' | 'hasPendingInRect' | '_beginRecalcDriver' | 'evaluateAllWithProgress'> {
  sheet(name: string): SheetApi;
  setValues(sheet: string, startRow: number, startCol: number, rows: readonly (readonly CellScalarInput[])[]): WriteRangeReport;
  setColumns(
    sheet: string,
    startRow: number,
    startCol: number,
    columns: readonly DenseColumnInput[],
    options?: SetColumnsOptions,
  ): WriteRangeReport;
  setCells(sheet: string, cells: SetCellsInput): WriteRangeReport;
  /** Present only when built with Cargo feature `arrow-ipc`. */
  setArrowIpc?(
    sheet: string,
    startRow: number,
    startCol: number,
    bytes: Uint8Array,
    options?: SetArrowIpcOptions,
  ): WriteRangeReport;
  beginRecalc(options?: RecalcJobOptions): RecalcJob;
  hasPendingInRect(area: FiniteRangeAddress): boolean;
  pendingCellsInRect(area: FiniteRangeAddress): CellAddress[];
  recalc(options?: RecalcOptions): RecalcOutcome;
  evaluateWithYield(options?: EvaluateWithYieldOptions): Promise<RecalcOutcome>;
  /**
   * Evaluate everything pending, as `evaluateAll()` does, and report progress.
   * `onProgress(done, total)` is called about 5 to 10 times a
   * second from inside the call, with `done` never decreasing and never above `total`, and a
   * last call with `done === total` on success. `total` can grow once or twice. If it throws,
   * the evaluation still finishes, the workbook stays complete and usable, and the first error
   * is thrown afterwards. It must not call this workbook (the workbook is busy: the call fails
   * with `REENTRANT_CALL`); `cancel()` is allowed.
   */
  evaluateAllWithProgress(onProgress?: (done: number, total: number) => void): void;
  /**
   * Evaluate everything pending, as `evaluateAll()` does, and return what
   * changed. Available on every workbook; on one from
   * {@link WorkbookConstructor.openPreserving} it is a full pass. It does not
   * observe `cancel()`.
   */
  evaluateAllWithDelta(options?: EvaluateAllWithDeltaOptions): EvaluationDelta;
  /** True while the source package of `openPreserving` is attached. */
  readonly hasPreservingSink: boolean;
  preservationStatus(): PreservationStatus;
  /**
   * Edit cells of a source-preserving workbook, all or none: one refused edit
   * throws and leaves the workbook as it was. `setValue` and the bulk setters
   * go through the same check.
   */
  applyPreservingEdits(edits: readonly PreservingEdit[]): void;
  /** Give one cell back the value or formula of the source. Returns whether it had been edited. */
  revertPreservingCell(sheet: string, row: number, column: number): boolean;
  /**
   * The source package with the edited cells and the last full pass's formula
   * caches written into it, as {@link recalculateXlsxBytes} returns it.
   * Needs `preservationStatus().state === 'clean'` and never evaluates;
   * otherwise it throws a {@link PreservingStateError} with the reason.
   */
  toPreservedXlsxBytes(): XlsxRecalculateResult;
  /**
   * Release the source package and everything kept for a source-preserving
   * save. Nothing is written. Returns whether a source was attached. The
   * workbook stays readable; `toPreservedXlsxBytes()` throws afterwards.
   */
  closePreserving(): boolean;
  /**
   * `closePreserving()`, then `free()`. This is what a `using` declaration
   * runs. `free()` alone drops this handle but not the source package while a
   * `Sheet`, `RecalcJob` or `SheetPortSession` of the workbook is alive.
   */
  [Symbol.dispose](): void;
  registerFunction(
    name: string,
    callback: (...args: CellValue[]) => CellValue,
    options?: CustomFunctionOptions,
  ): void;
  unregisterFunction(name: string): void;
  listFunctions(): RegisteredFunctionInfo[];
  lastCycleTelemetry(): CycleTelemetry;
  inspectCell(cell: CellAddress, options?: SnapshotOptions): CellSnapshotReport;
  precedents(cell: CellAddress, options?: PrecedentOptions): PrecedentReport;
  dependents(cell: CellAddress, options?: DependentsOptions): DependentsReport;
  trace(roots: CellAddress[], options?: TraceOptions): TraceGraph;
  rangePage(area: RangeArea, options?: RangePageOptions): RangePage;
}

export type XlsxBytesSource = Uint8Array | ArrayBufferLike;

/** Summary returned by cache-only XLSX recalculation. */
export interface XlsxRecalculateSummary {
  status: 'success' | 'errors_found';
  evaluated: number;
  errors: number;
  total_formulas: number;
  total_errors: number;
  sheets: Record<string, { evaluated: number; errors: number }>;
  error_summary?: Record<string, {
    count: number;
    locations: string[];
    /**
     * The engine's reason for each listed location, parallel to `locations`
     * (e.g. `'Unknown function: SPDVOL'`); null when the cell has none of its
     * own (for example a `#NAME?` inherited from a precedent).
     */
    messages: (string | null)[];
    locations_truncated?: number;
  }>;
  /**
   * Functions the engine does not implement, with the number of `#NAME?`
   * cells calling each one. Complete regardless of `errorLocationLimit`.
   */
  unknown_functions: { name: string; cells: number }[];
}

/** Portable request decoded by the shared workbook policy, with no raw EvalConfig. */
export interface SourceCalculationPolicy {
  iteration?: { mode: 'workbook' | 'disabled' } | {
    mode: 'iterate'; maxIterations?: number; maxChange?: number;
  };
  iterationInitialState?: 'require_verified' | 'cold_start';
  cycleDetection?: 'runtime' | 'static';
  /** Decimal u64 string, or a non-negative JS-safe integer. */
  workbookSeed?: string | number;
  fixedNowUtc?: string;
  timezone?: 'utc' | 'local' | { offsetSeconds: number };
  maxElapsedMs?: number;
  maxWorkUnits?: number;
}

export interface ResolvedSourceCalculation {
  cycleDetection: 'runtime' | 'static';
  iterationEnabled: boolean;
  maxIterations: number | null;
  maxChange: number | null;
  iterationInitialState: 'require_verified' | 'cold_start';
  iterationOrigin: 'caller' | 'workbook' | 'excel_default';
  maxIterationsOrigin: 'caller' | 'workbook' | 'excel_default' | null;
  maxChangeOrigin: 'caller' | 'workbook' | 'excel_default' | null;
  dateSystem: '1900' | '1904';
  workbookSeed: string;
  timezone: 'utc' | 'local' | { offsetSeconds: number };
  fixedNowUtc: string | null;
  maxElapsedMs: string | null;
  maxWorkUnits: string | null;
  warnings: { field: string; message: string }[];
}

/** Partial portable limits: missing fields preserve the selected preset; zero is a bound.
 * Byte/count values are integer u32, maxColumns <= 16384, maxAffectedWork is JS-safe.
 * Strings, explicit null fields, nonfinite and fractional numbers are invalid.
 */
export interface SourceRecalculateLimits {
  maxInputBytes?: number;
  maxEntries?: number;
  maxExpandedBytes?: number;
  maxWorksheetBytes?: number;
  maxFormulaCells?: number;
  maxOutputBytes?: number;
  maxXmlDepth?: number;
  maxCells?: number;
  maxColumns?: number;
  maxOperationRoots?: number;
  maxOperationTextBytes?: number;
  maxAffectedWork?: number;
  maxAffectedRegions?: number;
  maxAffectedScratchBytes?: number;
}

export type SourcePhysicalCounter = number | string | null;
export type SourceModeVerification = 'unavailable' | 'unverified';
export type SourceModeOperation =
  | { kind: 'unimplemented_function_mode'; name: string; mode: string }
  | { kind: 'unverified_function_mode'; name: string; mode: string }
  | { kind: 'unverified_provider'; name: string };
export type SourceUnavailableOperation = SourceModeOperation
  | { kind: 'unknown_function'; name: string }
  | { kind: 'unimplemented_function'; name: string }
  | { kind: 'source_feature'; name: string }
  | { kind: 'postfix_invocation' }
  | { kind: 'internal_result'; token: string };
export interface SourceFunctionIncidence {
  cellReasonCount: number;
  namedReasonCount: number;
  unlocatedReasonCount: number;
}
export interface SourceFunctionModeIncidence {
  name: string;
  mode: string;
  verification: SourceModeVerification;
  incidence: SourceFunctionIncidence;
}
export interface SourceDependencyEvidence {
  relation: 'static_authority_and_committed_grid_rectangles';
  sourceDomain: 'admitted_workbook_and_fixed_cached_sources';
  semanticReadsUnattested: boolean;
  conservativeUnknownDynamic: boolean;
  unknownReasons: Record<string, number>;
  unknownFacts: number;
  witnessedRegions: number;
  uncertainRegions: number;
  /** queryWork + publicationMembershipWorkBound; not total CPU work. */
  work: number;
  queryWork: number;
  publicationMembershipWorkBound: number;
  requestedCapacityPeakBytes: number;
}

export interface SourceOperationDiagnostics {
  unavailableFunctions: Record<string, SourceFunctionIncidence>;
  logicalCellReasonCount: number;
  logicalRootCellCount: number;
  logicalNamedReasonCount: number;
  sourceRegions: number;
  workbookFeatures: string[];
  unavailableResultCells: number;
  functionModes: SourceFunctionModeIncidence[];
  physicalUnavailableObservations: SourcePhysicalCounter;
  physicalFunctionDispatches: SourcePhysicalCounter;
  dependencyEvidence: SourceDependencyEvidence | null;
  samples: { operation: SourceUnavailableOperation; location: string | null }[];
  samplesTruncated: number;
}

/** Native errors retain these fields when calculation cannot publish caches. */
export interface CalculationDeferred extends Error {
  kind: 'CalculationDeferred';
  reason: 'IterativeInitialStateUnverified' | 'KnownCoverageIncomplete' | 'WorkbookPrecisionUnverified' |
    'DependencyCoverageUnavailable' | 'UnlocatedOperation' | 'AffectedArrayCoverageUnverified';
  context: string;
}

export type SourceResourceReason = 'admission' | 'retained_memory' | 'scratch_memory'
  | 'work_units' | 'deadline' | 'graph_vertices' | 'graph_edges'
  | 'materialization_cells' | 'operation_evidence_roots' | 'operation_evidence_text_bytes'
  | 'dependency_closure_output_items' | 'arithmetic_overflow';

/** Fatal engine failure; cancellation and resource exhaustion never return result bytes. */
export interface SourceEngineError extends Error {
  kind: 'Engine';
  workbook_kind: 'Engine';
  excel_kind: string;
  excel_message?: string;
  preparation_stale_reason?: string;
  plan_stale_reason?: string;
}
export interface SourceResourceError extends SourceEngineError {
  resource_reason: SourceResourceReason;
  /** Exact decimal u64 strings. */
  limit: string;
  observed: string;
  request_id: string | null;
}

/** Output from cache-only XLSX recalculation. */
export interface XlsxRecalculateResult {
  calculation: ResolvedSourceCalculation | null;
  coverage: 'complete' | 'partial';
  coverage_scope: 'none' | 'conservative';
  caches_invalidated: number;
  calculation_flags_changed: boolean;
  operation_diagnostics: SourceOperationDiagnostics;
  /** Recalculated XLSX package bytes. */
  bytes: Uint8Array;
  summary: XlsxRecalculateSummary;
  /** Source formulas/anchors, excluding generated spill children. */
  formula_cells: number;
  /** Physical caches inserted, replaced or cleared, including spill children. */
  cache_cells_changed: number;
  /** Changed worksheets only; metadata/relationships are not counted. */
  worksheet_parts_changed: number;
  /**
   * Present only when the computation read values of external workbook
   * links. Links are never refreshed: the values are the ones Excel last
   * stored in the workbook.
   */
  external_links?: { links_used: number; refreshed: false; policy: 'cached' };
  /** The clock this run used; pass it back to replay the run exactly. */
  clock: {
    /**
     * RFC 3339 instant TODAY/NOW observed, in the UTC offset that was applied
     * (the host offset for `'Local'`). Null only without a clock.
     */
    now: string | null;
    /** `'Local'`, `'UTC'` or `'±HH:MM'`. */
    timezone: string;
    /** True when `deterministicTimestampUtc` fixed the instant. */
    fixed: boolean;
  };
  /** RAND/RANDBETWEEN seed (64-bit, so a bigint); accepted back as `rngSeed`. */
  seed: bigint;
}

/**
 * Options for `recalculateXlsxBytes`: reproducibility, spelled as in
 * `evaluateOnce`, and the external link policy.
 */
export interface XlsxRecalculateOptions {
  /** Strict remains the library default; workbook opts into source-aware sparse admission. */
  profile?: 'strict' | 'workbook';
  calculation?: SourceCalculationPolicy | null;
  limits?: SourceRecalculateLimits | null;
  /** False by default. Null counters mean unmeasured; enabled zero remains 0. */
  physicalTelemetry?: boolean;
  /** Known coverage gaps fail with CalculationDeferred; legitimate Excel errors are allowed. */
  requireComplete?: boolean;
  /** RAND/RANDBETWEEN seed. The default seed is already stable run to run. */
  rngSeed?: number | bigint;
  /** Fixed instant for TODAY/NOW. Without it they use the host's local time. */
  deterministicTimestampUtc?: Date | string;
  /** Zone for TODAY/NOW (default UTC); requires `deterministicTimestampUtc`. */
  deterministicTimezone?: DeterministicTimezone;
  /**
   * External link values, never refreshed: `'cached'` (default) reads the
   * values Excel stored in the workbook; `'refuse'` rejects a workbook whose
   * formulas read any of them (decided after calculation).
   */
  externalLinks?: 'cached' | 'refuse';
}

/**
 * Recalculate XLSX formula caches without rewriting unrelated package members.
 *
 * The input accepts a typed-array view or `ArrayBuffer`; the output `bytes` is a
 * real `Uint8Array`. `errorLocationLimit` optionally caps locations retained per
 * error token while safe core resource limits remain in effect.
 *
 * Supports ordinary/shared scalar formulas, supported calculation names, new
 * non-shared multi-cell spills and validated XLDAPR dynamic anchors. Source-
 * declared children are recalculated caches, even if externally edited. Spills
 * may grow, shrink, collapse or become blocked; A1# and _xlfn.ANCHORARRAY read
 * the current spill. Fresh unmarked 1x1 results remain scalars (#REF! readers).
 * Legacy CSE/data tables, table-bearing sheets, unservable external
 * references, rich/unknown metadata, shared-family multi-cell spills and
 * spills crossing merges are refused; external links read the values cached
 * in the workbook (see `externalLinks`). Deterministic unchanged output is
 * byte-identical on rerun. This is a supported subset, not an
 * Excel-equivalence claim. See docs/cache-only-xlsx.md for exact eligibility,
 * ownership and bounds.
 *
 * `options` fixes the clock and RAND seed; the result's `clock` and `seed`
 * replay any run. `options.externalLinks` chooses the external link policy.
 */
export async function recalculateXlsxBytes(
  bytes: XlsxBytesSource,
  errorLocationLimit?: number,
  options?: XlsxRecalculateOptions,
): Promise<XlsxRecalculateResult> {
  return ensureInitialized(() => wasm.recalculateXlsxBytes(
    bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
    errorLocationLimit,
    options,
  ) as XlsxRecalculateResult);
}

export type WorkbookConstructor = {
  new (options?: WorkbookLoadOptions): WorkbookApi;
  fromJson(json: string, options?: WorkbookLoadOptions): WorkbookApi;
  fromXlsxBytes(bytes: XlsxBytesSource, options?: WorkbookLoadOptions): WorkbookApi;
  /**
   * Open XLSX bytes for editing and recalculation that keeps everything it
   * does not touch. Use the workbook like any other (`evaluateAll`,
   * `sheet(..).getValue`, `setValue`, for as many rounds as needed), then
   * take the package back with `toPreservedXlsxBytes()`: only the edited
   * cells and the recalculated formula caches differ from the input.
   *
   * `options` and `errorLocationLimit` are those of
   * {@link recalculateXlsxBytes}, and the package is admitted as that
   * function admits it. This is a stricter reader than `fromXlsxBytes`, and
   * it evaluates formulas as Excel stored them, so the two can compute
   * different values for one file.
   *
   * While the source is attached: a cell write the source cannot take (an
   * array formula's cells, a shared formula's first cell, a data table, a
   * table header, a merged cell other than its top-left, a formula) throws
   * and changes nothing; a call that changes anything else the package stores
   * (sheets, names, tables) works and releases the source, with the reason in
   * `preservationStatus().saveBlockedBy`; `undo`, `redo`, `beginRecalc`,
   * `recalc` and `evaluateWithYield` throw; dates read as serial numbers.
   *
   * Memory: the input bytes and the expanded worksheets stay in WASM linear
   * memory until `closePreserving()`. Scope the workbook with `using`, or
   * call `closePreserving()` and `free()` in a `finally`:
   *
   * ```ts
   * using wb = Workbook.openPreserving(bytes, { profile: 'workbook' });
   * wb.evaluateAll();
   * wb.setValue('BS', 41, 4, wb.sheet('BS').getValue(40, 4));
   * wb.evaluateAll();
   * const { bytes: output } = wb.toPreservedXlsxBytes();
   * ```
   */
  openPreserving(
    bytes: XlsxBytesSource,
    options?: XlsxRecalculateOptions,
    errorLocationLimit?: number,
  ): WorkbookApi;
  prototype: WorkbookApi;
};

export interface SheetPortSessionApi extends wasm.SheetPortSession {
  evaluateOnce(options?: SheetPortEvaluateOptions): Record<string, unknown>;
}

export { defineManifest } from './manifest.js';
export type * from './manifest.js';

export type SheetPortSessionConstructor = {
  fromManifest(manifest: import('./manifest.js').FioManifest, workbook: WorkbookApi): SheetPortSessionApi;
  fromManifestYaml(yaml: string, workbook: WorkbookApi): SheetPortSessionApi;
  prototype: SheetPortSessionApi;
};

const rawWorkbookCtor = wasm.Workbook as unknown as {
  new (options?: WorkbookLoadOptions): WorkbookApi;
  fromJson(json: string, options?: WorkbookLoadOptions): WorkbookApi;
  fromXlsxBytes(bytes: Uint8Array): WorkbookApi;
  fromXlsxBytesWithOptions(bytes: Uint8Array, options?: WorkbookLoadOptions): WorkbookApi;
  prototype: WorkbookApi;
};
const rawWorkbookFromJson = rawWorkbookCtor.fromJson.bind(rawWorkbookCtor);
const rawWorkbookFromJsonWithOptions = wasm.Workbook.fromJsonWithOptions.bind(wasm.Workbook);
const rawWorkbookFromXlsxBytes = rawWorkbookCtor.fromXlsxBytes.bind(rawWorkbookCtor);
const rawWorkbookFromXlsxBytesWithOptions = rawWorkbookCtor.fromXlsxBytesWithOptions.bind(rawWorkbookCtor);
// Absent from a build without the `xlsx-recalc` Cargo feature.
const rawWorkbookOpenPreserving = (wasm.Workbook as unknown as {
  openPreserving?: (bytes: Uint8Array, options?: XlsxRecalculateOptions, errorLocationLimit?: number) => WorkbookApi;
}).openPreserving?.bind(wasm.Workbook);
const rawWorkbookFree = wasm.Workbook.prototype.free;

const rawSheetProto = wasm.Sheet.prototype as unknown as PackedBlockTarget & {
  setValues: SheetApi['setValues'];
  setColumns: SheetApi['setColumns'];
  setCells: SheetApi['setCells'];
  setArrowIpc?: SheetApi['setArrowIpc'];
};

Object.assign(rawSheetProto, {
  setValues(
    this: PackedBlockTarget,
    startRow: number,
    startCol: number,
    rows: readonly (readonly CellScalarInput[])[],
  ): WriteRangeReport {
    return executeSetValues(this, startRow, startCol, rows);
  },
  setColumns(
    this: PackedBlockTarget,
    startRow: number,
    startCol: number,
    columns: readonly DenseColumnInput[],
    options?: SetColumnsOptions,
  ): WriteRangeReport {
    return executeSetColumns(this, startRow, startCol, columns, options);
  },
  setCells(this: PackedBlockTarget, cells: SetCellsInput): WriteRangeReport {
    return executeSetCells(this, cells);
  },
});

function withSheetHandle<T>(wb: WorkbookApi, sheetName: string, fn: (sheet: SheetApi) => T): T {
  const handle = wb.sheet(sheetName);
  try {
    return fn(handle);
  } finally {
    handle.free();
  }
}

const workbookBulkMethods: Record<string, unknown> = {
  recalc,
  evaluateWithYield,
  setValues(
    this: WorkbookApi,
    sheet: string,
    startRow: number,
    startCol: number,
    rows: readonly (readonly CellScalarInput[])[],
  ): WriteRangeReport {
    return withSheetHandle(this, sheet, (s) => s.setValues(startRow, startCol, rows));
  },
  setColumns(
    this: WorkbookApi,
    sheet: string,
    startRow: number,
    startCol: number,
    columns: readonly DenseColumnInput[],
    options?: SetColumnsOptions,
  ): WriteRangeReport {
    return withSheetHandle(this, sheet, (s) => s.setColumns(startRow, startCol, columns, options));
  },
  setCells(this: WorkbookApi, sheet: string, cells: SetCellsInput): WriteRangeReport {
    return withSheetHandle(this, sheet, (s) => s.setCells(cells));
  },
};

if (typeof rawSheetProto.setArrowIpc === 'function') {
  workbookBulkMethods.setArrowIpc = function setArrowIpc(
    this: WorkbookApi,
    sheet: string,
    startRow: number,
    startCol: number,
    bytes: Uint8Array,
    options?: SetArrowIpcOptions,
  ): WriteRangeReport {
    return withSheetHandle(this, sheet, (s) => s.setArrowIpc!(startRow, startCol, bytes, options));
  };
}

Object.assign(rawWorkbookCtor.prototype, workbookBulkMethods);

// wasm-bindgen disposes with `free()`, which drops this handle's reference
// only: the source package of a preserving workbook lives until every Sheet,
// RecalcJob and SheetPortSession sharing it is gone. Detach it first.
if (typeof Symbol.dispose === 'symbol') {
  Object.defineProperty(rawWorkbookCtor.prototype, Symbol.dispose, {
    configurable: true,
    writable: true,
    value: function dispose(this: WorkbookApi): void {
      try {
        if (typeof this.closePreserving === 'function') this.closePreserving();
      } finally {
        rawWorkbookFree.call(this);
      }
    },
  });
}

export const Workbook = Object.assign(rawWorkbookCtor, {
  fromJson(json: string, options?: WorkbookLoadOptions): WorkbookApi {
    return options === undefined ? rawWorkbookFromJson(json) : rawWorkbookFromJsonWithOptions(json, options) as unknown as WorkbookApi;
  },
  fromXlsxBytes(bytes: XlsxBytesSource, options?: WorkbookLoadOptions): WorkbookApi {
    const input = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
    return options === undefined
      ? rawWorkbookFromXlsxBytes(input)
      : rawWorkbookFromXlsxBytesWithOptions(input, options);
  },
  openPreserving(
    bytes: XlsxBytesSource,
    options?: XlsxRecalculateOptions,
    errorLocationLimit?: number,
  ): WorkbookApi {
    if (!rawWorkbookOpenPreserving) {
      throw new Error('Workbook.openPreserving requires the xlsx-recalc feature');
    }
    return rawWorkbookOpenPreserving(
      bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
      options,
      errorLocationLimit,
    );
  },
}) as WorkbookConstructor;
export const SheetPortSession = wasm.SheetPortSession as unknown as SheetPortSessionConstructor;

// Re-export the initialization function as default
export default initializeWasm;
