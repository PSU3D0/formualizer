// repairFormula and the best-effort tokenizer, through a nodejs wasm-pack
// package, plus a strict type check of the TypeScript wrapper's signatures.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const packageDir = process.env.FORMUALIZER_WASM_NODE_PACKAGE
  ? path.resolve(process.env.FORMUALIZER_WASM_NODE_PACKAGE)
  : path.join(root, 'pkg-node');
const packageEntry = path.join(packageDir, 'formualizer_wasm.js');
if (!process.env.FORMUALIZER_WASM_NODE_PACKAGE) {
  execFileSync('wasm-pack', ['build', '--target', 'nodejs', '--out-dir', packageDir, '--release'], {
    cwd: root,
    stdio: 'inherit',
  });
} else if (!fs.existsSync(packageEntry)) {
  throw new Error(`reused nodejs package is missing ${packageEntry}`);
}
const wasm = await import(pathToFileURL(packageEntry).href);

const cases = [
  ['SUM(1)', { kind: 'not_formula' }],
  ['=LEN("(")', { kind: 'valid' }],
  ['=SUM(A1', { kind: 'repaired', formula: '=SUM(A1)', appended: ')' }],
  ['=SUM("a)', { kind: 'repaired', formula: '=SUM("a)")', appended: '")' }],
  ['=SUM({1,2', { kind: 'repaired', formula: '=SUM({1,2})', appended: '})' }],
  ['=', { kind: 'unrepairable', reason: 'empty', span: null }],
  ['=SUM(1+', { kind: 'unrepairable', reason: 'trailing_operator', span: [6, 7] }],
  ['=SUM(1))', { kind: 'unrepairable', reason: 'unmatched_closer', span: [7, 8] }],
  ["='Ünïcode'!A1+", { kind: 'unrepairable', reason: 'trailing_operator', span: [15, 16] }],
  ['=Sheet1!', { kind: 'unrepairable', reason: 'invalid_reference' }],
];
for (const [formula, expected] of cases) {
  const got = wasm.repairFormula(formula);
  for (const [key, value] of Object.entries(expected)) {
    assert.deepEqual(got[key], value, `${formula}: ${key} in ${JSON.stringify(got)}`);
  }
  if (got.kind === 'unrepairable') assert.equal(typeof got.message, 'string', formula);
}
assert.equal(wasm.repairFormula('=SUM(1;2', wasm.FormulaDialect.OpenFormula).formula, '=SUM(1;2)');

for (const dialect of [wasm.FormulaDialect.Excel, wasm.FormulaDialect.OpenFormula]) {
  for (const body of [' '.repeat(65_535), '\u2003'.repeat(21_845)]) {
    const atCap = '=' + body;
    const atLimit = wasm.repairFormula(atCap, dialect);
    if (body.startsWith(' ')) {
      assert.equal(atLimit.reason, 'empty');
      assert.equal(atLimit.span, null);
    } else {
      assert.equal(atLimit.kind, 'valid');
    }
    const over = wasm.repairFormula(atCap + ' ', dialect);
    assert.equal(over.reason, 'limit_exceeded');
    assert.equal(over.span, null);
    assert.equal(wasm.Tokenizer.bestEffort(atCap + ' ', dialect).diagnostics()[0].recovery, 'resource_limit_exceeded');
  }
}

const best = wasm.Tokenizer.bestEffort('=SUM(Sheet2!A:A');
assert.deepEqual(best.tokens().map((t) => t.value), ['SUM(', 'Sheet2!A:A']);
assert.deepEqual(best.diagnostics().map(({ start, end, recovery }) => [start, end, recovery]), [
  [1, 5, 'unmatched_opener'],
]);
assert.deepEqual(new wasm.Tokenizer('=SUM(1)').diagnostics(), []);
assert.throws(() => new wasm.Tokenizer('=SUM(1'));

// The TypeScript wrapper's declarations: the union narrows on `kind`.
const typesDir = fs.mkdtempSync(path.join(os.tmpdir(), 'fz-repair-types-'));
const typesFile = path.join(typesDir, 'repair-types.ts');
fs.writeFileSync(
  typesFile,
  `import { repairFormula, Tokenizer, type FormulaRepair, type TokenDiagnostic } from ${JSON.stringify(path.join(root, 'dist/index.js'))};
async function check(): Promise<void> {
  const r: FormulaRepair = repairFormula('=SUM(A1');
  if (r.kind === 'repaired') { const s: string = r.formula + r.appended; void s; }
  if (r.kind === 'unrepairable') { const span: [number, number] | null = r.span; void span; }
  const d: TokenDiagnostic[] = Tokenizer.bestEffort('=SUM(A1').diagnostics();
  void d;
}
void check;

// The raw wasm-bindgen declarations are typed too, not \`any\`.
import * as raw from ${JSON.stringify(path.join(packageDir, 'formualizer_wasm.js'))};
type IsAny<T> = 0 extends 1 & T ? true : false;
const rawRepairTyped: IsAny<ReturnType<typeof raw.repairFormula>> = false;
const rawDiagnosticsTyped: IsAny<ReturnType<raw.Tokenizer['diagnostics']>> = false;
const rawRepair: raw.FormulaRepair = raw.repairFormula('=SUM(A1');
if (rawRepair.kind === 'unrepairable') { const reason: raw.UnrepairableReason = rawRepair.reason; void reason; }
const rawDiagnostics: raw.TokenDiagnostic[] = raw.Tokenizer.bestEffort('=SUM(A1').diagnostics();
void rawRepairTyped; void rawDiagnosticsTyped; void rawDiagnostics;
`,
);
execFileSync(
  path.join(root, 'node_modules/.bin/tsc'),
  ['--noEmit', '--strict', '--skipLibCheck', '--target', 'ES2022', '--module', 'ES2022', '--moduleResolution', 'bundler', typesFile],
  { cwd: root, stdio: 'inherit' },
);
fs.rmSync(typesDir, { recursive: true, force: true });
console.log(`repair conformance: ${cases.length + 1} repair cases, best-effort tokenizer and types ok`);
