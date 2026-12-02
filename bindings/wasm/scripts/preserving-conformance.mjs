// The TypeScript facade over `Workbook.openPreserving`: typed signatures, the
// byte-source conversion, the bulk setters on a source-preserving workbook,
// and `[Symbol.dispose]` releasing the source package before the handle.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { Workbook, recalculateXlsxBytes } from 'formualizer';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
let passed = 0;
function test(name, run) {
  run();
  passed++;
  console.log(`ok ${passed} - ${name}`);
}

// A stored (uncompressed) ZIP is enough for a fixture package.
function crc32(bytes) {
  let crc = 0xffffffff;
  for (const byte of bytes) {
    crc ^= byte;
    for (let i = 0; i < 8; i++) crc = (crc >>> 1) ^ ((crc & 1) ? 0xedb88320 : 0);
  }
  return (crc ^ 0xffffffff) >>> 0;
}
function zip(parts) {
  const locals = [], directory = [];
  let offset = 0;
  for (const [name, text] of parts) {
    const bytes = Buffer.from(text), filename = Buffer.from(name), crc = crc32(bytes);
    const local = Buffer.alloc(30);
    local.writeUInt32LE(0x04034b50); local.writeUInt16LE(20, 4);
    local.writeUInt32LE(crc, 14); local.writeUInt32LE(bytes.length, 18);
    local.writeUInt32LE(bytes.length, 22); local.writeUInt16LE(filename.length, 26);
    const central = Buffer.alloc(46);
    central.writeUInt32LE(0x02014b50); central.writeUInt16LE(20, 4); central.writeUInt16LE(20, 6);
    central.writeUInt32LE(crc, 16); central.writeUInt32LE(bytes.length, 20);
    central.writeUInt32LE(bytes.length, 24); central.writeUInt16LE(filename.length, 28);
    central.writeUInt32LE(offset, 42);
    locals.push(local, filename, bytes);
    directory.push(central, filename);
    offset += local.length + filename.length + bytes.length;
  }
  const size = directory.reduce((sum, part) => sum + part.length, 0);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50); end.writeUInt16LE(parts.length, 8); end.writeUInt16LE(parts.length, 10);
  end.writeUInt32LE(size, 12); end.writeUInt32LE(offset, 16);
  return new Uint8Array(Buffer.concat([...locals, ...directory, end]));
}
const main = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main';
const rels = 'http://schemas.openxmlformats.org/package/2006/relationships';
const office = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships';
const source = zip([
  ['[Content_Types].xml', `<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>`],
  ['_rels/.rels', `<Relationships xmlns="${rels}"><Relationship Id="r" Type="${office}/officeDocument" Target="xl/workbook.xml"/></Relationships>`],
  ['xl/workbook.xml', `<workbook xmlns="${main}" xmlns:r="${office}"><sheets><sheet name="Sheet1" sheetId="1" r:id="s"/></sheets></workbook>`],
  ['xl/_rels/workbook.xml.rels', `<Relationships xmlns="${rels}"><Relationship Id="s" Type="${office}/worksheet" Target="worksheets/sheet1.xml"/></Relationships>`],
  ['xl/worksheets/sheet1.xml', `<worksheet xmlns="${main}"><dimension ref="A1:B4"/><sheetData><row r="1"><c r="A1"><v>2</v></c><c r="B1"><f>A1*10</f><v>0</v></c></row><row r="4"><c r="A4" t="inlineStr"><is><t>merged</t></is></c></row></sheetData><mergeCells count="1"><mergeCell ref="A4:B4"/></mergeCells></worksheet>`],
]);
const sheetXml = (bytes) => {
  const text = Buffer.from(bytes).toString('latin1');
  const start = text.indexOf('<worksheet');
  return text.slice(start, text.indexOf('</worksheet>', start));
};

test('the generated declarations type the preserving surface', () => {
  const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'preserving-types-'));
  const consumer = path.join(temp, 'consumer.ts');
  const declaration = path.join(root, 'dist/index.js').replaceAll('\\', '/');
  fs.writeFileSync(consumer, `
import { Workbook, type EvaluationDelta, type PreservationStatus, type PreservingEdit,
  type PreservingStateError, type XlsxRecalculateResult } from ${JSON.stringify(declaration)};
declare const bytes: Uint8Array;
function run(): Uint8Array {
  using wb = Workbook.openPreserving(bytes, { profile: 'workbook', rngSeed: 7 }, 5);
  wb.evaluateAll();
  wb.setValue('BS', 41, 4, wb.sheet('BS').getValue(40, 4));
  const delta: EvaluationDelta = wb.evaluateAllWithDelta({ maxDeltaRecords: 8 });
  const first: number = delta.changed[0].startRow + delta.result.computedVertices;
  const sheets: string[] = delta.overflowSheets;
  const edits: PreservingEdit[] = [
    ['BS', 1, 1, 2],
    { sheet: 'BS', row: 1, column: 2, value: null },
    { sheet: 'BS', row: 1, column: 3, formula: '=A1' },
  ];
  wb.applyPreservingEdits(edits);
  const reverted: boolean = wb.revertPreservingCell('BS', 1, 1);
  const status: PreservationStatus = wb.preservationStatus();
  if (status.state === 'clean' && status.lastPass) status.lastPass.computedVertices.toFixed();
  const blocked: string | null = status.saveBlockedBy;
  const attached: boolean = wb.hasPreservingSink;
  const result: XlsxRecalculateResult = wb.toPreservedXlsxBytes();
  const closed: boolean = wb.closePreserving();
  void [first, sheets, reverted, blocked, attached, closed];
  return result.bytes;
}
Workbook.openPreserving(new ArrayBuffer(8))[Symbol.dispose]();
new Workbook()[Symbol.dispose]();
function state(error: PreservingStateError) { const kind: 'PreservingState' = error.kind; }
// @ts-expect-error The options are those of recalculateXlsxBytes: no unknown keys.
Workbook.openPreserving(bytes, { profil: 'workbook' });
// @ts-expect-error An edit names its column as every cell address does.
const bad: PreservingEdit = { sheet: 'BS', row: 1, col: 1, value: 1 };
// @ts-expect-error A value and a formula are two different edits.
const both: PreservingEdit = { sheet: 'BS', row: 1, column: 1, value: 1, formula: '=1' };
// @ts-expect-error There is no file system to save to.
Workbook.openPreserving(bytes).savePreserving('out.xlsx');
// @ts-expect-error The state is a closed set.
const unknown: PreservationStatus['state'] = 'saved';
void [run, state, bad, both, unknown];
`);
  try {
    execFileSync(path.join(root, 'node_modules/.bin/tsc'), ['--strict', '--noEmit', '--skipLibCheck',
      '--target', 'ES2022', '--lib', 'ES2022,ESNext.Disposable,DOM', '--module', 'ES2022',
      '--moduleResolution', 'bundler', consumer], { stdio: 'inherit' });
  } finally { fs.rmSync(temp, { recursive: true, force: true }); }
});

test('a typed-array view or an ArrayBuffer opens the same workbook', () => {
  const options = { deterministicTimestampUtc: '2024-01-02T03:04:05Z' };
  const outputs = [source, source.buffer.slice(0), new Uint8Array(source.buffer.slice(0), 0)].map((bytes) => {
    const wb = Workbook.openPreserving(bytes, options);
    try {
      wb.evaluateAll();
      return Buffer.from(wb.toPreservedXlsxBytes().bytes).toString('base64');
    } finally { wb[Symbol.dispose](); }
  });
  assert.equal(new Set(outputs).size, 1);
});

test('the bulk setters edit a source-preserving workbook atomically', async () => {
  const wb = Workbook.openPreserving(source, { deterministicTimestampUtc: '2024-01-02T03:04:05Z' });
  try {
    wb.evaluateAll();
    assert.equal(wb.sheet('Sheet1').getValue(1, 2), 20);
    const before = wb.toPreservedXlsxBytes().bytes;

    // A block that reaches the merged region's second cell is refused whole.
    assert.throws(() => wb.setValues('Sheet1', 3, 1, [[1, 2], [3, 4]]), /Unsupported feature/);
    assert.throws(() => wb.setCells('Sheet1', [[6, 1, 1], [4, 2, 1]]), /Unsupported feature/);
    assert.equal(wb.sheet('Sheet1').getValue(3, 1), null);
    assert.equal(wb.sheet('Sheet1').getValue(6, 1), null);
    assert.deepEqual(wb.preservationStatus(), {
      state: 'clean', pass: 1, edits: 0, saveBlockedBy: null,
      lastPass: { pass: 1, computedVertices: 1, cycleErrors: 0, elapsedMs: wb.preservationStatus().lastPass.elapsedMs,
        volatileRecomputed: false, clockNowUtc: '2024-01-02T03:04:05Z' },
    });
    assert.deepEqual(wb.toPreservedXlsxBytes().bytes, before);

    wb.setValues('Sheet1', 6, 1, [[3, 'x']]);
    wb.setCells('Sheet1', [[1, 1, 4]]);
    assert.equal(wb.preservationStatus().edits, 3);
    assert.deepEqual(wb.evaluateAllWithDelta(), {
      changed: [{ sheet: 'Sheet1', startRow: 1, startColumn: 2, endRow: 1, endColumn: 2 }],
      overflowSheets: [],
      result: { computedVertices: 1, cycleErrors: 0, elapsedMs: wb.preservationStatus().lastPass.elapsedMs },
    });
    const result = wb.toPreservedXlsxBytes();
    const xml = sheetXml(result.bytes);
    assert.match(xml, /<c r="A1"><v>4<\/v><\/c><c r="B1"><f>A1\*10<\/f><v>40<\/v><\/c>/);
    assert.match(xml, /<row r="6"><c r="A6"><v>3<\/v><\/c><c r="B6" t="inlineStr"><is><t>x<\/t><\/is><\/c><\/row>/);
    // The output is a fixed point of the one-shot recalculation.
    const again = await recalculateXlsxBytes(result.bytes);
    assert.equal(again.cache_cells_changed, 0);
  } finally { wb[Symbol.dispose](); }
});

test('Symbol.dispose releases the source package, then the handle', () => {
  const proto = Workbook.prototype;
  const { closePreserving, free } = proto;
  const calls = [];
  proto.closePreserving = function (...args) { calls.push('closePreserving'); return closePreserving.apply(this, args); };
  // The disposer keeps the original `free`: patching it afterwards is not seen.
  let sheet;
  try {
    const wb = Workbook.openPreserving(source);
    sheet = wb.sheet('Sheet1');
    wb.evaluateAll();
    assert.equal(wb.hasPreservingSink, true);
    wb[Symbol.dispose]();
    assert.deepEqual(calls, ['closePreserving']);
    // The handle is gone...
    assert.throws(() => wb.preservationStatus());
    assert.throws(() => wb.toPreservedXlsxBytes());
    // ...and a sheet that shares the workbook still reads it.
    assert.equal(sheet.getValue(1, 2), 20);

    // An ordinary workbook is disposed the same way; there is nothing to release.
    const plain = new Workbook();
    plain.addSheet('S');
    plain[Symbol.dispose]();
    assert.deepEqual(calls, ['closePreserving', 'closePreserving']);
    assert.throws(() => plain.sheetNames());

    // closePreserving alone keeps the handle usable.
    const kept = Workbook.openPreserving(source);
    kept.evaluateAll();
    assert.equal(kept.closePreserving(), true);
    assert.equal(kept.closePreserving(), false);
    assert.throws(() => kept.toPreservedXlsxBytes(), (error) => error.kind === 'PreservingState'
      && /no source package attached/.test(error.message));
    assert.equal(kept.sheet('Sheet1').getValue(1, 2), 20);
    kept.free();
  } finally {
    proto.closePreserving = closePreserving;
    assert.equal(proto.free, free);
    sheet?.free();
  }
});

test('a failed release still frees the handle', () => {
  const proto = Workbook.prototype;
  const { closePreserving } = proto;
  const wb = Workbook.openPreserving(source);
  proto.closePreserving = () => { throw new Error('busy'); };
  try {
    assert.throws(() => wb[Symbol.dispose](), /busy/);
  } finally { proto.closePreserving = closePreserving; }
  assert.throws(() => wb.preservationStatus());
});

console.log(`preserving facade conformance: ${passed} passed`);
