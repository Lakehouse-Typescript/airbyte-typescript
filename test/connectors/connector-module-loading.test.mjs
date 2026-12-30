import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { loadAirbyteConnector, loadConnector } from '../../dist/runtime/load-connector.js';
import { ProcessAirbyteDestination, ProcessAirbyteSource } from '../../dist/runtime/process-actor.js';

test('loads connector factories, classes, and objects from modules', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-module-'));
  const source = '{ spec() {}, check() {}, discover() {}, read() {} }';
  const destination = '{ spec() {}, check() {}, write() {} }';
  async function moduleFile(name, contents) {
    const path = join(directory, `${name}.mjs`);
    await writeFile(path, contents);
    return path;
  }
  try {
    const factory = await moduleFile('factory', `export async function createSource() { return ${source}; }`);
    assert.equal(typeof (await loadConnector(factory, 'source')).read, 'function');
    const object = await moduleFile('object', `export const destination = ${destination};`);
    assert.equal(typeof (await loadConnector(pathToFileURL(object).href, 'destination')).write, 'function');
    const constructor = await moduleFile('constructor', 'export default class { spec() {} check() {} discover() {} read() {} }');
    assert.equal(typeof (await loadConnector(constructor, 'source')).discover, 'function');
    const invalidFactory = await moduleFile('invalid-factory', 'export function createDestination() { return {}; }');
    await assert.rejects(loadConnector(invalidFactory, 'destination'), /createDestination\(\) returned an incompatible connector/u);
    const invalidClass = await moduleFile('invalid-class', 'export default class {}');
    await assert.rejects(loadConnector(invalidClass, 'source'), /does not provide a valid source/u);
    const invalidObject = await moduleFile('invalid-object', 'export default null;');
    await assert.rejects(loadConnector(invalidObject, 'destination'), /does not provide a valid destination/u);
    const missingDependency = await moduleFile('dependency', "import './missing-dependency.mjs';");
    await assert.rejects(loadAirbyteConnector(missingDependency, 'source', {
      getByName() { throw new Error('Unexpected registry lookup'); },
    }), { code: 'ERR_MODULE_NOT_FOUND' });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('uses the registry for missing connector names and preserves role metadata', async () => {
  const calls = [];
  const entry = {
    dockerRepository: 'example/source-fixture', dockerImageTag: '1.0.0',
    specification: { connectionSpecification: { type: 'object' } },
    connectorIPCOptions: { dataChannel: { version: '1' } }, supportsFileTransfer: true,
  };
  const registry = { async getByName(name, role) { calls.push([name, role]); return name === 'fixture-connector-123' ? entry : undefined; } };
  for (const [role, Actor] of [['source', ProcessAirbyteSource], ['destination', ProcessAirbyteDestination]]) {
    const connector = await loadAirbyteConnector('fixture-connector-123', role, registry);
    assert.ok(connector instanceof Actor);
    assert.equal(connector.supportsFileTransfer, true);
    assert.equal(connector.connectorIPCOptions, entry.connectorIPCOptions);
    assert.equal(await connector.spec(), entry.specification);
  }
  await assert.rejects(loadAirbyteConnector('unknown-fixture-123', 'source', registry), /No source connector named/u);
  await assert.rejects(loadAirbyteConnector('./missing-fixture-123.mjs', 'source', registry), { code: 'ERR_MODULE_NOT_FOUND' });
  assert.deepEqual(calls, [
    ['fixture-connector-123', 'source'], ['fixture-connector-123', 'destination'], ['unknown-fixture-123', 'source'],
  ]);
});
