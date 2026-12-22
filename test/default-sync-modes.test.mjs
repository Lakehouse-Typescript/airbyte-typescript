import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { CsvFileDestination, CsvFileSource } from '../dist/connectors/csv-file.js';
import { buildConnectionConfiguration } from '../dist/control-plane/stream-config.js';
import { configureCatalog, runLocalSync } from '../dist/engine/sync.js';

const stream = (modes) => ({
  name: 'items', json_schema: { type: 'object', properties: { id: { type: 'string' } } },
  supported_sync_modes: modes, source_defined_cursor: true, source_defined_primary_key: [['id']],
});
const spec = (modes) => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' },
  supported_destination_sync_modes: modes });

test('local and control-plane defaults agree for each supported mode', () => {
  for (const [sourceModes, destinationModes, expected] of [
    [['full_refresh', 'incremental'], ['append', 'overwrite'], ['full_refresh', 'overwrite']],
    [['full_refresh'], ['append'], ['full_refresh', 'append']],
    [['full_refresh'], ['overwrite'], ['full_refresh', 'overwrite']],
    [['incremental'], ['overwrite', 'append'], ['incremental', 'append']],
    [['incremental'], ['append_dedup'], ['incremental', 'append_dedup']],
    [['full_refresh'], [], ['full_refresh', 'append']],
  ]) {
    const discovered = { streams: [stream(sourceModes)] };
    const specification = spec(destinationModes);
    const local = configureCatalog(discovered, specification).streams[0];
    const managed = buildConnectionConfiguration(undefined, discovered, specification).catalog.streams[0];
    for (const configured of [local, managed]) {
      assert.deepEqual([configured.sync_mode, configured.destination_sync_mode], expected);
    }
  }
  const discovered = { streams: [stream(['incremental'])] };
  assert.throws(() => configureCatalog(discovered, spec(['overwrite'])), /compatible with incremental/u);
  assert.throws(() => buildConnectionConfiguration(undefined, discovered, spec(['overwrite'])),
    /compatible with incremental/u);
});

test('explicit and routed incremental overwrites fail before writing', async () => {
  const discovered = { streams: [stream(['incremental'])] };
  const specification = spec(['append', 'overwrite']);
  for (const configuration of [
    { name: 'items', syncMode: 'incremental', destinationSyncMode: 'overwrite' },
    { name: 'items', destinationSyncMode: 'overwrite' },
  ]) {
    assert.throws(() => buildConnectionConfiguration({ streams: [configuration] }, discovered, specification),
      /overwrite is incompatible with incremental/u);
  }
  let read = false;
  let wrote = false;
  let saved = false;
  const source = { spec: () => specification, check: () => ({ status: 'SUCCEEDED' }), discover: () => discovered,
    async *read() { read = true; } };
  const destination = { spec: () => specification, check: () => ({ status: 'SUCCEEDED' }),
    async *write() { wrote = true; } };
  const append = { stream: discovered.streams[0], sync_mode: 'incremental', destination_sync_mode: 'append' };
  const overwrite = { ...append, destination_sync_mode: 'overwrite' };
  for (const options of [
    { catalog: { streams: [overwrite] } },
    { catalog: { streams: [append] }, destinationCatalog: { streams: [overwrite] } },
  ]) {
    await assert.rejects(runLocalSync({ source, destination, sourceConfig: {}, destinationConfig: {}, ...options,
      stateStore: { load: async () => undefined, save: async () => { saved = true; } } }),
    /overwrite is incompatible with incremental/u);
  }
  assert.equal(read, false);
  assert.equal(wrote, false);
  assert.equal(saved, false);
});

test('a default full refresh replaces the previous CSV and explicit append remains available', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-default-modes-'));
  const input = join(directory, 'input.csv');
  const output = join(directory, 'output.csv');
  const source = new CsvFileSource();
  const destination = new CsvFileDestination();
  const options = { source, destination, sourceConfig: { path: input }, destinationConfig: { path: output } };
  try {
    await writeFile(input, 'id\n1\n');
    await runLocalSync(options);
    await writeFile(input, 'id\n2\n');
    await runLocalSync(options);
    assert.equal(await readFile(output, 'utf8'), 'id\r\n2\r\n');
    const catalog = { streams: [{ stream: (await source.discover(options.sourceConfig)).streams[0],
      sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
    await writeFile(input, 'id\n3\n');
    await runLocalSync({ ...options, catalog });
    assert.equal(await readFile(output, 'utf8'), 'id\r\n2\r\n3\r\n');
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
