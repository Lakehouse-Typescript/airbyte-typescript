import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource, FileHistoryCheckpoint, fileFingerprint, fileIdentityUri } from '../../dist/connectors/file-based.js';
import { GoogleDriveSource } from '../../dist/connectors/google-drive.js';

const config = { checkpoint_interval_files: 2, streams: [{ name: 'records', format: 'jsonl', globs: ['*'], user_schema: { id: 'integer' } }] };
const file = (name, year, version = '1') => ({
  uri: `memory://${name}`, name, relativePath: name, modifiedAt: `${year}-01-01T00:00:00.000Z`, version,
});

function fixture(initial) {
  let files = initial;
  const reader = {
    async *listFiles() { yield* files; },
    async *openFile(_config, entry) { yield Buffer.from(`${JSON.stringify({ id: entry.name, version: entry.version })}\n`); },
  };
  return { reader, setFiles: (next) => { files = next; } };
}

function catalog(includeFiles) {
  return { streams: [{ stream: { name: 'records' }, sync_mode: 'incremental', destination_sync_mode: 'append',
    ...(includeFiles === undefined ? {} : { include_files: includeFiles }) }] };
}

async function read(source, configuration, states) {
  const messages = [];
  for await (const message of source.read(configuration, catalog(false), states)) messages.push(message);
  const checkpoints = messages.filter((message) => message.type === 'STATE').map((message) => message.state);
  return { records: messages.filter((message) => message.type === 'RECORD').map((message) => message.record.data),
    checkpoints, state: checkpoints.at(-1) };
}

test('backfills and older changes are read, and removed files can reappear', async () => {
  const a = file('a', 2025);
  const b = file('b', 2026);
  const fixtureFiles = fixture([a, b]);
  const source = new FileBasedSource({ reader: fixtureFiles.reader });
  const first = await read(source, config);
  assert.equal(first.checkpoints.length, 1);
  const late = file('late', 2020);
  const changed = file('a', 2021, '2');
  fixtureFiles.setFiles([late, changed]);
  const second = await read(source, config, [first.state]);
  assert.deepEqual(second.records.map((record) => record.id), ['late', 'a']);
  assert.deepEqual(Object.keys(second.state.stream.stream_state.files).sort(), ['memory://a', 'memory://late']);
  assert.deepEqual((await read(source, config, [second.state])).records, []);
  fixtureFiles.setFiles([late, changed, b]);
  assert.deepEqual((await read(source, config, [second.state])).records.map((record) => record.id), ['b']);
});

test('legacy checkpoints require a reset when reader settings cannot be verified', async () => {
  const old = file('old', 2020);
  const known = file('known', 2026);
  const source = new FileBasedSource({ reader: fixture([old, known]).reader });
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'records' }, stream_state: {
    files: { [known.uri]: { fingerprint: fileFingerprint(known), modified_at: known.modifiedAt } },
    last_modified_at: known.modifiedAt, last_file_uri: known.uri,
  } } };
  await assert.rejects(read(source, config, [state]), /reader settings changed or are unverified.*Reset the stream/u);
  const reset = await read(source, config);
  assert.deepEqual(reset.records.map((record) => record.id), ['old', 'known']);
  assert.deepEqual((await read(source, config, [reset.state])).records, []);
});

test('malformed file history is rejected before records or checkpoints are emitted', async () => {
  const source = new FileBasedSource({ reader: fixture([file('a', 2025)]).reader });
  const first = await read(source, config);
  const url = 'https://example.test/data?variant=one';
  const changes = [
    (blob) => { delete blob.files; },
    (blob) => { blob.files = null; },
    (blob) => { blob.files = []; },
    (blob) => { blob.files['memory://a'] = null; },
    (blob) => { blob.files['memory://a'] = {}; },
    (blob) => { blob.files['memory://a'].fingerprint = ''; },
    (blob) => { blob.files['memory://a'].fingerprint = 'sha256:broken'; },
    (blob) => { blob.files['memory://a'].modified_at = 'invalid'; },
    (blob) => { blob.last_modified_at = 123; },
    (blob) => { blob.last_file_uri = ''; },
    (blob) => {
      const entry = blob.files['memory://a'];
      blob.files[url] = entry;
      blob.files[fileIdentityUri(url)] = entry;
    },
  ];
  for (const change of changes) {
    const state = structuredClone(first.state);
    change(state.stream.stream_state);
    const messages = [];
    await assert.rejects(async () => {
      for await (const message of source.read(config, catalog(), [state])) messages.push(message);
    }, /File checkpoint is invalid.*Reset the stream/u);
    assert.deepEqual(messages, []);
  }
});

test('a legacy time watermark still imports untracked files once', async () => {
  const source = new FileBasedSource({ reader: fixture([file('old', 2020)]).reader });
  const state = { type: 'STREAM', stream: { stream_descriptor: { name: 'records' },
    stream_state: { last_modified_at: '2026-01-01T00:00:00Z', last_file_uri: 'memory://new' } } };
  const first = await read(source, config, [state]);
  assert.deepEqual(first.records.map((record) => record.id), ['old']);
  assert.deepEqual((await read(source, config, [first.state])).records, []);
});

test('file checkpoints retain more than 10,000 files and batch completed files', () => {
  const files = Array.from({ length: 10_005 }, (_, index) => file(`f${index}`, 2025));
  const checkpoint = new FileHistoryCheckpoint('records', 'ns', {}, files, 10_000);
  let first;
  for (const entry of files) {
    const state = checkpoint.complete(entry);
    if (state !== undefined) { assert.equal(first, undefined); first = state.state; }
  }
  assert.equal(Object.keys(first.stream.stream_state.files).length, 10_000);
  const final = checkpoint.finish().state;
  assert.equal(Object.keys(final.stream.stream_state.files).length, files.length);
  const resumed = new FileHistoryCheckpoint('records', 'ns', final.stream.stream_state, files, 100);
  assert.equal(resumed.changed(files[0]), false);
  assert.equal(resumed.changed({ ...files[0], version: '2' }), true);
  assert.equal(resumed.finish().state.stream.stream_descriptor.namespace, 'ns');
});

test('checkpoint intervals are validated and final partial batches are saved', async () => {
  const source = new FileBasedSource({ reader: fixture([file('a', 2020), file('b', 2021), file('c', 2022)]).reader });
  const result = await read(source, config);
  assert.equal(result.checkpoints.length, 2);
  assert.equal(Object.keys(result.checkpoints[0].stream.stream_state.files).length, 2);
  assert.equal(Object.keys(result.state.stream.stream_state.files).length, 3);
  assert.deepEqual((await read(source, config, [result.checkpoints[0]])).records.map((record) => record.id), ['c']);
  await assert.rejects(read(source, { ...config, checkpoint_interval_files: 0 }), /checkpoint_interval_files/u);
});

test('an interrupted file is replayed from the last completed batch', async () => {
  const files = [file('a', 2020), file('b', 2021), file('c', 2022)];
  const { reader } = fixture(files);
  const openFile = reader.openFile;
  let fail = true;
  reader.openFile = async function* (configuration, entry) {
    yield* openFile(configuration, entry);
    if (entry.name === 'c' && fail) throw new Error('read interrupted');
  };
  const source = new FileBasedSource({ reader });
  const messages = [];
  await assert.rejects(async () => {
    for await (const message of source.read(config, catalog())) messages.push(message);
  }, /read interrupted/u);
  const checkpoints = messages.filter((message) => message.type === 'STATE');
  assert.equal(checkpoints.length, 1);
  assert.deepEqual(Object.keys(checkpoints[0].state.stream.stream_state.files).sort(), ['memory://a', 'memory://b']);
  fail = false;
  assert.deepEqual((await read(source, config, [checkpoints[0].state])).records.map((record) => record.id), ['c']);
});

test('raw-file mode tracks late files even when file bodies are excluded', async () => {
  const fixtureFiles = fixture([file('a', 2026)]);
  const source = new FileBasedSource({ reader: fixtureFiles.reader });
  const rawConfig = { ...config, delivery_method: { delivery_type: 'use_file_transfer' } };
  const first = await read(source, rawConfig);
  fixtureFiles.setFiles([file('a', 2026), file('late', 2020)]);
  const second = await read(source, rawConfig, [first.state]);
  assert.deepEqual(second.records.map((record) => record.file_name), ['late']);
});

test('Google Drive transfer modes use the same late-file checkpoint policy', async () => {
  const fixtureFiles = fixture([file('a', 2026)]);
  const source = new GoogleDriveSource();
  source.reader = fixtureFiles.reader;
  const driveFile = (name, year) => {
    const entry = file(name, year);
    entry.version = JSON.stringify({ id: name, name, mimeType: 'text/plain', webViewLink: entry.uri });
    return entry;
  };
  fixtureFiles.setFiles([driveFile('a', 2026)]);
  const driveConfig = { ...config, folder_url: 'https://drive.google.com/drive/folders/folder',
    credentials: { auth_type: 'Client', client_id: 'id', client_secret: 'secret', refresh_token: 'token' },
    delivery_method: { delivery_type: 'use_file_transfer' } };
  const first = await read(source, driveConfig);
  fixtureFiles.setFiles([driveFile('a', 2026), driveFile('late', 2020)]);
  const second = await read(source, driveConfig, [first.state]);
  assert.deepEqual(second.records.map((record) => record.file_name), ['late']);
});
