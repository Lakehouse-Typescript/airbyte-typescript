import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import test from 'node:test';
import { normalizeS3SourceConfiguration, S3Source } from '../../dist/connectors/s3-source.js';

const config = { provider: { bucket: 'test-bucket', path_prefix: 'root/', region_name: 'us-east-1', endpoint: 'storage.example' },
  dataset: 'items', path_pattern: '*.csv', format: { filetype: 'csv', delimiter: ';',
    header_definition: { header_definition_type: 'From CSV' } }, credentials: { auth_type: 'iam_user',
    aws_access_key_id: 'key', aws_secret_access_key: 'secret' } };
function setup() {
  const commands = [], settings = [];
  const objects = new Map([['root/a file.csv', 'id;name\n1;User01\n'], ['root/b.csv', 'id;name\n2;User17\n']]);
  let destroyed = 0;
  const source = new S3Source({ clientFactory: (options) => {
    settings.push(options);
    return { async send(command) {
      const input = command.input;
      commands.push([command.constructor.name, input]);
      if (command.constructor.name === 'ListObjectsV2Command') {
        const keys = [...objects.keys()];
        const page = input.ContinuationToken === undefined ? keys.slice(0, 1) : keys.slice(1);
        return { Contents: page.map((key) => ({ Key: encodeURIComponent(key), LastModified: new Date('2025-01-01'),
          ETag: '"v1"', Size: Buffer.byteLength(objects.get(key)) })),
          ...(input.ContinuationToken === undefined ? { IsTruncated: true, NextContinuationToken: 'next' } : {}) };
      }
      if (command.constructor.name === 'GetObjectCommand') {
        assert.equal(input.IfMatch, '"v1"');
        return { ETag: '"v1"', Body: Readable.from([Buffer.from(objects.get(input.Key))]) };
      }
      throw new Error('Unexpected ' + command.constructor.name);
    }, destroy() { destroyed++; } };
  } });
  return { source, commands, settings, objects, destroyed: () => destroyed };
}
async function read(source, configuration, catalog, state = [], transfer) {
  const messages = [];
  for await (const m of source.read(configuration, catalog, state, undefined, undefined, transfer)) messages.push(m);
  return messages;
}
const records = (messages) => messages.filter((m) => m.type === 'RECORD');
const states = (messages) => messages.filter((m) => m.type === 'STATE').map((m) => m.state);

test('normalizes legacy S3 settings and reads paginated files with checkpoints', async () => {
  const normalized = normalizeS3SourceConfiguration(config);
  assert.equal(normalized.endpoint, 'https://storage.example');
  assert.deepEqual(normalized.authentication, { type: 'access_key', access_key_id: 'key', secret_access_key: 'secret' });
  assert.deepEqual(normalized.streams[0].reader_options, { delimiter: ';' });
  const { source, commands, settings, destroyed } = setup();
  try {
    assert.equal((await source.check(config)).status, 'SUCCEEDED');
    const [stream] = (await source.discover(config)).streams;
    assert.equal(stream.name, 'items');
    assert.ok(stream.json_schema.properties.name);
    const catalog = { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] };
    const first = await read(source, config, catalog);
    assert.deepEqual(records(first).map((m) => m.record.data.name), ['User01', 'User17']);
    assert.match(records(first)[0].record.data._ab_source_file_url, /^s3:\/\/test-bucket\/root\/a/iu);
    assert.deepEqual(records(await read(source, config, catalog, states(first))), []);
    assert.ok(commands.some(([name, input]) => name === 'ListObjectsV2Command' && input.ContinuationToken === 'next'));
    assert.deepEqual(settings[0].credentials, { accessKeyId: 'key', secretAccessKey: 'secret' });
  } finally { source.close(); }
  assert.equal(destroyed(), settings.length);
});

test('S3 file transfer stages source files and supports metadata-only streams', async () => {
  const { source } = setup();
  const directory = await mkdtemp(join(tmpdir(), 's3-transfer-'));
  const raw = { ...config, delivery_method: { delivery_type: 'use_file_transfer', preserve_directory_structure: true } };
  try {
    const [stream] = (await source.discover(raw)).streams;
    assert.equal(stream.is_file_based, true);
    const catalog = { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] };
    const messages = await read(source, raw, catalog, [], { directory, stagingDirectory: directory });
    assert.equal(records(messages).length, 2);
    for (const m of records(messages)) {
      assert.ok(m.record.file_reference);
      const text = await readFile(m.record.file_reference.staging_file_url, 'utf8');
      assert.match(text, /id;name/u);
    }
    catalog.streams[0].include_files = false;
    const metadata = await read(source, raw, catalog);
    assert.equal(records(metadata).length, 2);
    assert.equal(records(metadata)[0].record.file_reference, undefined);
  } finally { source.close(); await rm(directory, { recursive: true, force: true }); }
});

test('validates S3 stream definitions and credential selections', async () => {
  const base = { bucket: 'test-bucket', streams: [{ name: 'items', format: 'jsonl', globs: ['*.jsonl'] }] };
  assert.deepEqual(normalizeS3SourceConfiguration({ ...base, credentials: { auth_type: 'default_credentials' } }).authentication,
    { type: 'default' });
  assert.deepEqual(normalizeS3SourceConfiguration({ ...base, role_arn: 'arn:role', external_id: 'external' }).authentication,
    { type: 'assume_role', role_arn: 'arn:role', external_id: 'external' });
  for (const invalid of [{}, { ...base, streams: [] }, { ...base, streams: [base.streams[0], base.streams[0]] },
    { ...base, credentials: { auth_type: 'other' } }, { ...base, delivery_method: { delivery_type: 'other' } },
    { ...base, streams: [{ name: 'items', format: 'xml' }] },
    { ...base, streams: [{ name: 'items', format: { filetype: 'csv', header_definition: { header_definition_type: 'bad' } } }] }]) {
    assert.throws(() => normalizeS3SourceConfiguration(invalid));
  }
  const { source } = setup();
  try { assert.equal((await source.check({})).status, 'FAILED'); } finally { source.close(); }
});
