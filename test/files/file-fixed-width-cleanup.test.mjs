import assert from 'node:assert/strict';
import test from 'node:test';
import { FileBasedSource } from '../../dist/connectors/file-based.js';

function fixture(text = '1    A01 \n2    B02 \n3    Jo  \n') {
  const bytes = Buffer.from(text);
  const file = { uri: 'memory://items.fwf', name: 'items.fwf', relativePath: 'items.fwf',
    modifiedAt: '2025-01-01T00:00:00.000Z', sizeBytes: bytes.length, version: '1' };
  let opened = 0, closed = 0;
  const source = new FileBasedSource({ reader: {
    async *listFiles() { yield file; },
    async *openFile() {
      opened++;
      try { yield bytes; yield Buffer.from('4    End \n'); }
      finally { closed++; }
    },
  } });
  const config = { max_records_for_schema_inference: 1, streams: [{ name: 'items', format: 'fwf',
    globs: ['*'], reader_options: { widths: [5, 4], names: ['id', 'name'], header: null } }] };
  const read = () => source.read(config, { streams: [{ stream: { name: 'items' },
    sync_mode: 'full_refresh', destination_sync_mode: 'append' }] });
  return { source, config, read, counts: () => ({ opened, closed }) };
}

test('closes fixed-width inputs after connection checks and schema sampling', async () => {
  const f = fixture();
  assert.equal((await f.source.check(f.config)).status, 'SUCCEEDED');
  assert.deepEqual(f.counts(), { opened: 1, closed: 1 });
  await f.source.discover(f.config);
  assert.deepEqual(f.counts(), { opened: 2, closed: 2 });
});

test('closes fixed-width inputs when the consumer stops or a row fails', async () => {
  const f = fixture();
  const iterator = f.read();
  assert.equal((await iterator.next()).value.type, 'RECORD');
  await iterator.return();
  assert.deepEqual(f.counts(), { opened: 1, closed: 1 });

  const invalid = fixture('1    A01 extra\n');
  await assert.rejects(async () => { for await (const _ of invalid.read()) {} }, /beyond/u);
  assert.deepEqual(invalid.counts(), { opened: 1, closed: 1 });
});
