import assert from 'node:assert/strict';
import { readdirSync } from 'node:fs';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { JsonlFileDestination } from '../../dist/connectors/jsonl-file.js';
import { runLocalSync } from '../../dist/engine/sync.js';

const [root, mode] = process.argv.slice(2);
const output = join(root, `${mode}.jsonl`);
const previous = `${JSON.stringify({ stream: 'items', data: { id: 99 }, emitted_at: 1 })}\n`;
await writeFile(output, previous);
const controller = new AbortController();
const streams = ['items', 'other'].map((name) => ({
  name, json_schema: { type: 'object', properties: { id: { type: 'integer' } } }, supported_sync_modes: ['full_refresh'],
}));
const source = {
  spec: () => ({ protocol_version: '0.19.0', connectionSpecification: { type: 'object' } }),
  check: () => ({ status: 'SUCCEEDED' }),
  discover: () => ({ streams }),
  async *read() {
    yield { type: 'RECORD', record: { stream: 'items', data: { id: 1 }, emitted_at: 1 } };
    for (let index = 0; index < 1200; index += 1) {
      const name = index % 2 === 0 ? 'items' : 'other';
      yield { type: 'STATE', state: { type: 'STREAM', stream: {
        stream_descriptor: { name }, stream_state: { offset: index, padding: 'x'.repeat(2048) },
      } } };
    }
    assert.equal(readdirSync(process.env.TMPDIR).filter((name) => name.startsWith('airbyte-values-')).length, 2);
    if (mode === 'source-error') throw new Error('source failed');
    if (mode === 'incomplete') {
      yield { type: 'TRACE', trace: { type: 'STREAM_STATUS', emitted_at: 2,
        stream_status: { stream_descriptor: { name: 'items' }, status: 'INCOMPLETE' } } };
    }
    if (mode === 'abort') controller.abort(new Error('sync aborted'));
  },
};
const acknowledged = [];
const operation = runLocalSync({
  source, destination: new JsonlFileDestination(), sourceConfig: {}, destinationConfig: { path: output },
  signal: controller.signal,
  onMessage: ({ actor, message }) => {
    if (actor !== 'destination' || message.type !== 'STATE') return;
    if (mode === 'ack-error') throw new Error('acknowledgement observer failed');
    acknowledged.push([message.state.stream.stream_descriptor.name, message.state.stream.stream_state.offset]);
  },
});
if (mode === 'success') {
  const result = await operation;
  assert.equal(result.checkpointsCommitted, 1200);
  assert.deepEqual(acknowledged, Array.from({ length: 1200 }, (_, index) => [index % 2 === 0 ? 'items' : 'other', index]));
  assert.equal(JSON.parse((await readFile(output, 'utf8')).trim()).data.id, 1);
} else {
  await assert.rejects(operation, mode === 'source-error' ? /source failed/u
    : mode === 'incomplete' ? /Source.*INCOMPLETE.*items/u
    : mode === 'abort' ? /sync aborted/u : /acknowledgement observer failed/u);
  assert.deepEqual(acknowledged, []);
  if (mode !== 'ack-error') assert.equal(await readFile(output, 'utf8'), previous);
}
