import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runLocalSync, SyncAttemptError } from '../../dist/engine/sync.js';

const stream = { name: 'files', json_schema: { type: 'object' }, supported_sync_modes: ['full_refresh'] };
const spec = () => ({ connectionSpecification: { type: 'object' }, supported_destination_sync_modes: ['append'] });
const check = () => ({ status: 'SUCCEEDED' });

function fixture(makeReference, supportsFileTransfer = true) {
  const received = [];
  let workspace;
  const source = { spec, check, discover: () => ({ streams: [stream] }), supportsFileTransfer,
    async *read(_config, _catalog, _state, _signal, _channel, transfer) {
      workspace = transfer?.directory;
      const staging_file_url = await makeReference(transfer);
      yield { type: 'RECORD', record: { stream: 'files', emitted_at: 1, data: {},
        file_reference: { staging_file_url, source_file_relative_path: 'files/data.txt' } } };
      yield { type: 'STATE', state: { type: 'STREAM', stream: {
        stream_descriptor: { name: 'files' }, stream_state: { offset: 1 },
      } } };
    } };
  const destination = { spec, check, async *write(_config, _catalog, messages) {
    for await (const message of messages) {
      if (message.type === 'RECORD') {
        received.push(await readFile(message.record.file_reference.staging_file_url, 'utf8'));
      } else if (message.type === 'STATE') {
        yield { ...message.state, destinationStats: { recordCount: received.length } };
      }
    }
  } };
  return { options: { source, destination, sourceConfig: {}, destinationConfig: {} }, received,
    workspace: () => workspace };
}

test('passes staged files to the destination and removes the workspace after sync', async () => {
  const instance = fixture(async ({ stagingDirectory }) => {
    const file = join(stagingDirectory, 'data.txt');
    await writeFile(file, 'staged content');
    return file;
  });
  const result = await runLocalSync(instance.options);
  assert.equal(result.recordsCommitted, 1);
  assert.equal(result.checkpointsCommitted, 1);
  assert.deepEqual(instance.received, ['staged content']);
  await assert.rejects(stat(instance.workspace()), { code: 'ENOENT' });
});

test('rejects missing, relative, escaped and non-file staging references before delivery', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'sync-staged-files-'));
  const outside = join(directory, 'outside.txt');
  await writeFile(outside, 'outside');
  try {
    for (const [makeReference, expected] of [
      [() => 'relative.txt', /absolute path/u],
      [({ stagingDirectory }) => stagingDirectory + '\0invalid', /absolute path/u],
      [({ stagingDirectory }) => join(stagingDirectory, 'missing.txt'), /does not resolve/u],
      [({ stagingDirectory }) => stagingDirectory, /stay inside/u],
      [() => outside, /stay inside/u],
      [async ({ stagingDirectory }) => {
        const link = join(stagingDirectory, 'link');
        await symlink(outside, link);
        return link;
      }, /stay inside/u],
      [async ({ stagingDirectory }) => {
        const folder = join(stagingDirectory, 'folder');
        await mkdir(folder);
        return folder;
      }, /point to a file/u],
    ]) {
      const instance = fixture(makeReference);
      await assert.rejects(runLocalSync(instance.options),
        (error) => error instanceof SyncAttemptError && expected.test(error.message));
      assert.deepEqual(instance.received, []);
      await assert.rejects(stat(instance.workspace()), { code: 'ENOENT' });
    }
    const withoutTransfer = fixture(() => outside, false);
    await assert.rejects(runLocalSync(withoutTransfer.options), /without a staging directory/u);
    assert.deepEqual(withoutTransfer.received, []);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
