import assert from 'node:assert/strict';
import { appendFile, mkdtemp, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LocalFileStreamReader } from '../../dist/connectors/file-based.js';

async function withFile(run) {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-local-version-'));
  try {
    const path = join(directory, 'data.jsonl');
    await writeFile(path, 'first\nsecond\n');
    const reader = new LocalFileStreamReader(directory);
    const files = [];
    for await (const file of reader.listFiles({}, { globs: ['*.jsonl'] })) files.push(file);
    assert.equal(files.length, 1);
    await run({ directory, path, reader, file: files[0] });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

test('local reads reject files replaced after listing', async () => {
  await withFile(async ({ directory, path, reader, file }) => {
    const replacement = join(directory, 'replacement');
    await writeFile(replacement, 'other\nlines!\n');
    await rename(replacement, path);
    await assert.rejects(async () => {
      for await (const _chunk of await reader.openFile({}, file)) {}
    }, /changed during the sync/u);
    await assert.rejects(reader.readFileRange({}, file, 0, 3), /changed during the sync/u);
  });
});

test('local reads detect changes while streaming', async () => {
  await withFile(async ({ path, reader, file }) => {
    await assert.rejects(async () => {
      let changed = false;
      for await (const _chunk of await reader.openFile({}, file)) {
        if (!changed) {
          changed = true;
          await appendFile(path, 'third\n');
        }
      }
    }, /changed during the sync/u);
  });
});

test('local reads support ranges and early cancellation', async () => {
  await withFile(async ({ reader, file }) => {
    assert.equal(Buffer.from(await reader.readFileRange({}, file, 0, 5)).toString(), 'first');
    for await (const _chunk of await reader.openFile({}, file)) break;
  });
});
